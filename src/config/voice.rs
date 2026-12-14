//! `[voice]` (VOICE-01, VOICE req. 49-50).
//!
//! Voice is off unless `enabled = true`. Any missing or invalid voice setting refuses voice alone
//! and names the field; the rest of the configuration still applies. A build without the `voice`
//! feature refuses `enabled = true` the same way.

#[cfg(feature = "voice")]
use std::path::PathBuf;

#[cfg(feature = "voice")]
use toml::Value;

use super::{ConfigError, Section};

pub(crate) const CODEX_VOICE: &str = "cove";
pub(crate) const API_ONLY: &[&str] = &[
    "speech_model",
    "backend_model",
    "summary_model",
    "backend_prices",
    "summary_prices",
    "live_prices",
    "search_price",
    "speech_price_per_minute",
    "reasoning_effort",
    "delegation",
    "spending_cap_usd",
    "api_base",
    "key_file",
];

/// What `[voice]` says.
#[derive(Debug, Clone, Default)]
pub(crate) enum VoiceConfig {
    #[default]
    Off,
    /// Enabled but invalid: voice stays off and these name the fields.
    Refused(Vec<ConfigError>),
    #[cfg(feature = "voice")]
    On(Box<VoiceOn>),
}

impl VoiceConfig {
    /// Why voice is off although enabled, naming each field. A voice build's voice task reports
    /// this itself.
    #[cfg(not(feature = "voice"))]
    pub(crate) fn refusal(&self) -> Option<String> {
        match self {
            Self::Refused(errors) => Some(super::describe(errors)),
            Self::Off => None,
        }
    }
}

/// Valid voice settings and where the provider key lives.
#[cfg(feature = "voice")]
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct VoiceOn {
    pub(crate) settings: cataly_voice::Settings,
    /// Opt into conversation only, never spoken work delegation.
    pub(crate) codex_auto_join: bool,
    /// Default `<config dir>/secrets/voice-key`.
    pub(crate) key_file: Option<PathBuf>,
}

/// Every `[voice]` key. Misspellings are load errors whether or not voice is on.
const KEYS: [&str; 26] = [
    "enabled",
    "provider",
    "codex_auto_join",
    "voice_channel",
    "text_channel",
    "speech_model",
    "backend_model",
    "summary_model",
    "voice",
    "backend_prices",
    "summary_prices",
    "live_prices",
    "search_price",
    "speech_price_per_minute",
    "reasoning_effort",
    "delegation",
    "preferences",
    "zone",
    "daily_minutes",
    "total_minutes",
    "spending_cap_usd",
    "idle_close_seconds",
    "wake_dbfs",
    "transport",
    "api_base",
    "key_file",
];

/// Reads `[voice]`; `discord` supplies the guild and owner. Unknown keys go to `load` (they fail the
/// whole load); every other voice problem refuses voice alone.
pub(super) fn parse(
    load: &mut Vec<ConfigError>,
    root: &mut Section<'_>,
    discord: &super::DiscordSettings,
) -> VoiceConfig {
    let mut errors = Vec::new();
    let Some(mut v) = root.table(&mut errors, "voice") else {
        return if errors.is_empty() {
            VoiceConfig::Off
        } else {
            VoiceConfig::Refused(errors)
        };
    };
    for key in v.table.keys() {
        if !KEYS.contains(&key.as_str()) {
            load.push(v.error(key, "unknown setting"));
        }
    }
    // Unknown keys are reported above; voice's own checks read only the known ones.
    v.used.extend(v.table.keys().map(String::as_str));
    if !v.bool(&mut errors, "enabled").unwrap_or(false) {
        // Off: the other keys are not read, so a half-written section does not matter.
        return VoiceConfig::Off;
    }
    let on = enabled(&mut errors, &mut v, discord);
    match on {
        #[cfg(feature = "voice")]
        Some(on) if errors.is_empty() => VoiceConfig::On(on),
        _ => VoiceConfig::Refused(errors),
    }
}

#[cfg(not(feature = "voice"))]
fn enabled(
    errors: &mut Vec<ConfigError>,
    v: &mut Section<'_>,
    _discord: &super::DiscordSettings,
) -> Option<Box<()>> {
    errors.push(v.error(
        "enabled",
        "this build has no voice support (build with the `voice` feature)",
    ));
    None
}

/// A number (integer or float) that `ok` accepts.
#[cfg(feature = "voice")]
fn number(
    errors: &mut Vec<ConfigError>,
    s: &mut Section<'_>,
    key: &'static str,
    ok: fn(f64) -> bool,
    expect: &str,
) -> Option<f64> {
    s.used.push(key);
    #[allow(clippy::cast_precision_loss)]
    let n = match s.table.get(key)? {
        Value::Float(f) => *f,
        Value::Integer(i) => *i as f64,
        _ => {
            errors.push(s.error(key, expect));
            return None;
        }
    };
    if ok(n) {
        Some(n)
    } else {
        errors.push(s.error(key, expect));
        None
    }
}

#[cfg(feature = "voice")]
fn required<T>(
    v: Option<T>,
    errors: &mut Vec<ConfigError>,
    s: &Section<'_>,
    key: &str,
) -> Option<T> {
    if v.is_none() && !s.table.contains_key(key) {
        errors.push(s.error(key, "required when voice is enabled"));
    }
    v
}

#[cfg(feature = "voice")]
fn prices(
    errors: &mut Vec<ConfigError>,
    s: &mut Section<'_>,
    key: &str,
) -> Option<cataly_voice::Prices> {
    use cataly_voice::settings::valid_price;
    let table = s.table(errors, key);
    let mut t = required(table, errors, s, key)?;
    let expect = "expected a price in USD per million tokens (0 or more)";
    let one = |errors: &mut Vec<ConfigError>, t: &mut Section<'_>, k: &'static str| {
        let n = number(errors, t, k, valid_price, expect);
        required(n, errors, t, k)
    };
    let input = one(errors, &mut t, "input");
    let cached_input = one(errors, &mut t, "cached_input");
    let cache_write = one(errors, &mut t, "cache_write");
    let output = one(errors, &mut t, "output");
    t.finish(errors);
    Some(cataly_voice::Prices {
        input: input?,
        cached_input: cached_input?,
        cache_write: cache_write?,
        output: output?,
    })
}

#[cfg(feature = "voice")]
#[allow(clippy::too_many_lines)]
fn enabled(
    errors: &mut Vec<ConfigError>,
    v: &mut Section<'_>,
    discord: &super::DiscordSettings,
) -> Option<Box<VoiceOn>> {
    use std::time::Duration;

    use cataly_voice::settings::{
        defaults, valid_effort, valid_model, valid_name, valid_price, valid_wake,
    };
    use cataly_voice::{DelegationMode, Provider, Settings, Transport};

    use crate::relay::discord::Snowflake;

    let snowflake = |errors: &mut Vec<ConfigError>, v: &mut Section<'_>, key: &str| {
        let s = v.string(errors, key).map(str::trim);
        let id = s
            .filter(|s| Snowflake::parse(s).is_some())
            .and_then(|s| s.parse::<u64>().ok());
        if s.is_some() && id.is_none() {
            errors.push(v.error(key, "expected a Discord ID"));
        }
        required(id, errors, v, key)
    };
    let name = |errors: &mut Vec<ConfigError>, v: &mut Section<'_>, key: &str| {
        let s = v.string(errors, key).map(|s| s.trim().to_string());
        if s.as_deref().is_some_and(|s| !valid_name(s)) {
            errors.push(v.error(key, "expected 1-64 letters, digits, '.', '-' or '_'"));
            return None;
        }
        required(s, errors, v, key)
    };
    let model = |errors: &mut Vec<ConfigError>, v: &mut Section<'_>, key: &str| {
        let s = v.string(errors, key).map(|s| s.trim().to_string());
        if s.as_deref().is_some_and(|s| !valid_model(s)) {
            errors.push(v.error(
                key,
                "expected a model name (1-64 letters, digits, '.', '-' or '_'), optionally \
                 after a 'provider/' prefix",
            ));
            return None;
        }
        required(s, errors, v, key)
    };
    let voice_channel = snowflake(errors, v, "voice_channel");
    let text_channel = snowflake(errors, v, "text_channel");
    let provider_norm = v
        .string(errors, "provider")
        .map(|s| s.trim().to_ascii_lowercase());
    let provider_name = match provider_norm.as_deref() {
        None | Some("openai") => "openai",
        Some("gemini") => "gemini",
        Some("codex") => "codex",
        Some(_) => {
            errors.push(v.error("provider", "expected openai, gemini or codex"));
            "openai"
        }
    };
    let gemini = provider_name == "gemini";
    let codex = provider_name == "codex";
    // Keys only the other provider takes are refused, not ignored.
    let only = |errors: &mut Vec<ConfigError>, v: &Section<'_>, keys: &[&str], who: &str| {
        for key in keys {
            if v.table.contains_key(*key) {
                errors.push(v.error(key, &format!("only for provider = \"{who}\"")));
            }
        }
    };
    let codex_auto_join = if codex {
        v.bool(errors, "codex_auto_join").unwrap_or(false)
    } else {
        only(errors, v, &["codex_auto_join"], "codex");
        false
    };
    let (speech_model, summary_model, voice, summary_prices, search_price) = if codex {
        for &key in API_ONLY {
            if v.table.contains_key(key) {
                errors.push(v.error(key, "not used with provider = \"codex\""));
            }
        }
        let voice = v.string(errors, "voice").map_or_else(
            || CODEX_VOICE.to_string(),
            |s| s.trim().to_ascii_lowercase(),
        );
        if !matches!(
            voice.as_str(),
            "arbor" | "breeze" | "cove" | "ember" | "juniper" | "maple" | "sol" | "spruce" | "vale"
        ) {
            errors.push(v.error("voice", "not a Codex subscription voice"));
        }
        (
            Some(String::new()),
            Some(String::new()),
            Some(voice),
            Some(cataly_voice::Prices::default()),
            Some(0.0),
        )
    } else {
        let search_price = number(
            errors,
            v,
            "search_price",
            valid_price,
            "expected a price in USD (0 or more)",
        );
        (
            model(errors, v, "speech_model"),
            model(errors, v, "summary_model"),
            name(errors, v, "voice"),
            prices(errors, v, "summary_prices"),
            required(search_price, errors, v, "search_price"),
        )
    };
    let provider = if codex {
        Some(Provider::Codex)
    } else if gemini {
        only(
            errors,
            v,
            &[
                "backend_model",
                "backend_prices",
                "reasoning_effort",
                "delegation",
                "speech_price_per_minute",
            ],
            "openai",
        );
        // Gemini names models in its own paths (`models/<name>`): no `provider/` prefix.
        for (key, m) in [
            ("speech_model", &speech_model),
            ("summary_model", &summary_model),
        ] {
            if m.as_deref().is_some_and(|m| m.contains('/')) {
                errors.push(v.error(
                    key,
                    "a 'provider/' prefix is only for provider = \"openai\"",
                ));
            }
        }
        live_prices(errors, v).map(|live_prices| Provider::Gemini { live_prices })
    } else {
        only(errors, v, &["live_prices"], "gemini");
        let backend_model = model(errors, v, "backend_model");
        let backend_prices = prices(errors, v, "backend_prices");
        let reasoning_effort = v.string(errors, "reasoning_effort").map_or_else(
            || defaults::REASONING_EFFORT.to_string(),
            |e| e.trim().to_ascii_lowercase(),
        );
        if !valid_effort(&reasoning_effort) {
            errors.push(v.error("reasoning_effort", "expected minimal, low, medium or high"));
        }
        let delegation = match v.string(errors, "delegation") {
            None => Some(DelegationMode::Responses),
            Some(s) => {
                let norm = s.trim().to_ascii_lowercase();
                let mode = DelegationMode::parse(&norm);
                if mode.is_none() {
                    errors.push(v.error("delegation", "expected responses or client"));
                }
                mode
            }
        };
        backend_model.zip(backend_prices).zip(delegation).map(
            |((backend_model, backend_prices), delegation)| Provider::OpenAi {
                backend_model,
                backend_prices,
                reasoning_effort,
                delegation,
            },
        )
    };
    let preferences = v.string(errors, "preferences").unwrap_or("").to_string();
    let zone = v
        .string(errors, "zone")
        .map_or(defaults::ZONE, str::trim)
        .to_string();
    if jiff::tz::TimeZone::get(&zone).is_err() {
        errors.push(v.error("zone", "unknown IANA time zone"));
    }
    let daily = v
        .integer(errors, "daily_minutes", 1, 24 * 60)
        .and_then(|m| u64::try_from(m).ok())
        .map_or(defaults::DAILY_CAP, Duration::from_mins);
    let total = v
        .integer(errors, "total_minutes", 0, i64::from(u32::MAX))
        .and_then(|m| u64::try_from(m).ok())
        .map_or(Duration::ZERO, Duration::from_mins);
    let spending = if codex {
        0.0
    } else {
        number(
            errors,
            v,
            "spending_cap_usd",
            |x| x.is_finite() && x > 0.0,
            "expected USD above 0",
        )
        .unwrap_or(defaults::SPENDING_CAP_USD)
    };
    let idle = v
        .integer(errors, "idle_close_seconds", 1, 3600)
        .and_then(|s| u64::try_from(s).ok())
        .map_or(defaults::IDLE_CLOSE, Duration::from_secs);
    let wake = number(
        errors,
        v,
        "wake_dbfs",
        valid_wake,
        "expected dBFS strictly between -120 and 0",
    )
    .unwrap_or(defaults::WAKE_DBFS);
    let speech_price = if gemini || codex {
        None
    } else {
        number(
            errors,
            v,
            "speech_price_per_minute",
            valid_price,
            "expected USD per minute (0 or more)",
        )
    };
    let transport = match v.string(errors, "transport") {
        None if codex => Transport::WebRtc,
        None => Transport::WebSocket,
        Some(t) => {
            let norm = t.trim().to_ascii_lowercase();
            Transport::parse(&norm).unwrap_or_else(|| {
                errors.push(v.error("transport", "expected websocket or webrtc"));
                Transport::WebSocket
            })
        }
    };
    if gemini && transport == Transport::WebRtc {
        errors.push(v.error("transport", "Gemini Live runs over websocket only"));
    }
    if codex && transport != Transport::WebRtc {
        errors.push(v.error("transport", "Codex subscription voice requires webrtc"));
    }
    let default_base = if codex {
        "https://chatgpt.com"
    } else if gemini {
        defaults::GEMINI_API_BASE
    } else {
        defaults::API_BASE
    };
    let api_base = if codex {
        default_base
    } else {
        v.string(errors, "api_base").map_or(default_base, str::trim)
    }
    .to_string();
    if let Err(e) = cataly_voice::link::Endpoint::parse(&api_base) {
        errors.push(v.error("api_base", &e));
    }
    let key_file = if codex {
        None
    } else {
        v.string(errors, "key_file").map(PathBuf::from)
    };
    if key_file.as_ref().is_some_and(|p| !p.is_absolute()) {
        errors.push(v.error("key_file", "must be an absolute path"));
    }
    let guild = discord
        .guild
        .and_then(|g| g.to_string().parse::<u64>().ok());
    let owner = discord
        .owner
        .and_then(|o| o.to_string().parse::<u64>().ok());
    if guild.is_none() {
        errors.push(ConfigError {
            path: "discord.guild".into(),
            message: "required when voice is enabled".into(),
        });
    }
    if owner.is_none() {
        errors.push(ConfigError {
            path: "discord.owner".into(),
            message: "required when voice is enabled".into(),
        });
    }
    v.used.push("enabled");
    let all = (
        (voice_channel, text_channel, guild, owner),
        (speech_model, summary_model, voice),
        (provider, summary_prices, search_price),
    );
    match all {
        (
            (Some(voice_channel), Some(text_channel), Some(guild), Some(owner)),
            (Some(speech_model), Some(summary_model), Some(voice)),
            (Some(provider), Some(summary_prices), Some(search_price)),
        ) => Some(Box::new(VoiceOn {
            codex_auto_join,
            settings: Settings {
                guild,
                owner,
                voice_channel,
                text_channel,
                speech_model,
                summary_model,
                voice,
                summary_prices,
                search_price,
                provider,
                preferences,
                zone,
                daily_cap: daily,
                total_cap: total,
                spending_cap_usd: spending,
                idle_close: idle,
                wake_dbfs: wake,
                speech_price_per_minute: speech_price,
                transport,
                api_base,
            },
            key_file,
        })),
        _ => None,
    }
}

/// `live_prices`: Gemini's per-million-token prices by modality, all four required.
#[cfg(feature = "voice")]
fn live_prices(
    errors: &mut Vec<ConfigError>,
    s: &mut Section<'_>,
) -> Option<cataly_voice::LivePrices> {
    use cataly_voice::settings::valid_price;
    let key = "live_prices";
    let table = s.table(errors, key);
    let mut t = required(table, errors, s, key)?;
    let expect = "expected a price in USD per million tokens (0 or more)";
    let one = |errors: &mut Vec<ConfigError>, t: &mut Section<'_>, k: &'static str| {
        let n = number(errors, t, k, valid_price, expect);
        required(n, errors, t, k)
    };
    let text_input = one(errors, &mut t, "text_input");
    let audio_input = one(errors, &mut t, "audio_input");
    let text_output = one(errors, &mut t, "text_output");
    let audio_output = one(errors, &mut t, "audio_output");
    t.finish(errors);
    Some(cataly_voice::LivePrices {
        text_input: text_input?,
        audio_input: audio_input?,
        text_output: text_output?,
        audio_output: audio_output?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn voice_of(text: &str) -> VoiceConfig {
        crate::config::parse(text).unwrap().voice
    }

    #[test]
    fn off_unless_enabled() {
        assert!(matches!(voice_of(""), VoiceConfig::Off));
        assert!(matches!(
            voice_of("[voice]\nspeech_model = 1"),
            VoiceConfig::Off
        ));
    }

    #[test]
    fn misspelled_keys_fail_the_load_even_when_off() {
        let errors = crate::config::parse("[voice]\nspeach_model = \"x\"\n").unwrap_err();
        let paths: Vec<&str> = errors.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(paths, ["voice.speach_model"]);
    }

    /// Check 1: voice stays off with a required setting missing and names the field.
    #[test]
    fn missing_fields_are_named() {
        let VoiceConfig::Refused(errors) = voice_of("[voice]\nenabled = true\n") else {
            panic!("refused expected");
        };
        let paths: Vec<&str> = errors.iter().map(|e| e.path.as_str()).collect();
        if cfg!(feature = "voice") {
            for field in [
                "voice.voice_channel",
                "voice.speech_model",
                "voice.backend_prices",
                "voice.search_price",
                "discord.guild",
            ] {
                assert!(paths.contains(&field), "{field} in {paths:?}");
            }
        } else {
            assert_eq!(paths, vec!["voice.enabled"]);
        }
    }

    #[cfg(feature = "voice")]
    #[test]
    fn codex_voice_uses_the_subscription_without_api_settings() {
        let base = r#"
[discord]
guild = "100000000000000001"
owner = "100000000000000002"
channels = ["100000000000000004"]
[voice]
enabled = true
provider = "codex"
voice_channel = "100000000000000003"
text_channel = "100000000000000004"
daily_minutes = 12
total_minutes = 40
"#;
        let VoiceConfig::On(on) = voice_of(base) else {
            panic!("subscription voice with no key must be valid");
        };
        assert_eq!(on.settings.provider, cataly_voice::Provider::Codex);
        assert_eq!(on.settings.voice, "cove");
        assert_eq!(on.settings.transport, cataly_voice::Transport::WebRtc);
        assert_eq!(on.settings.daily_cap.as_secs(), 720);
        assert_eq!(on.settings.total_cap.as_secs(), 2_400);
        assert!(on.key_file.is_none());
        assert!(!on.codex_auto_join);
        let VoiceConfig::On(auto) = voice_of(&format!("{base}codex_auto_join = true\n")) else {
            panic!("explicit subscription auto-join must be valid");
        };
        assert!(auto.codex_auto_join);
        for (field, value) in [
            ("codex_auto_join", "\"true\""),
            ("key_file", "\"/private/key\""),
            ("api_base", "\"https://example.test\""),
            ("spending_cap_usd", "10"),
            ("speech_model", "\"other\""),
            ("transport", "\"websocket\""),
        ] {
            let VoiceConfig::Refused(errors) = voice_of(&format!("{base}{field} = {value}\n"))
            else {
                panic!("Codex voice accepted {field}");
            };
            assert!(errors.iter().any(|e| e.path == format!("voice.{field}")));
        }
    }

    #[cfg(feature = "voice")]
    #[test]
    fn full_settings_and_bad_values() {
        let base = r#"
[discord]
guild = "100000000000000001"
owner = "100000000000000002"
channels = ["100000000000000005"]
[voice]
enabled = true
voice_channel = "100000000000000003"
text_channel = "100000000000000004"
speech_model = "gpt-live-1"
backend_model = "gpt-5.6-luna"
summary_model = "gpt-6-luna"
voice = "marin"
search_price = 0.01
backend_prices = { input = 0.2, cached_input = 0.02, cache_write = 0.25, output = 1.2 }
summary_prices = { input = 0.1, cached_input = 0.01, cache_write = 0.125, output = 0.5 }
"#;
        let VoiceConfig::On(on) = voice_of(base) else {
            panic!("valid voice settings expected");
        };
        assert_eq!(on.settings.daily_cap, std::time::Duration::from_mins(30));
        assert!((on.settings.spending_cap_usd - 3.0).abs() < f64::EPSILON);
        let bad = format!("{base}wake_dbfs = 0\ntransport = \"carrier-pigeon\"\n");
        let VoiceConfig::Refused(errors) = voice_of(&bad) else {
            panic!("refused expected");
        };
        let paths: Vec<&str> = errors.iter().map(|e| e.path.as_str()).collect();
        assert!(paths.contains(&"voice.wake_dbfs") && paths.contains(&"voice.transport"));
        // A gateway: `provider/model` names and client delegation.
        let gateway = base
            .replace("\"gpt-live-1\"", "\"openai/gpt-live-1\"")
            .replace("\"gpt-5.6-luna\"", "\"openai/gpt-5.6-luna\"")
            .replace("\"gpt-6-luna\"", "\"openai/gpt-6-luna\"");
        let VoiceConfig::On(on) = voice_of(&format!("{gateway}delegation = \"client\"\n")) else {
            panic!("valid gateway settings expected");
        };
        assert_eq!(on.settings.speech_model, "openai/gpt-live-1");
        assert!(matches!(
            on.settings.provider,
            cataly_voice::Provider::OpenAi {
                delegation: cataly_voice::DelegationMode::Client,
                ..
            }
        ));
        let VoiceConfig::On(on) = voice_of(base) else {
            panic!("valid voice settings expected");
        };
        assert!(matches!(
            on.settings.provider,
            cataly_voice::Provider::OpenAi {
                delegation: cataly_voice::DelegationMode::Responses,
                ..
            }
        ));
        let refused_at = |text: &str, path: &str| {
            let VoiceConfig::Refused(errors) = voice_of(text) else {
                panic!("refused expected at {path}");
            };
            assert!(errors.iter().any(|e| e.path == path), "{path}");
        };
        refused_at(
            &format!("{base}codex_auto_join = true\n"),
            "voice.codex_auto_join",
        );
        refused_at(
            &format!("{base}delegation = \"server\"\n"),
            "voice.delegation",
        );
        refused_at(
            &base.replace("\"gpt-live-1\"", "\"a/b/gpt-live-1\""),
            "voice.speech_model",
        );
    }

    #[cfg(feature = "voice")]
    #[test]
    fn gemini_settings_and_keys_of_the_other_provider() {
        let base = r#"
[discord]
guild = "100000000000000001"
owner = "100000000000000002"
channels = ["100000000000000005"]
[voice]
enabled = true
provider = "gemini"
voice_channel = "100000000000000003"
text_channel = "100000000000000004"
speech_model = "gemini-4-live"
summary_model = "gemini-3.5-flash-lite"
voice = "Kore"
search_price = 0.014
live_prices = { text_input = 0.75, audio_input = 3.0, text_output = 4.5, audio_output = 12.0 }
summary_prices = { input = 0.3, cached_input = 0.3, cache_write = 0.3, output = 2.5 }
"#;
        let VoiceConfig::On(on) = voice_of(base) else {
            panic!("valid Gemini settings expected");
        };
        assert_eq!(
            on.settings.provider,
            cataly_voice::Provider::Gemini {
                live_prices: cataly_voice::settings::starting::gemini::LIVE_PRICES
            }
        );
        assert_eq!(
            on.settings.api_base,
            "https://generativelanguage.googleapis.com"
        );
        let refused = |extra: &str| -> Vec<String> {
            let VoiceConfig::Refused(errors) = voice_of(&format!("{base}{extra}")) else {
                panic!("refused expected for {extra}");
            };
            errors.into_iter().map(|e| e.path).collect()
        };
        assert_eq!(
            refused("backend_model = \"gpt-5.6-luna\"\nreasoning_effort = \"low\"\n"),
            ["voice.backend_model", "voice.reasoning_effort"]
        );
        assert_eq!(refused("transport = \"webrtc\"\n"), ["voice.transport"]);
        assert_eq!(refused("delegation = \"client\"\n"), ["voice.delegation"]);
        let slashed = base.replace("\"gemini-4-live\"", "\"google/gemini-4-live\"");
        let VoiceConfig::Refused(errors) = voice_of(&slashed) else {
            panic!("refused expected for a provider/ Gemini model");
        };
        assert_eq!(errors[0].path, "voice.speech_model");
        assert_eq!(
            refused("speech_price_per_minute = 0.05\n"),
            ["voice.speech_price_per_minute"]
        );
        let missing = base.replace("live_prices", "#live_prices");
        let VoiceConfig::Refused(errors) = voice_of(&missing) else {
            panic!("refused expected without live_prices");
        };
        assert_eq!(errors[0].path, "voice.live_prices");
        let unknown = base.replace("\"gemini\"\n", "\"bard\"\n");
        let VoiceConfig::Refused(errors) = voice_of(&unknown) else {
            panic!("refused expected for an unknown provider");
        };
        assert!(errors.iter().any(|e| e.path == "voice.provider"));
        let openai = base.replace("provider = \"gemini\"\n", "");
        let VoiceConfig::Refused(errors) = voice_of(&openai) else {
            panic!("refused expected: live_prices without Gemini");
        };
        assert!(errors.iter().any(|e| e.path == "voice.live_prices"));
    }

    #[cfg(feature = "voice")]
    #[test]
    fn voice_string_settings_trim_whitespace_and_normalize_keywords() {
        let abs_key = format!("{}/voice-key ", crate::config::tests::PATH_PREFIX);
        let padded = format!(
            r#"
[discord]
guild = "100000000000000001"
owner = "100000000000000002"
channels = ["100000000000000005"]
[voice]
enabled = true
provider = " OpenAI "
voice_channel = " 100000000000000003 "
text_channel = " 100000000000000004 "
speech_model = " openai/gpt-live-1 "
backend_model = " gpt-5.6-luna "
summary_model = " gpt-6-luna "
voice = " marin "
reasoning_effort = " Low "
delegation = " Client "
zone = " UTC "
transport = " WebSocket "
api_base = " https://api.openai.com "
key_file = "{abs_key}"
search_price = 0.01
backend_prices = {{ input = 0.2, cached_input = 0.02, cache_write = 0.25, output = 1.2 }}
summary_prices = {{ input = 0.1, cached_input = 0.01, cache_write = 0.125, output = 0.5 }}
"#
        );
        let VoiceConfig::On(on) = voice_of(&padded) else {
            panic!("trimmed voice settings expected to parse cleanly");
        };
        assert_eq!(on.settings.voice_channel, 100_000_000_000_000_003);
        assert_eq!(on.settings.text_channel, 100_000_000_000_000_004);
        assert_eq!(on.settings.speech_model, "openai/gpt-live-1");
        assert_eq!(on.settings.summary_model, "gpt-6-luna");
        assert_eq!(on.settings.voice, "marin");
        assert_eq!(on.settings.zone, "UTC");
        assert_eq!(on.settings.transport, cataly_voice::Transport::WebSocket);
        assert_eq!(on.settings.api_base, "https://api.openai.com");
        assert_eq!(on.key_file.as_deref(), Some(std::path::Path::new(&abs_key)));
        assert!(matches!(
            on.settings.provider,
            cataly_voice::Provider::OpenAi {
                ref backend_model,
                ref reasoning_effort,
                delegation: cataly_voice::DelegationMode::Client,
                ..
            } if backend_model == "gpt-5.6-luna" && reasoning_effort == "low"
        ));

        let codex = r#"
[discord]
guild = "100000000000000001"
owner = "100000000000000002"
channels = ["100000000000000004"]
[voice]
enabled = true
provider = " Codex "
voice_channel = " 100000000000000003 "
text_channel = " 100000000000000004 "
voice = " Cove "
transport = " WebRTC "
"#;
        let VoiceConfig::On(codex_on) = voice_of(codex) else {
            panic!("trimmed codex voice settings expected to parse cleanly");
        };
        assert_eq!(codex_on.settings.provider, cataly_voice::Provider::Codex);
        assert_eq!(codex_on.settings.voice, "cove");
        assert_eq!(codex_on.settings.transport, cataly_voice::Transport::WebRtc);
    }
}
