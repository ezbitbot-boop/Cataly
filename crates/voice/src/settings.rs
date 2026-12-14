//! Voice settings (VOICE-01, VOICE req. 49-50). `cataly`'s config module reads the owner's TOML into
//! this struct and checks each field with the functions here, so the rules live in one place.

use std::time::Duration;

/// Which transport carries the realtime session (owner decision 11).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// JSON events with base64 PCM over one WebSocket.
    WebSocket,
    /// An SDP offer over HTTPS, then Opus over SRTP and a data channel for events.
    WebRtc,
}

impl Transport {
    /// Parses `websocket` or `webrtc`.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "websocket" => Some(Self::WebSocket),
            "webrtc" => Some(Self::WebRtc),
            _ => None,
        }
    }

    /// The configured name.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::WebSocket => "websocket",
            Self::WebRtc => "webrtc",
        }
    }
}

/// Per-million-token prices in USD.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Prices {
    /// Uncached input tokens.
    pub input: f64,
    /// Cached input tokens.
    pub cached_input: f64,
    /// Tokens written to the prompt cache.
    pub cache_write: f64,
    /// Output tokens.
    pub output: f64,
}

/// Per-million-token prices of a Gemini Live session in USD, by modality. Gemini bills the speech
/// model's own tokens: what it hears and says as audio, and the text around it (instructions, tool
/// results, transcripts it reads back, thinking).
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct LivePrices {
    /// Text (and any other non-audio) input tokens.
    pub text_input: f64,
    /// Audio input tokens.
    pub audio_input: f64,
    /// Text output tokens, thinking included.
    pub text_output: f64,
    /// Audio output tokens.
    pub audio_output: f64,
}

/// Who runs GPT-Live's delegated work (facts, status and work the speech model hands off).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DelegationMode {
    /// GPT-Live calls the configured Responses model and forwards its events (`OpenAI`).
    Responses,
    /// GPT-Live only announces a delegation; voice runs the Responses model itself and returns
    /// the result. The mode gateways such as Vercel AI Gateway support.
    Client,
}

impl DelegationMode {
    /// Parses `responses` or `client`.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "responses" => Some(Self::Responses),
            "client" => Some(Self::Client),
            _ => None,
        }
    }
}

/// Who runs the realtime session, with what only that provider needs.
#[derive(Debug, Clone, PartialEq)]
pub enum Provider {
    /// `OpenAI` GPT-Live (directly, or through a compatible gateway): the speech model delegates
    /// facts, status and work to a Responses backend model that calls the tools.
    OpenAi {
        /// The delegated backend model.
        backend_model: String,
        /// Backend token prices.
        backend_prices: Prices,
        /// Backend reasoning effort.
        reasoning_effort: String,
        /// Who runs the backend model.
        delegation: DelegationMode,
    },
    /// Google Gemini Live: the speech model calls the tools itself and bills its own tokens.
    Gemini {
        /// The speech model's token prices.
        live_prices: LivePrices,
    },
    /// Realtime audio through the `ChatGPT` subscription of the signed-in Codex CLI.
    Codex,
}

impl Provider {
    /// The configured name.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Self::OpenAi { .. } => "openai",
            Self::Gemini { .. } => "gemini",
            Self::Codex => "codex",
        }
    }

    /// The HTTP header that carries the provider key, with its value.
    #[must_use]
    pub fn auth(&self, key: &str) -> Option<(&'static str, String)> {
        match self {
            Self::OpenAi { .. } => Some(("authorization", format!("Bearer {key}"))),
            Self::Gemini { .. } => Some(("x-goog-api-key", key.to_string())),
            Self::Codex => None,
        }
    }
}

/// Validated voice settings.
#[derive(Debug, Clone, PartialEq)]
pub struct Settings {
    /// The Discord guild (from the Discord settings).
    pub guild: u64,
    /// The owner's Discord user ID (from the Discord settings).
    pub owner: u64,
    /// The guild voice channel the bot joins.
    pub voice_channel: u64,
    /// The text channel for notes, notices and summaries.
    pub text_channel: u64,
    /// The realtime speech model.
    pub speech_model: String,
    /// The end-of-session summary model.
    pub summary_model: String,
    /// The output voice.
    pub voice: String,
    /// Summary token prices.
    pub summary_prices: Prices,
    /// USD per completed web search (may be 0).
    pub search_price: f64,
    /// Who runs the realtime session.
    pub provider: Provider,
    /// The owner's conversation preferences, appended to the instructions.
    pub preferences: String,
    /// IANA zone name of the ledger's days; resolved by the host.
    pub zone: String,
    /// Speech per day.
    pub daily_cap: Duration,
    /// Speech over all days; zero means off.
    pub total_cap: Duration,
    /// Estimated spending per day in USD.
    pub spending_cap_usd: f64,
    /// Silence after which a session closes.
    pub idle_close: Duration,
    /// Owner level that counts as speech, in dBFS.
    pub wake_dbfs: f64,
    /// USD per minute of speech, for the summary's estimate only (`OpenAI`, which bills time).
    pub speech_price_per_minute: Option<f64>,
    /// The realtime transport. Gemini Live runs over WebSocket only.
    pub transport: Transport,
    /// The provider's API (`https://api.openai.com`, `https://generativelanguage.googleapis.com`),
    /// or a loopback `http://` URL in tests.
    pub api_base: String,
}

/// Defaults of the optional settings (VOICE req. 50).
pub mod defaults {
    use std::time::Duration;
    /// Backend reasoning effort.
    pub const REASONING_EFFORT: &str = "low";
    /// The ledger's zone.
    pub const ZONE: &str = "UTC";
    /// Speech per day.
    pub const DAILY_CAP: Duration = Duration::from_mins(30);
    /// Estimated spending per day in USD.
    pub const SPENDING_CAP_USD: f64 = 3.0;
    /// Silence before a session closes.
    pub const IDLE_CLOSE: Duration = Duration::from_secs(120);
    /// Owner level that counts as speech.
    pub const WAKE_DBFS: f64 = -45.0;
    /// The `OpenAI` API.
    pub const API_BASE: &str = "https://api.openai.com";
    /// The Gemini API.
    pub const GEMINI_API_BASE: &str = "https://generativelanguage.googleapis.com";
}

/// Starting values for the required models, voice and prices: what `cataly setup --voice on`
/// writes where the config names none, and what the gated live test runs with unless told
/// otherwise. The prices only feed the spending cap's estimate; the owner checks them against
/// the provider's current price list, since the cap is only as good as they are. The top level
/// holds `OpenAI`'s values, [`gemini`](starting::gemini) Gemini's.
pub mod starting {
    use super::Prices;
    /// Realtime speech model.
    pub const SPEECH_MODEL: &str = "gpt-live-1";
    /// Model that answers.
    pub const BACKEND_MODEL: &str = "gpt-5.6-luna";
    /// Model that summarises.
    pub const SUMMARY_MODEL: &str = "gpt-6-luna";
    /// Voice name.
    pub const VOICE: &str = "marin";
    /// USD per million tokens of the backend model.
    pub const BACKEND_PRICES: Prices = Prices {
        input: 0.25,
        cached_input: 0.025,
        cache_write: 0.3,
        output: 2.0,
    };
    /// USD per million tokens of the summary model.
    pub const SUMMARY_PRICES: Prices = BACKEND_PRICES;
    /// USD per web search.
    pub const SEARCH_PRICE: f64 = 0.01;
    /// USD per minute of speech.
    pub const SPEECH_PRICE_PER_MINUTE: f64 = 0.06;

    /// Gemini's starting values (Gemini API pricing of December 2026).
    pub mod gemini {
        use super::super::{LivePrices, Prices};
        /// Realtime speech model.
        pub const SPEECH_MODEL: &str = "gemini-4-live";
        /// Model that summarises.
        pub const SUMMARY_MODEL: &str = "gemini-3.5-flash-lite";
        /// Voice name.
        pub const VOICE: &str = "Kore";
        /// USD per million tokens of the speech model.
        pub const LIVE_PRICES: LivePrices = LivePrices {
            text_input: 0.75,
            audio_input: 3.0,
            text_output: 4.5,
            audio_output: 12.0,
        };
        /// USD per million tokens of the summary model; it has no prompt cache, so cached and
        /// written tokens cost what input does.
        pub const SUMMARY_PRICES: Prices = Prices {
            input: 0.3,
            cached_input: 0.3,
            cache_write: 0.3,
            output: 2.5,
        };
        /// USD per Google Search query the model runs.
        pub const SEARCH_PRICE: f64 = 0.014;
    }
}

/// A price: finite and not negative.
#[must_use]
pub fn valid_price(p: f64) -> bool {
    p.is_finite() && p >= 0.0
}

/// The wake level: strictly between -120 and 0 dBFS.
#[must_use]
pub fn valid_wake(dbfs: f64) -> bool {
    dbfs.is_finite() && dbfs > -120.0 && dbfs < 0.0
}

/// Reasoning effort names the backend accepts.
#[must_use]
pub fn valid_effort(e: &str) -> bool {
    matches!(e, "minimal" | "low" | "medium" | "high")
}

/// Voice names: 1-64 of letters, digits, `.`, `-`, `_`.
#[must_use]
pub fn valid_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
}

/// Model names: what [`valid_name`] takes, or `provider/model` (as gateways name models), each
/// part such a name, 1-128 characters in all.
#[must_use]
pub fn valid_model(s: &str) -> bool {
    s.len() <= 128 && s.split('/').count() <= 2 && s.split('/').all(valid_name)
}
