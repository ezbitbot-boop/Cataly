//! What the one Gateway connection shares with voice (VOICE-03, VOICE req. 51): the extra intents,
//! the dispatches voice reads and the frames voice sends (op 4). The relay knows no voice types; the
//! hub's voice task supplies the callbacks, so a build without voice carries none of it.

use serde_json::Value;

use super::Snowflake;
use super::gateway::Ops;
use crate::config::Config;

/// Dispatches handed to the tap.
pub(crate) const DISPATCHES: [&str; 7] = [
    "GUILD_CREATE",
    "GUILD_DELETE",
    "CHANNEL_CREATE",
    "CHANNEL_UPDATE",
    "CHANNEL_DELETE",
    "VOICE_STATE_UPDATE",
    "VOICE_SERVER_UPDATE",
];

/// A Gateway fact for the tap. Only a voice build reads them.
#[cfg_attr(not(feature = "voice"), allow(dead_code))]
#[derive(Debug, Clone, Copy)]
pub(crate) enum Seen<'a> {
    /// READY or RESUMED: the bot's user ID and whether voice states were resumed.
    Up { bot: u64, resumed: bool },
    /// One of [`DISPATCHES`].
    Dispatch(&'a str, &'a Value),
    /// Intake lost access to a watched channel.
    Unlisted(Snowflake),
    /// The connection went down.
    Down,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VoiceCommand {
    Start { work: bool },
    Stop,
}

/// A reserved voice command in owner intake. Only a live, exact channel message carries an action.
#[derive(Clone, Copy)]
#[cfg_attr(not(feature = "voice"), allow(dead_code))]
pub(crate) struct OwnerVoiceCommand {
    pub(crate) guild: Option<Snowflake>,
    pub(crate) room: Snowflake,
    pub(crate) owner: Snowflake,
    pub(crate) message: Snowflake,
    pub(crate) action: Option<VoiceCommand>,
}

/// The tap on the Gateway connection.
pub(crate) struct Tap {
    /// Whether the config wants the tap: voice intents are requested only then.
    pub(crate) wanted: Box<dyn Fn(&Config) -> bool + Send + Sync>,
    pub(crate) seen: Box<dyn Fn(Seen<'_>) + Send + Sync>,
    /// True when the control belongs to voice and must not go to ordinary text intake.
    pub(crate) command: Box<dyn Fn(OwnerVoiceCommand) -> bool + Send + Sync>,
    /// Frames to send once the connection is established.
    pub(crate) ops: Ops,
}
