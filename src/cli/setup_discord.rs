//! The Discord part of `cataly setup`. Discord leaves three steps to the owner, because they need
//! his own Discord login: making the application, copying its bot token, and adding the bot to a
//! server through the invite link. Everything else runs here on the bot's token: the token is
//! checked (`GET /users/@me`); the Message Content intent is read from the application. Only on
//! Apply is a typed token saved or a missing intent requested (`PATCH /applications/@me`); the
//! invite link carries exactly the permissions Cataly uses; the servers the bot is in are read until
//! it joins one; the lead's channel and the `cataly-ops` destination the config already names are
//! kept by their IDs, whatever their names now, and made again only when Discord says the channel
//! is gone (unknown channel); a watched forum with a status tag is kept as the work-session forum
//! whatever its name; otherwise text channels named `cataly` and `cataly-ops` and the forum
//! `cataly-work` are found, and missing ones are created only once the owner said yes to the
//! setup; no other channel is touched. The forum is the one optional channel: when it cannot be
//! made, setup says so and goes on. The owner is the application's owner unless `--owner` or the
//! config names someone. Every fact is read again on each run and a setting is written only when
//! it differs, so a second run changes nothing.
//!
//! At a terminal the token is asked for without echo; a script saves it in the token file. A step
//! that still needs the owner ends the run with exit status 1 and names that step.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};

use super::args::Parsed;
use super::out;
use super::setup::Terminal;
use crate::config::file;
use crate::config::{self, Config, Destination, Language, sha256_hex};
use crate::lanes::ThreadStatus;
use crate::relay::discord::threads::work_forum;
use crate::relay::discord::{API, ChannelRef, Rest, RestError, Snowflake};
use crate::relay::http::Base;
use crate::sys::paths::Paths;

const PORTAL: &str = "https://discord.com/developers/applications";
const INVITE: &str = "https://discord.com/oauth2/authorize";
/// The Message Content intent: the flag for bots in 100 or more servers (granted after review),
/// and the one for bots in fewer.
const MESSAGE_CONTENT: u64 = 1 << 18;
const MESSAGE_CONTENT_LIMITED: u64 = 1 << 19;
/// The application flags a bot may set itself: the presence, members and message content intents
/// of a bot in fewer than 100 servers.
const LIMITED_INTENTS: u64 = (1 << 13) | (1 << 15) | MESSAGE_CONTENT_LIMITED;
/// What Cataly does in its server: manage channels (setup creates its own), add reactions, view
/// channels, send messages, embed links (ops alerts), attach files (ops artwork), read message
/// history, connect and speak in a voice channel (voice calls), manage threads, create public
/// threads, send messages in threads, pin messages (the ops panel also works unpinned).
const PERMISSIONS: u64 = (1 << 4)
    | (1 << 6)
    | VIEW_CHANNEL
    | (1 << 11)
    | EMBED_LINKS
    | ATTACH_FILES
    | (1 << 16)
    | CONNECT
    | SPEAK
    | (1 << 34)
    | (1 << 35)
    | (1 << 38)
    | (1 << 51);
const ADMINISTRATOR: u64 = 1 << 3;
const VIEW_CHANNEL: u64 = 1 << 10;
const EMBED_LINKS: u64 = 1 << 14;
const ATTACH_FILES: u64 = 1 << 15;
const CONNECT: u64 = 1 << 20;
const SPEAK: u64 = 1 << 21;
/// What the bot needs in the voice channel, with Discord's names.
const VOICE_NEEDS: [(u64, &str); 3] = [
    (VIEW_CHANNEL, "View Channel"),
    (CONNECT, "Connect"),
    (SPEAK, "Speak"),
];
/// The lead's channel and the job notices' channel (also the name of the destination for it).
pub(super) const LEAD: &str = "cataly";
pub(super) const OPS: &str = "cataly-ops";
/// The forum work sessions open their threads in, as posts tagged with their status.
pub(super) const WORK: &str = crate::relay::discord::threads::WORK_FORUM;
/// The category `#cataly`, `#cataly-ops` and `#cataly-work` are created in (issue #278). One
/// fixed name; a category the owner renamed is kept by the channels still in it.
const CATEGORY: &str = "Cataly";
/// How often the server list is read while waiting for the bot to join.
const POLL: Duration = Duration::from_secs(3);
/// How long a run at a terminal waits for the bot to join, unless `--wait` says otherwise.
const JOIN_WAIT: Duration = Duration::from_mins(10);
/// The longest `--wait`.
const WAIT_MAX: Duration = Duration::from_hours(1);
/// Tries at one step before the run stops and asks for a new run.
const TRIES: usize = 5;
/// The hub's secret-file limit, including the final newline when setup saves a token.
const TOKEN_MAX: u64 = 64 * 1024;

/// What the run found, for the report.
#[derive(Default)]
pub(super) struct Found {
    stage: &'static str,
    token_file: PathBuf,
    bot: Option<Value>,
    application: Option<Snowflake>,
    message_content: Option<&'static str>,
    invite: Option<String>,
    guilds: Vec<Value>,
    guild: Option<Value>,
    channels: Vec<Value>,
    /// The category new channels go in: its ID (`null` until made) and state. Set when a channel
    /// is to be created or the category exists.
    category: Option<Value>,
    owner: Option<Value>,
}

impl Found {
    fn failure(&self, next: String) -> Stop {
        (self.report(Some(&next)), next)
    }

    pub(super) fn report(&self, next: Option<&str>) -> Value {
        json!({
            "stage": self.stage,
            "next": next,
            "token_file": self.token_file.display().to_string(),
            "bot": self.bot,
            "application": self.application.map(|a| a.to_string()),
            "message_content": self.message_content,
            "invite": self.invite,
            "guilds": self.guilds,
            "guild": self.guild,
            "channels": self.channels,
            "category": self.category,
            "owner": self.owner,
        })
    }
}

/// The owner as `--owner` names him.
#[derive(Clone, Copy)]
enum OwnerFlag {
    Id(Snowflake),
    Application,
}

/// The `--guild`, `--owner` and `--wait` flags, checked.
pub(super) struct Flags {
    guild: Option<Snowflake>,
    owner: Option<OwnerFlag>,
    wait: Option<Duration>,
}

impl Flags {
    pub(super) fn parse(p: &Parsed) -> Result<Self, String> {
        let wait = p
            .value("--wait")
            .map(|w| {
                config::parse_duration(w.trim())
                    .filter(|d| *d <= WAIT_MAX)
                    .ok_or("--wait: expected a duration up to 1h, such as 5m")
            })
            .transpose()?;
        let guild = p
            .value("--guild")
            .map(|g| Snowflake::parse(g.trim()).ok_or("--guild: expected the server's Discord ID"))
            .transpose()?;
        let owner = p
            .value("--owner")
            .map(|o| {
                let o = o.trim();
                if o.eq_ignore_ascii_case("app") {
                    Ok(OwnerFlag::Application)
                } else {
                    Snowflake::parse(o)
                        .map(OwnerFlag::Id)
                        .ok_or("--owner: expected your Discord user ID, or app")
                }
            })
            .transpose()?;
        Ok(Self { guild, owner, wait })
    }
}

/// Discord once every step that needs the owner is done: what the config gets.
pub(super) struct Discord {
    rest: Rest,
    /// Only the authenticated client holds a typed token. Neither it nor the snapshot is reported.
    token_before: file::Snapshot,
    pub(super) save_token: bool,
    pub(super) found: Found,
    pub(super) bot: String,
    /// The bot account as Discord reported it (its avatar and banner hashes among it).
    me: Value,
    /// The application as Discord reported it (its icon hash among it).
    app: Value,
    pub(super) guild: Snowflake,
    pub(super) server: String,
    /// The three channels; `None` until created (the forum stays `None` when it cannot be made).
    pub(super) lead: Option<Snowflake>,
    pub(super) ops: Option<Snowflake>,
    /// Setup sets the `cataly-ops` destination: the config names none, or its channel is gone.
    pub(super) ops_set: bool,
    /// The work-session forum.
    pub(super) work: Option<Snowflake>,
    /// The category new channels go in, when it exists: the one a kept channel sits in, else the
    /// `Cataly` one.
    category: Option<Snowflake>,
    /// Only the forum is missing: it goes beside the home channel, in `category` (the home
    /// channel's) or at the top, and no category is made for it.
    forum_beside_home: bool,
    pub(super) owner: Snowflake,
    pub(super) owner_source: &'static str,
}

/// Why the run stopped: the report so far and the step that still needs the owner.
pub(super) type Stop = (Value, String);

struct Flow<'a> {
    paths: &'a Paths,
    config: &'a Config,
    term: Option<&'a Terminal>,
    as_json: bool,
    flags: &'a Flags,
    found: Found,
}

/// Runs the Discord steps against `config` (the config file as it is now).
pub(super) async fn discover(
    paths: &Paths,
    config: &Config,
    term: Option<&Terminal>,
    as_json: bool,
    flags: &Flags,
) -> Result<Discord, Stop> {
    let mut flow = Flow {
        paths,
        config,
        term,
        as_json,
        flags,
        found: Found::default(),
    };
    flow.steps().await.map_err(|next| flow.found.failure(next))
}

/// What the channel step found.
struct Channels {
    /// The lead's channel, the ops channel and the work-session forum; `None` for one to create.
    lead: Option<Snowflake>,
    ops: Option<Snowflake>,
    /// Whether setup sets the `cataly-ops` destination.
    ops_set: bool,
    work: Option<Snowflake>,
    /// The category new channels go in, when it exists; the home channel's when only the forum is
    /// missing.
    category: Option<Snowflake>,
    /// Only the forum is missing, so it goes beside the home channel.
    forum_beside_home: bool,
}

impl Flow<'_> {
    async fn steps(&mut self) -> Result<Discord, String> {
        self.found.token_file =
            crate::jobs::owner::health::token_path(self.config, &self.paths.config_file);
        let token_before = file::snapshot_bounded(&self.found.token_file, TOKEN_MAX)
            .map_err(|e| self.stop("token", format!("token file: {e}")))?;
        let stored = token_before.bytes.as_deref().unwrap_or_default();
        let (rest, me, save_token) = self.token(stored).await?;
        let bot = me.get("username").and_then(Value::as_str).unwrap_or("?");
        let id = me.get("id").and_then(Value::as_str).unwrap_or_default();
        self.found.bot = Some(json!({ "id": id, "username": bot }));
        let app = application(&rest)
            .await
            .map_err(|e| self.stop("intent", e))?;
        self.found.application = app
            .get("id")
            .and_then(Value::as_str)
            .and_then(Snowflake::parse);
        self.found.message_content = Some(if intent_on(&app) { "on" } else { "off" });
        let (guild, server) = self.server(&rest).await?;
        let channels = self.channels(&rest, guild).await?;
        let (owner, owner_source) = self.owner_id(&app)?;
        self.found.stage = "ready";
        Ok(Discord {
            rest,
            token_before,
            save_token,
            found: std::mem::take(&mut self.found),
            bot: bot.to_string(),
            me,
            app,
            guild,
            server,
            lead: channels.lead,
            ops: channels.ops,
            ops_set: channels.ops_set,
            work: channels.work,
            category: channels.category,
            forum_beside_home: channels.forum_beside_home,
            owner,
            owner_source,
        })
    }

    fn say(&self, line: &str) {
        if !self.as_json {
            out::line(line);
        }
    }

    fn stop(&mut self, stage: &'static str, next: String) -> String {
        self.found.stage = stage;
        next
    }

    /// The authenticated client, the account Discord returned and whether to save its token.
    async fn token(&mut self, stored: &[u8]) -> Result<(Rest, Value, bool), String> {
        let wizard = out::wizard_active();
        let base = match &self.config.discord.api_base {
            Some(b) => b.clone(),
            None => Base::parse(API).map_err(|e| self.stop("token", e))?,
        };
        let path = self.found.token_file.clone();
        let Ok(text) = std::str::from_utf8(stored) else {
            return Err(self.stop("token", format!("{} is not text", path.display())));
        };
        let token = text.trim();
        if token.is_empty() {
            #[cfg(windows)]
            if !self.as_json {
                out::wizard_link(PORTAL);
            }
            for line in portal_steps(&path, self.term.is_some()) {
                self.say(&line);
            }
        } else {
            match bot(&base, token).await {
                Ok((rest, me)) => return Ok((rest, me, false)),
                Err((true, why)) => {
                    let line = format!(
                        "Discord refused the token in {} ({why}). In the Developer Portal: \
                         Bot, Reset Token, then copy the new one.",
                        path.display()
                    );
                    if self.term.is_none() {
                        return Err(self.stop("token", line));
                    }
                    self.say(&line);
                }
                Err((false, why)) => {
                    return Err(self.stop("token", format!("cannot reach Discord: {why}")));
                }
            }
        }
        let Some(term) = self.term else {
            let next = format!(
                "make the bot in the Developer Portal ({PORTAL}) and save its token in {} (chmod 600), then run cataly setup again",
                path.display()
            );
            return Err(self.stop("token", next));
        };
        let prompt = if wizard {
            "Paste your Discord bot token:"
        } else {
            "Bot token (not shown):"
        };
        for _ in 0..TRIES {
            let Some(typed) = term.hidden(prompt) else {
                let next = if wizard {
                    "No token was entered. Select Retry to paste your bot token.".to_string()
                } else {
                    format!(
                        "no token given; save it in {} and run cataly setup again",
                        path.display()
                    )
                };
                return Err(self.stop("token", next));
            };
            if typed.is_empty() {
                continue;
            }
            if u64::try_from(typed.len()).unwrap_or(u64::MAX) >= TOKEN_MAX {
                self.say("That token is too long to save. Copy only the bot token.");
                continue;
            }
            match bot(&base, &typed).await {
                Ok((rest, me)) => return Ok((rest, me, true)),
                Err((true, why)) => self.say(&format!("Discord refused that token ({why})")),
                Err((false, why)) => {
                    return Err(self.stop("token", format!("cannot reach Discord: {why}")));
                }
            }
        }
        let next = if wizard {
            "Discord didn't accept the token. Copy the current bot token from the Developer Portal, then select Retry."
        } else {
            "no token Discord accepts yet; run cataly setup again"
        };
        Err(self.stop("token", next.into()))
    }

    /// The invite link: the bot scope with Cataly's permissions.
    fn invite(&mut self) -> String {
        let link = invite_link(self.found.application);
        self.found.invite = Some(link.clone());
        link
    }

    /// The server the bot is in, after the owner added it through the invite link.
    async fn server(&mut self, rest: &Rest) -> Result<(Snowflake, String), String> {
        let wizard = out::wizard_active();
        let wanted = self.flags.guild.or(self.config.discord.guild);
        let mut guilds = self.guild_list(rest).await?;
        let present = |list: &[(Snowflake, String)]| match wanted {
            Some(w) => list.iter().any(|(id, _)| *id == w),
            None => !list.is_empty(),
        };
        let link = self.invite();
        if !present(&guilds) {
            #[cfg(windows)]
            if self.found.application.is_some() && !self.as_json {
                out::wizard_link(&link);
            }
            self.say(&format!(
                "Add the bot to your server: open {link}, pick the server, then Authorize."
            ));
            self.say(
                "The link asks for Pin Messages so the ops panel can pin its message; without it the panel still works, unpinned.",
            );
            let wait = self.flags.wait.unwrap_or(if self.term.is_some() {
                JOIN_WAIT
            } else {
                Duration::ZERO
            });
            if !wait.is_zero() {
                let secs = wait.as_secs();
                let span = if secs < 120 {
                    format!("{secs} s")
                } else {
                    format!("{} min", secs.div_ceil(60))
                };
                if wizard {
                    self.say(&format!(
                        "Waiting up to {span} for the bot to join. Setup will continue automatically."
                    ));
                } else {
                    self.say(&format!(
                        "Waiting up to {span} for the bot to join (Ctrl-C stops; run setup again later)."
                    ));
                }
            }
            let deadline = tokio::time::Instant::now() + wait;
            while !present(&guilds) && tokio::time::Instant::now() + POLL <= deadline {
                #[cfg(windows)]
                if self.term.is_some_and(Terminal::wizard_closed) {
                    return Err(self.stop("guild", "Discord setup was stopped.".into()));
                }
                tokio::time::sleep(POLL).await;
                guilds = self.guild_list(rest).await?;
            }
            if !present(&guilds) {
                let what = wanted.map_or_else(
                    || "the bot is in no server yet".to_string(),
                    |w| format!("the bot is not in server {w}"),
                );
                let retry = if wizard {
                    "then select Retry"
                } else {
                    "then run cataly setup again"
                };
                return Err(self.stop("guild", format!("{what}: open {link}, add it, {retry}")));
            }
        }
        let chosen = match (wanted, guilds.as_slice()) {
            (Some(w), list) => list.iter().find(|(id, _)| *id == w).cloned(),
            (None, [one]) => Some(one.clone()),
            (None, list) => self.pick(list),
        };
        let Some((id, name)) = chosen else {
            let names: Vec<String> = guilds.iter().map(|(id, n)| format!("{n} ({id})")).collect();
            let next = if wizard {
                "select Retry and choose your server"
            } else {
                "name yours with --guild <id>"
            };
            return Err(self.stop(
                "guild",
                format!(
                    "the bot is in {} servers: {}; {next}",
                    guilds.len(),
                    names.join(", ")
                ),
            ));
        };
        self.found.guild = Some(json!({ "id": id.to_string(), "name": name }));
        Ok((id, name))
    }

    async fn guild_list(&mut self, rest: &Rest) -> Result<Vec<(Snowflake, String)>, String> {
        let list = rest
            .guilds()
            .await
            .map_err(|e| self.stop("guild", format!("reading the bot's servers: {e}")))?;
        let guilds: Vec<(Snowflake, String)> = list
            .iter()
            .filter_map(|g| {
                let id = g
                    .get("id")
                    .and_then(Value::as_str)
                    .and_then(Snowflake::parse)?;
                let name = g.get("name").and_then(Value::as_str).unwrap_or("?");
                Some((id, name.to_string()))
            })
            .collect();
        self.found.guilds = guilds
            .iter()
            .map(|(id, name)| json!({ "id": id.to_string(), "name": name }))
            .collect();
        Ok(guilds)
    }

    /// The owner's choice among several servers, at the terminal.
    fn pick(&self, list: &[(Snowflake, String)]) -> Option<(Snowflake, String)> {
        let term = self.term?;
        self.say("The bot is in several servers:");
        for (i, (id, name)) in list.iter().enumerate() {
            self.say(&format!("  {}. {name} ({id})", i + 1));
        }
        for _ in 0..TRIES {
            let answer = term.ask(&format!("Which one is yours? [1-{}]", list.len()))?;
            if let Some(g) = answer
                .parse::<usize>()
                .ok()
                .and_then(|n| n.checked_sub(1))
                .and_then(|i| list.get(i))
            {
                return Some(g.clone());
            }
        }
        None
    }

    /// The lead's channel, `#cataly-ops` and the work-session forum: the ones the config names
    /// (the forum: the watched one with a status tag), kept by their IDs whatever their names now,
    /// else the channels with those names (text channels; a forum for `#cataly-work`); `None` for
    /// one to create. A configured channel counts as gone only when Discord says so (unknown
    /// channel); any other failure stops the run, so no channel is made on a guess. The flag says
    /// whether setup sets the `cataly-ops` destination.
    /// Also the category channels to create go in: the one a channel the config names still sits
    /// in, whatever the owner renamed it to, else the category named `Cataly`; existing channels
    /// stay where they are.
    async fn channels(&mut self, rest: &Rest, guild: Snowflake) -> Result<Channels, String> {
        let all = rest
            .guild_channels(guild)
            .await
            .map_err(|e| self.stop("channels", format!("reading the server's channels: {e}")))?;
        let mut ids = Vec::new();
        let mut kept = Vec::new();
        let mut ops_set = true;
        for name in [LEAD, OPS, WORK] {
            let mut gone = None;
            match configured(self.config, &all, name) {
                Configured::Nothing => {}
                Configured::Kept => {
                    self.found
                        .channels
                        .push(json!({ "name": name, "id": null, "state": "configured" }));
                    ids.push(None);
                    ops_set = false;
                    continue;
                }
                Configured::Id(id) => {
                    if self.exists(rest, &all, name, id).await? {
                        self.found.channels.push(
                            json!({ "name": name, "id": id.to_string(), "state": "configured" }),
                        );
                        ids.push(Some(id));
                        kept.push(id);
                        if name == OPS {
                            ops_set = false;
                        }
                        continue;
                    }
                    self.say(&format!(
                        "#{name}: the channel {id} in the config is gone from Discord; setup finds \
                         or makes a new #{name}"
                    ));
                    gone = Some(id.to_string());
                }
            }
            let (kind, shown) = if name == WORK {
                (15, "forums")
            } else {
                (0, "text channels")
            };
            let same: Vec<Snowflake> = all
                .iter()
                .filter(|c| {
                    c.get("type").and_then(Value::as_u64) == Some(kind)
                        && c.get("name").and_then(Value::as_str) == Some(name)
                })
                .filter_map(|c| {
                    c.get("id")
                        .and_then(Value::as_str)
                        .and_then(Snowflake::parse)
                })
                .collect();
            match same.as_slice() {
                [one] => {
                    self.found.channels.push(
                        json!({ "name": name, "id": one.to_string(), "state": "existing", "gone": gone }),
                    );
                    ids.push(Some(*one));
                    if name == WORK && work_forum(&[*one], &all).is_none() {
                        self.say(&untagged());
                    }
                }
                [] => {
                    self.found.channels.push(
                        json!({ "name": name, "id": null, "state": "missing", "gone": gone }),
                    );
                    ids.push(None);
                }
                more => {
                    return Err(self.stop(
                        "channels",
                        format!(
                            "{} {shown} are named #{name}; rename all but one, then run setup again",
                            more.len()
                        ),
                    ));
                }
            }
        }
        let lead = ids.first().copied().flatten();
        let ops = ids.get(1).copied().flatten();
        let work = ids.get(2).copied().flatten();
        let text_missing = lead.is_none() || (ops.is_none() && ops_set);
        let forum_beside_home = lead.is_some() && !text_missing && work.is_none();
        let category = self.category_for(&all, lead, &kept, text_missing, forum_beside_home)?;
        Ok(Channels {
            lead,
            ops,
            ops_set,
            work,
            category,
            forum_beside_home,
        })
    }

    /// The category new channels go in: when a text channel is to be made, the one a kept channel
    /// sits in (see [`beside`]); the home channel's when only the forum is missing (or none, at the
    /// top like it), so two categories named like Cataly's stop nothing that ran before the forum
    /// existed; otherwise the `Cataly` category.
    fn category_for(
        &mut self,
        all: &[Value],
        lead: Option<Snowflake>,
        kept: &[Snowflake],
        text_missing: bool,
        forum_beside_home: bool,
    ) -> Result<Option<Snowflake>, String> {
        if let Some((id, name)) = beside(all, kept).filter(|_| text_missing) {
            self.found.category =
                Some(json!({ "name": name, "id": id.to_string(), "state": "existing" }));
            return Ok(Some(id));
        }
        let Some(home) = lead.filter(|_| forum_beside_home) else {
            return self.category_of(all, text_missing);
        };
        let category = parent_of(all, home);
        if let Some(category) = category {
            self.found.category = Some(json!({
                "name": channel_name(all, category).unwrap_or(CATEGORY),
                "id": category.to_string(),
                "state": "existing",
            }));
        }
        Ok(category)
    }

    /// The `Cataly` category among `all`: a type 4 channel of that name in any letter case (Discord
    /// keeps a category's case but shows it in capitals, so an owner may have typed `CATALY`). It is
    /// reported when it exists or when `to_make` says a channel needs it; two of that name stop the
    /// run only then.
    fn category_of(&mut self, all: &[Value], to_make: bool) -> Result<Option<Snowflake>, String> {
        let same: Vec<Snowflake> = all
            .iter()
            .filter(|c| {
                c.get("type").and_then(Value::as_u64) == Some(4)
                    && c.get("name")
                        .and_then(Value::as_str)
                        .is_some_and(|n| n.eq_ignore_ascii_case(CATEGORY))
            })
            .filter_map(|c| {
                c.get("id")
                    .and_then(Value::as_str)
                    .and_then(Snowflake::parse)
            })
            .collect();
        let category = match same.as_slice() {
            [one] => Some(*one),
            more if to_make && more.len() > 1 => {
                return Err(self.stop(
                    "channels",
                    format!(
                        "{} categories are named {CATEGORY}; rename all but one, then run setup again",
                        more.len()
                    ),
                ));
            }
            _ => None,
        };
        if category.is_some() || to_make {
            self.found.category = Some(json!({
                "name": CATEGORY,
                "id": category.map(|id| id.to_string()),
                "state": if category.is_some() { "existing" } else { "missing" },
            }));
        }
        Ok(category)
    }

    /// Whether the configured channel `id` still exists: in the server's channel list, else as
    /// Discord answers for it (a thread, a DM or another server's channel; a refusal means it
    /// exists). Only Discord's unknown channel says it is gone.
    async fn exists(
        &mut self,
        rest: &Rest,
        all: &[Value],
        name: &str,
        id: Snowflake,
    ) -> Result<bool, String> {
        let shown = id.to_string();
        if all
            .iter()
            .any(|c| c.get("id").and_then(Value::as_str) == Some(shown.as_str()))
        {
            return Ok(true);
        }
        match rest.channel(id).await {
            Ok(_) => Ok(true),
            Err(e) if e.unknown_channel() => Ok(false),
            Err(e) if e.status == Some(403) => Ok(true),
            Err(e) => Err(self.stop(
                "channels",
                format!("reading #{name} ({id}) from the config: {e}; run setup again"),
            )),
        }
    }

    /// The owner's user ID: `--owner`, else the config's, else the application's owner, else
    /// typed in at the terminal.
    fn owner_id(&mut self, app: &Value) -> Result<(Snowflake, &'static str), String> {
        let candidate = app_owner(app);
        let (id, source) = match (self.flags.owner, self.config.discord.owner, &candidate) {
            (Some(OwnerFlag::Id(id)), _, _) => (id, "--owner"),
            (None, Some(id), _) => (id, "config"),
            (_, _, Some((id, _))) => (*id, "application owner"),
            (Some(OwnerFlag::Application), _, None) => {
                return Err(self.stop(
                    "owner",
                    "the application names no owner; pass --owner <your Discord user ID>".into(),
                ));
            }
            (None, None, None) => self.ask_owner()?,
        };
        let bot = self
            .found
            .bot
            .as_ref()
            .and_then(|b| b.get("id"))
            .and_then(Value::as_str)
            .and_then(Snowflake::parse);
        if bot == Some(id) {
            return Err(self.stop("owner", "the owner cannot be the bot itself".into()));
        }
        self.found.owner = Some(json!({ "id": id.to_string(), "source": source }));
        Ok((id, source))
    }

    fn ask_owner(&mut self) -> Result<(Snowflake, &'static str), String> {
        if let Some(term) = self.term {
            for _ in 0..TRIES {
                let Some(answer) = term.ask(
                    "Your Discord user ID (Discord settings, Advanced, Developer Mode on; then right-click your name, Copy User ID):",
                ) else {
                    break;
                };
                if let Some(id) = Snowflake::parse(&answer) {
                    return Ok((id, "entered"));
                }
            }
        }
        Err(self.stop(
            "owner",
            "the application names no owner; pass --owner <your Discord user ID>".into(),
        ))
    }
}

/// The category one of the `kept` channels sits in, with its name now: a channel made again goes
/// beside the Cataly channel still there, so a category the owner renamed is not doubled by a
/// new `Cataly` one. `None` when every kept channel is outside a category or in no server list.
fn beside(all: &[Value], kept: &[Snowflake]) -> Option<(Snowflake, String)> {
    let by_id = |id: &str| {
        all.iter()
            .find(|c| c.get("id").and_then(Value::as_str) == Some(id))
    };
    kept.iter().find_map(|k| {
        let parent = by_id(&k.to_string())?.get("parent_id")?.as_str()?;
        let category = by_id(parent)?;
        Some((
            Snowflake::parse(parent)?,
            category.get("name")?.as_str()?.to_string(),
        ))
    })
}

impl Discord {
    pub(super) fn needs_intent(&self) -> bool {
        !intent_on(&self.app)
    }

    /// Only after approval. The token file is settled first (published under its snapshot, or
    /// rechecked), so a concurrent edit stops the run before Discord is changed. An approved
    /// token stays saved when Discord then refuses the intent, ready for the owner's retry.
    pub(super) async fn apply_access(
        &mut self,
        term: Option<&Terminal>,
        notes: &mut Vec<String>,
    ) -> Result<(), Stop> {
        self.found.stage = "token";
        let path = &self.found.token_file;
        let saved = if self.save_token {
            let bytes = format!("{}\n", self.rest.token());
            file::publish(path, &self.token_before, bytes.as_bytes())
                .map_err(|e| self.found.failure(e))?;
            let line = format!("token saved in {}", path.display());
            notes.push(line.clone());
            Some(line)
        } else {
            file::check_unchanged(path, &self.token_before).map_err(|e| self.found.failure(e))?;
            None
        };
        if self.needs_intent() {
            self.found.stage = "intent";
            self.enable_intent(term, notes).await.map_err(|e| {
                self.found.failure(match saved {
                    Some(line) => format!("{line}; {e}"),
                    None => e,
                })
            })?;
        }
        self.found.stage = "ready";
        Ok(())
    }

    async fn enable_intent(
        &mut self,
        term: Option<&Terminal>,
        notes: &mut Vec<String>,
    ) -> Result<(), String> {
        // The invite and approval can take minutes. Preserve intents enabled in the meantime.
        let app = application(&self.rest).await?;
        if intent_on(&app) {
            self.found.message_content = Some("on");
            return Ok(());
        }
        let flags = app.get("flags").and_then(Value::as_u64).unwrap_or(0);
        let result = self
            .rest
            .set_application_flags((flags & LIMITED_INTENTS) | MESSAGE_CONTENT_LIMITED)
            .await;
        if let Err(e) = result
            && term.is_some()
        {
            out::line(&format!(
                "Discord did not take the Message Content intent ({e})"
            ));
        }
        if intent_on(&application(&self.rest).await?) {
            self.found.message_content = Some("switched on");
            notes.push("Message Content intent: switched on".into());
            return Ok(());
        }
        let place = format!(
            "turn on the Message Content intent: Developer Portal ({PORTAL}), your application, Bot, \
             Privileged Gateway Intents, Message Content Intent, Save Changes"
        );
        #[cfg(windows)]
        if term.is_some() {
            out::wizard_link(PORTAL);
        }
        let wizard = out::wizard_active();
        let prompt = if wizard {
            "Select Continue after saving the change in Discord."
        } else {
            "Press Enter once it is on:"
        };
        if let Some(term) = term {
            for _ in 0..TRIES {
                out::line(&format!("Please {place}."));
                if term.ask(prompt).is_none() {
                    break;
                }
                if intent_on(&application(&self.rest).await?) {
                    self.found.message_content = Some("on");
                    return Ok(());
                }
            }
        }
        let retry = if wizard {
            "then select Retry"
        } else {
            "then run cataly setup again"
        };
        Err(format!("{place}; {retry}"))
    }

    /// Creates the channels that are missing, inside the category found for them (the `Cataly`
    /// one, made first when it is missing), after the owner's yes; `#cataly-ops` only when setup
    /// sets the `cataly-ops` destination. An existing channel is never moved, and no other channel
    /// is changed.
    pub(super) async fn create_missing(
        &mut self,
    ) -> Result<(Snowflake, Option<Snowflake>), String> {
        if self.lead.is_none() || (self.ops.is_none() && self.ops_set) {
            let parent = self.settle_category().await?;
            if self.lead.is_none() {
                self.lead = Some(self.create_one(LEAD, parent).await?);
            }
            if self.ops.is_none() && self.ops_set {
                self.ops = Some(self.create_one(OPS, parent).await?);
            }
        }
        self.lead
            .map(|lead| (lead, self.ops))
            .ok_or_else(|| "the channels could not be settled".into())
    }

    /// The name of the category new channels go in: the one a kept channel sits in, as the owner
    /// named it, else `Cataly`.
    pub(super) fn category_name(&self) -> &str {
        self.found
            .category
            .as_ref()
            .and_then(|c| c["name"].as_str())
            .unwrap_or(CATEGORY)
    }

    /// Creates the forum `#cataly-work` when it is missing, after the owner's yes, inside the
    /// category found for new channels (the `Cataly` one, made first when it is missing), with a
    /// tag for each status a work session shows, named in the owner's language. `Err` says why it
    /// was not made; the caller notes it and setup goes on, work sessions then opening their
    /// threads on the owner's messages.
    pub(super) async fn create_work(&mut self, lang: Language) -> Result<(), String> {
        if self.work.is_some() {
            return Ok(());
        }
        let parent = if self.forum_beside_home {
            self.category
        } else {
            Some(self.settle_category().await?)
        };
        let tags = ThreadStatus::ALL.map(|s| s.word(lang));
        let topic = "Cataly's work sessions: one post each, tagged with where it stands.";
        match self
            .rest
            .create_forum(self.guild, WORK, topic, parent, &tags)
            .await
        {
            Ok(v) => {
                let id = v
                    .get("id")
                    .and_then(Value::as_str)
                    .and_then(Snowflake::parse)
                    .filter(|_| v.get("name").and_then(Value::as_str) == Some(WORK))
                    .ok_or_else(|| {
                        format!("Discord's answer named no #{WORK}; run setup again, it finds the forum if it was made")
                    })?;
                for c in &mut self.found.channels {
                    if c.get("name").and_then(Value::as_str) == Some(WORK) {
                        c["id"] = json!(id.to_string());
                        c["state"] = json!("created");
                    }
                }
                self.work = Some(id);
                Ok(())
            }
            Err(e) if e.uncertain => Err(format!(
                "Discord did not confirm #{WORK} ({e}); run setup again, it finds the forum if it was made"
            )),
            Err(e) => Err(format!("creating #{WORK}: {e}")),
        }
    }

    /// The category new channels go in: the one found, else the `Cataly` category made now. Never
    /// made twice: after an uncertain answer the next run finds it by name.
    async fn settle_category(&mut self) -> Result<Snowflake, String> {
        if let Some(id) = self.category {
            return Ok(id);
        }
        match self.rest.create_category(self.guild, CATEGORY).await {
            Ok(v) => {
                let id = v
                    .get("id")
                    .and_then(Value::as_str)
                    .and_then(Snowflake::parse)
                    .filter(|_| v.get("name").and_then(Value::as_str) == Some(CATEGORY))
                    .ok_or_else(|| {
                        format!("Discord's answer named no category {CATEGORY}; run setup again, it finds the category if it was made")
                    })?;
                self.found.category =
                    Some(json!({ "name": CATEGORY, "id": id.to_string(), "state": "created" }));
                self.category = Some(id);
                Ok(id)
            }
            Err(e) if e.status == Some(403) => {
                let missing: Vec<String> = [
                    (LEAD, self.lead.is_none()),
                    (OPS, self.ops.is_none() && self.ops_set),
                    (WORK, self.work.is_none()),
                ]
                .into_iter()
                .filter(|(_, missing)| *missing)
                .map(|(name, _)| format!("#{name}"))
                .collect();
                Err(format!(
                    "the bot may not create channels ({e}): give it Manage Channels by opening {}, \
                     or create {} yourself (setup then needs no category), then run setup again",
                    self.found.invite.as_deref().unwrap_or(INVITE),
                    missing.join(" and ")
                ))
            }
            Err(e) if e.uncertain => Err(format!(
                "Discord did not confirm the category {CATEGORY} ({e}); run setup again, it finds the category if it was made"
            )),
            Err(e) => Err(format!("creating the category {CATEGORY}: {e}")),
        }
    }

    async fn create_one(
        &mut self,
        name: &'static str,
        parent: Snowflake,
    ) -> Result<Snowflake, String> {
        let topic = if name == LEAD {
            "Talk with Cataly here."
        } else {
            "Cataly's status panel and alerts."
        };
        match self
            .rest
            .create_text_channel(self.guild, name, topic, parent)
            .await
        {
            Ok(v) => {
                let id = v
                    .get("id")
                    .and_then(Value::as_str)
                    .and_then(Snowflake::parse)
                    .filter(|_| v.get("name").and_then(Value::as_str) == Some(name))
                    .ok_or_else(|| {
                        format!("Discord's answer named no #{name}; run setup again, it finds the channel if it was made")
                    })?;
                for c in &mut self.found.channels {
                    if c.get("name").and_then(Value::as_str) == Some(name) {
                        c["id"] = json!(id.to_string());
                        c["state"] = json!("created");
                    }
                }
                Ok(id)
            }
            Err(e) if e.status == Some(403) => Err(format!(
                "the bot may not create channels in the category {} ({e}): give it Manage Channels \
                 in that category's permissions, or in the server's by opening {}, or create \
                 #{name} yourself, then run setup again",
                self.category_name(),
                self.found.invite.as_deref().unwrap_or(INVITE)
            )),
            Err(e) if e.uncertain => Err(format!(
                "Discord did not confirm #{name} ({e}); run setup again, it finds the channel if it was made"
            )),
            Err(e) => Err(format!("creating #{name}: {e}")),
        }
    }

    /// The server's voice channels, as (ID, name), read now.
    pub(super) async fn voice_channels(&self) -> Result<Vec<(Snowflake, String)>, String> {
        let all = self
            .rest
            .guild_channels(self.guild)
            .await
            .map_err(|e| format!("reading the server's channels: {e}"))?;
        Ok(all
            .iter()
            .filter(|c| c.get("type").and_then(Value::as_u64) == Some(2))
            .filter_map(|c| {
                let id = c
                    .get("id")
                    .and_then(Value::as_str)
                    .and_then(Snowflake::parse)?;
                let name = c.get("name").and_then(Value::as_str).unwrap_or_default();
                Some((id, name.to_string()))
            })
            .collect())
    }

    /// Creates the voice channel `name` (after the owner's yes). Never repeated after an uncertain
    /// outcome: the next run finds it by name.
    pub(super) async fn create_voice(&self, name: &str) -> Result<Snowflake, String> {
        match self.rest.create_voice_channel(self.guild, name).await {
            Ok(v) => v
                .get("id")
                .and_then(Value::as_str)
                .and_then(Snowflake::parse)
                .filter(|_| v.get("name").and_then(Value::as_str) == Some(name))
                .ok_or_else(|| {
                    format!("Discord's answer named no voice channel {name}; run setup again, it finds the channel if it was made")
                }),
            Err(e) if e.status == Some(403) => Err(format!(
                "the bot may not create channels ({e}): give it Manage Channels by opening {}, \
                 or create the voice channel {name} yourself, then run setup again",
                self.found.invite.as_deref().unwrap_or(INVITE)
            )),
            Err(e) if e.uncertain => Err(format!(
                "Discord did not confirm the voice channel {name} ({e}); run setup again, it finds the channel if it was made"
            )),
            Err(e) => Err(format!("creating the voice channel {name}: {e}")),
        }
    }

    /// Whether the bot may join and speak in the voice channel `channel` (a channel still to be
    /// created gets the server-wide permissions). `Err` says what is missing and how to fix it.
    pub(super) async fn voice_access(
        &self,
        channel: Option<Snowflake>,
        shown: &str,
    ) -> Result<(), String> {
        let bot = self
            .me
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let read = |e: crate::relay::discord::RestError| {
            format!("reading the bot's permissions in {}: {e}", self.server)
        };
        let guild = self.rest.guild(self.guild).await.map_err(read)?;
        let member = self.rest.member(self.guild, bot).await.map_err(read)?;
        let overwrites = match channel {
            Some(id) => self
                .rest
                .guild_channels(self.guild)
                .await
                .map_err(read)?
                .into_iter()
                .find(|c| c.get("id").and_then(Value::as_str) == Some(id.to_string().as_str()))
                .and_then(|c| c.get("permission_overwrites").cloned())
                .unwrap_or(Value::Null),
            None => Value::Null,
        };
        let app = self
            .app
            .get("id")
            .and_then(Value::as_str)
            .and_then(Snowflake::parse);
        match voice_blocked(&guild, &member, bot, &overwrites) {
            None => Ok(()),
            Some(Blocked::Server(missing)) => Err(format!(
                "the bot lacks {missing} in {}; open {} to invite it again with the permissions \
                 voice needs (inviting again updates its role), or give its role {missing}; then run \
                 `cataly setup --voice on` again. Voice was not enabled",
                self.server,
                invite_link(app)
            )),
            Some(Blocked::Overwrite(missing, by)) => Err(format!(
                "the voice channel {shown} denies the bot {missing} through its permission \
                 overwrite for {by}; allow it there (Edit Channel, Permissions), then run \
                 `cataly setup --voice on` again. Voice was not enabled"
            )),
        }
    }

    /// What the profile step does with the bot's avatar and banner and the application's icon. An
    /// image is set when there is none, when it is the one Cataly set earlier but Cataly's default
    /// changed since, or always with `force` (`--profile`); one the owner set by hand is kept.
    pub(super) fn profile_plan(&self, state_dir: &Path, force: bool) -> ProfilePlan {
        let record = read_record(state_dir, &self.me);
        let mut plan = ProfilePlan::default();
        for (field, bytes) in IMAGES {
            let holder = if field == APP_ICON {
                &self.app
            } else {
                &self.me
            };
            let current = holder.get(field).and_then(Value::as_str);
            let mine = record.get(field);
            let ours = current.is_some()
                && mine.and_then(|m| m.get("hash")).and_then(Value::as_str) == current;
            let fresh = mine.and_then(|m| m.get("image")).and_then(Value::as_str)
                == Some(sha256_hex(bytes).as_str());
            // An image the owner chose in chat (`avatar.set`) is recorded like Cataly's own but
            // stays his: a changed default never replaces it.
            let chosen = ours && mine.and_then(|m| m.get("chosen")) == Some(&Value::Bool(true));
            if force || current.is_none() || (ours && !fresh && !chosen) {
                plan.set.push(field);
            } else if ours && !chosen {
                plan.cataly.push(field);
            } else {
                plan.kept.push(field);
            }
        }
        plan
    }

    /// Sets Cataly's images for `fields` (the bot's through its account, the icon through the
    /// application) and records the hashes Discord gave them, so a later run can tell them from
    /// images the owner set himself.
    pub(super) async fn set_profile(
        &self,
        state_dir: &Path,
        fields: &[&'static str],
    ) -> Result<(), String> {
        let images: Vec<Image<'_>> = IMAGES
            .iter()
            .filter(|(f, _)| fields.contains(f))
            .map(|(field, bytes)| Image {
                field,
                bytes,
                mime: "image/jpeg",
            })
            .collect();
        set_images(&self.rest, &self.me, state_dir, &images, false)
            .await
            .map_err(|stopped| stopped.to_string())
    }
}

/// One image for the bot account (`avatar`, `banner`) or the application (`icon`).
pub(crate) struct Image<'a> {
    pub(crate) field: &'static str,
    pub(crate) bytes: &'a [u8],
    /// The image's type, `image/jpeg`, `image/png` or `image/gif`.
    pub(crate) mime: &'static str,
}

/// How [`set_images`] ended short of setting every image.
pub(crate) enum Stopped {
    /// Discord's answer for the image of `field` was an error; the images of `done` were set before
    /// it and are recorded, unless `unrecorded` says why not.
    Discord {
        field: &'static str,
        done: Vec<&'static str>,
        error: RestError,
        unrecorded: Option<String>,
    },
    /// Every image is set but the record of them could not be written.
    Record(String),
}

impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Discord { error, .. } => write!(f, "{error}"),
            Self::Record(why) => f.write_str(why),
        }
    }
}

/// Sets `images` on the bot `me` (the bot account's through `/users/@me`, the icon through the
/// application) and records them in `discord-profile.json` with the hashes Discord answered, so a
/// later setup run tells them from images the owner set himself. `chosen` marks images the owner
/// picked in chat: setup keeps those even when its own default changes. The hash of an image whose
/// request ended uncertain is unknown, so it is not recorded.
pub(crate) async fn set_images(
    rest: &Rest,
    me: &Value,
    state_dir: &Path,
    images: &[Image<'_>],
    chosen: bool,
) -> Result<(), Stopped> {
    let mut set = serde_json::Map::new();
    let mut done = Vec::new();
    for is_app in [false, true] {
        let group: Vec<&Image<'_>> = images
            .iter()
            .filter(|i| (i.field == APP_ICON) == is_app)
            .collect();
        let Some(first) = group.first() else {
            continue;
        };
        let body: serde_json::Map<String, Value> = group
            .iter()
            .map(|i| {
                let data = format!(
                    "data:{};base64,{}",
                    i.mime,
                    crate::sys::base64::encode(i.bytes)
                );
                (i.field.to_string(), Value::String(data))
            })
            .collect();
        let answer = if is_app {
            rest.set_application(Value::Object(body)).await
        } else {
            rest.set_profile(Value::Object(body)).await
        };
        match answer {
            Ok(Value::Object(v)) => set.extend(v),
            Ok(_) => {}
            Err(error) => {
                let unrecorded = record_images(state_dir, me, images, &set, &done, chosen).err();
                return Err(Stopped::Discord {
                    field: first.field,
                    done,
                    error,
                    unrecorded,
                });
            }
        }
        done.extend(group.iter().map(|i| i.field));
    }
    record_images(state_dir, me, images, &set, &done, chosen).map_err(Stopped::Record)
}

/// Writes the record of the `done` fields among `images`.
fn record_images(
    state_dir: &Path,
    me: &Value,
    images: &[Image<'_>],
    set: &serde_json::Map<String, Value>,
    done: &[&'static str],
    chosen: bool,
) -> Result<(), String> {
    if done.is_empty() {
        return Ok(());
    }
    let mut record = read_record(state_dir, me);
    record.insert("bot".into(), me.get("id").cloned().unwrap_or(Value::Null));
    for image in images.iter().filter(|i| done.contains(&i.field)) {
        let hash = set.get(image.field);
        let entry = if chosen {
            json!({ "hash": hash, "image": sha256_hex(image.bytes), "chosen": true })
        } else {
            json!({ "hash": hash, "image": sha256_hex(image.bytes) })
        };
        record.insert(image.field.to_string(), entry);
    }
    let text = serde_json::to_string(&record).map_err(|e| e.to_string())?;
    crate::sys::fs::write_atomic(&state_dir.join(PROFILE_RECORD), text.as_bytes())
        .map_err(|e| e.to_string())
}

/// Cataly's default profile images: Discord's field and the bundled JPEG. The application's icon
/// is the avatar image.
const IMAGES: [(&str, &[u8]); 3] = [
    ("avatar", include_bytes!("../../assets/avatar.jpg")),
    ("banner", include_bytes!("../../assets/banner.jpg")),
    (APP_ICON, include_bytes!("../../assets/avatar.jpg")),
];
/// The image set on the application rather than the bot account.
const APP_ICON: &str = "icon";
/// The file in the state folder that records which images Cataly set on which bot.
const PROFILE_RECORD: &str = "discord-profile.json";

/// The profile step for the avatar and the banner (Discord's field names).
#[derive(Default)]
pub(super) struct ProfilePlan {
    /// Cataly sets its image.
    pub(super) set: Vec<&'static str>,
    /// Cataly's image is there already.
    pub(super) cataly: Vec<&'static str>,
    /// The owner's own image stays.
    pub(super) kept: Vec<&'static str>,
}

impl ProfilePlan {
    /// One line for the setup summary.
    pub(super) fn summary(&self) -> String {
        let mut parts = Vec::new();
        for (fields, what) in [
            (&self.set, "Cataly's (to set)"),
            (&self.cataly, "Cataly's"),
            (&self.kept, "yours, kept (--profile sets Cataly's)"),
        ] {
            if !fields.is_empty() {
                parts.push(format!("{}: {what}", fields.join(" and ")));
            }
        }
        parts.join("; ")
    }
}

/// What Cataly recorded setting on this bot; empty for another bot or no record.
fn read_record(state_dir: &Path, me: &Value) -> serde_json::Map<String, Value> {
    crate::sys::fs::read_private(&state_dir.join(PROFILE_RECORD), 64 * 1024)
        .ok()
        .flatten()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Map<String, Value>>(&bytes).ok())
        .filter(|r| r.get("bot").is_some() && r.get("bot") == me.get("id"))
        .unwrap_or_default()
}

/// What the config says about one of setup's channels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Configured {
    /// Nothing: setup finds the channel by name or creates it, and writes it.
    Nothing,
    /// This channel, kept while it exists.
    Id(Snowflake),
    /// A `cataly-ops` destination setup leaves as it is: a channel name, or not Discord.
    Kept,
}

/// The lead's channel (`[discord] home`, or the one watched channel), the `cataly-ops`
/// destination, as `config` names it, or the work-session forum: a watched forum with a tag for
/// every status among the server's channels `all`, whatever its name.
fn configured(config: &Config, all: &[Value], name: &str) -> Configured {
    if name == LEAD {
        return config
            .discord
            .home()
            .map_or(Configured::Nothing, Configured::Id);
    }
    if name == WORK {
        return work_forum(&config.discord.channels, all)
            .map_or(Configured::Nothing, Configured::Id);
    }
    match config.destinations.get(OPS) {
        None => Configured::Nothing,
        Some(Destination::Discord {
            channel: ChannelRef::Id(id),
        }) => Configured::Id(*id),
        Some(_) => Configured::Kept,
    }
}

/// What setup says about a `#cataly-work` without a tag for every status.
fn untagged() -> String {
    let words = |lang| ThreadStatus::ALL.map(|s| s.word(lang)).join(", ");
    format!(
        "#{WORK} lacks a status tag, so work sessions open their threads on the owner's messages \
         until it has the tags {} (or {})",
        words(Language::English),
        words(Language::Korean)
    )
}

/// The server channel `id` among `all`.
fn listed_channel(all: &[Value], id: Snowflake) -> Option<&Value> {
    let id = id.to_string();
    all.iter()
        .find(|c| c.get("id").and_then(Value::as_str) == Some(id.as_str()))
}

/// The category the channel `id` sits in, among the server's channels `all`.
fn parent_of(all: &[Value], id: Snowflake) -> Option<Snowflake> {
    listed_channel(all, id)?
        .get("parent_id")
        .and_then(Value::as_str)
        .and_then(Snowflake::parse)
}

/// The name of the channel `id` among the server's channels `all`.
fn channel_name(all: &[Value], id: Snowflake) -> Option<&str> {
    listed_channel(all, id)?.get("name").and_then(Value::as_str)
}

/// The config with the guild, owner, the lead's channel, the work-session forum and the
/// `cataly-ops` destination; a setting is written only when the file says something else, the
/// destination only when setup sets it. The lead's channel and the forum are watched. A new
/// channel to watch can make the lead's channel the home once there are several (the old home
/// may be gone). If several already exist without a home, use setup's resolved lead channel.
pub(super) fn config_text(
    config: &Config,
    mut text: String,
    d: &Discord,
    lead: Snowflake,
    ops: Option<Snowflake>,
) -> String {
    let c = &config.discord;
    if c.guild != Some(d.guild) {
        text = file::set_key(&text, "discord", "guild", &d.guild.to_string());
    }
    if c.owner != Some(d.owner) {
        text = file::set_key(&text, "discord", "owner", &d.owner.to_string());
    }
    let mut channels = c.channels.clone();
    if !channels.contains(&lead) {
        channels.push(lead);
    }
    if let Some(work) = d.work.filter(|w| !channels.contains(w)) {
        channels.push(work);
    }
    if channels != c.channels {
        text = file::set_rendered(&text, "discord", "channels", &file::string_list(&channels));
    }
    if channels.len() > 1 && c.home != Some(lead) {
        text = file::set_key(&text, "discord", "home", &lead.to_string());
    }
    ops_text(text, ops.filter(|_| d.ops_set))
}

/// The `cataly-ops` destination set to the channel `ops`.
fn ops_text(mut text: String, ops: Option<Snowflake>) -> String {
    if let Some(ops) = ops {
        let section = format!("destinations.{OPS}");
        text = file::set_key(&text, &section, "kind", "discord");
        text = file::set_key(&text, &section, "channel", &ops.to_string());
    }
    text
}

/// The invite link for the application `app`: the bot scope with Cataly's permissions.
fn invite_link(app: Option<Snowflake>) -> String {
    let id = app.map_or_else(String::new, |a| a.to_string());
    format!("{INVITE}?client_id={id}&scope=bot&permissions={PERMISSIONS}")
}

/// Why the bot cannot join a voice channel.
#[derive(Debug, PartialEq, Eq)]
enum Blocked {
    /// Its roles lack these permissions and no channel overwrite supplies them.
    Server(String),
    /// The channel's overwrites for these holders take these permissions away.
    Overwrite(String, String),
}

/// Discord's permission computation for the bot in one channel (server roles, then the channel's
/// overwrites for `@everyone`, the bot's roles and the bot), reporting what voice lacks.
fn voice_blocked(guild: &Value, member: &Value, bot: &str, overwrites: &Value) -> Option<Blocked> {
    let bits = |v: Option<&Value>| {
        v.and_then(Value::as_str)
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0)
    };
    let everyone = guild.get("id").and_then(Value::as_str).unwrap_or_default();
    let mine: Vec<&str> = member
        .get("roles")
        .and_then(Value::as_array)
        .map_or_default(|r| r.iter().filter_map(Value::as_str).collect());
    let roles = guild.get("roles").and_then(Value::as_array);
    let role = |id: &str| roles.and_then(|r| r.iter().find(|x| x["id"] == id));
    let mut base = bits(role(everyone).and_then(|r| r.get("permissions")));
    for id in &mine {
        base |= bits(role(id).and_then(|r| r.get("permissions")));
    }
    if base & ADMINISTRATOR != 0 || guild.get("owner_id").and_then(Value::as_str) == Some(bot) {
        return None;
    }
    let lacking = |have: u64| -> u64 {
        VOICE_NEEDS
            .iter()
            .filter(|(b, _)| have & b == 0)
            .map(|(b, _)| *b)
            .sum()
    };
    let names = |bits: u64| {
        let list: Vec<&str> = VOICE_NEEDS
            .iter()
            .filter(|(b, _)| bits & b != 0)
            .map(|(_, n)| *n)
            .collect();
        list.join(" and ")
    };
    let list = overwrites.as_array().map_or_default(Vec::as_slice);
    let of = |id: &str| list.iter().find(|o| o["id"] == id);
    // Each step: who it is, its deny, its allow.
    let mut steps = Vec::new();
    if let Some(o) = of(everyone) {
        steps.push((
            "@everyone".to_string(),
            bits(o.get("deny")),
            bits(o.get("allow")),
        ));
    }
    let (mut deny, mut allow, mut holders) = (0, 0, Vec::new());
    for id in mine.iter().filter(|id| **id != everyone) {
        if let Some(o) = of(id) {
            deny |= bits(o.get("deny"));
            allow |= bits(o.get("allow"));
            let name = role(id).and_then(|r| r["name"].as_str()).unwrap_or(id);
            holders.push(format!("role {name}"));
        }
    }
    if !holders.is_empty() {
        steps.push((holders.join(", "), deny, allow));
    }
    if let Some(o) = of(bot) {
        steps.push((
            "the bot".to_string(),
            bits(o.get("deny")),
            bits(o.get("allow")),
        ));
    }
    let mut have = base;
    for (_, deny, allow) in &steps {
        have = (have & !deny) | allow;
    }
    let missing = lacking(have);
    if missing == 0 {
        return None;
    }
    let by: Vec<&str> = steps
        .iter()
        .filter(|(_, deny, _)| deny & missing != 0)
        .map(|(who, _, _)| who.as_str())
        .collect();
    if by.is_empty() {
        Some(Blocked::Server(names(missing)))
    } else {
        Some(Blocked::Overwrite(names(missing), by.join(", ")))
    }
}

/// Whether the application has either Message Content flag.
fn intent_on(app: &Value) -> bool {
    app.get("flags")
        .and_then(Value::as_u64)
        .is_some_and(|f| f & (MESSAGE_CONTENT | MESSAGE_CONTENT_LIMITED) != 0)
}

/// The application's owner: the team's owner for a team application, else its owning user.
fn app_owner(app: &Value) -> Option<(Snowflake, String)> {
    if let Some(team) = app.get("team").filter(|t| !t.is_null()) {
        let id = team
            .get("owner_user_id")
            .and_then(Value::as_str)
            .and_then(Snowflake::parse)?;
        let name = team
            .get("members")
            .and_then(Value::as_array)
            .and_then(|m| {
                m.iter().find_map(|member| {
                    let user = member.get("user")?;
                    (user.get("id").and_then(Value::as_str) == Some(id.to_string().as_str()))
                        .then(|| user.get("username").and_then(Value::as_str))
                        .flatten()
                })
            })
            .unwrap_or("the team owner");
        return Some((id, name.to_string()));
    }
    let owner = app.get("owner")?;
    let id = owner
        .get("id")
        .and_then(Value::as_str)
        .and_then(Snowflake::parse)?;
    let name = owner.get("username").and_then(Value::as_str).unwrap_or("?");
    Some((id, name.to_string()))
}

/// A client for `token` once Discord accepted it as a bot's. The error says whether Discord
/// refused the token (`true`) or could not be asked.
async fn bot(base: &Base, token: &str) -> Result<(Rest, Value), (bool, String)> {
    let rest = Rest::new(base.clone(), token, None).map_err(|e| (true, e))?;
    match rest.me().await {
        Ok(me) if me.get("bot").and_then(Value::as_bool) == Some(true) => Ok((rest, me)),
        Ok(_) => Err((true, "it is not a bot's token".into())),
        Err(e) if e.status == Some(401) => Err((true, e.why)),
        Err(e) => Err((false, e.why)),
    }
}

async fn application(rest: &Rest) -> Result<Value, String> {
    rest.application()
        .await
        .map_err(|e| format!("reading the application: {e}"))
}

/// The Developer Portal steps only the owner can take.
fn portal_steps(path: &Path, at_terminal: bool) -> Vec<String> {
    let last = if at_terminal {
        "Paste it below; setup checks it now and saves it only on approval in".to_string()
    } else {
        "Save it, alone, in".to_string()
    };
    vec![
        format!("Make Cataly's bot in the Discord Developer Portal, {PORTAL}:"),
        "  1. New Application, give it a name, Create.".to_string(),
        "  2. Bot, Reset Token, copy the token.".to_string(),
        format!("  3. {last} {} (only you may read it).", path.display()),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_configured_channels_are_named_by_id() {
        let ops = Snowflake::parse("111").unwrap();
        let text = "[discord]\nowner = \"100000000000000001\"\nchannels = [\"333\", \"444\"]\nhome = \"333\"\n\n[destinations.cataly-ops]\nkind = \"discord\"\nchannel = \"111\"\n";
        let config = config::parse(text).unwrap();
        let lead = Snowflake::parse("333").unwrap();
        assert_eq!(configured(&config, &[], LEAD), Configured::Id(lead));
        assert_eq!(configured(&config, &[], OPS), Configured::Id(ops));
        // The work-session forum is a watched forum with a tag for every status, whatever its name.
        let forum = |name: &str, tags: &[&str]| {
            let tags: Vec<Value> = tags
                .iter()
                .enumerate()
                .map(|(i, t)| json!({ "id": i.to_string(), "name": t }))
                .collect();
            json!({ "id": "444", "type": 15, "name": name, "available_tags": tags })
        };
        let all = ["진행", "확인 필요", "Done"];
        let work = Snowflake::parse("444").unwrap();
        for it in [forum(WORK, &all), forum("sessions", &all)] {
            assert_eq!(configured(&config, &[it], WORK), Configured::Id(work));
        }
        assert_eq!(
            configured(&config, &[forum(WORK, &["진행", "Done"])], WORK),
            Configured::Nothing
        );
        let named = "[discord]\nguild = \"100000000000000002\"\n\n[destinations.cataly-ops]\nkind = \"discord\"\nchannel = \"alerts\"\n";
        let config = config::parse(named).unwrap();
        assert_eq!(configured(&config, &[], OPS), Configured::Kept);
        let fresh = Config::default();
        assert_eq!(configured(&fresh, &[], LEAD), Configured::Nothing);
        assert_eq!(configured(&fresh, &[], OPS), Configured::Nothing);
        assert_eq!(
            configured(&fresh, &[forum(WORK, &all)], WORK),
            Configured::Nothing
        );
        let written = ops_text(String::new(), Some(Snowflake::parse("222").unwrap()));
        assert!(written.contains("[destinations.cataly-ops]") && written.contains("222"));
    }

    #[test]
    fn invite_permissions_are_the_ones_cataly_uses() {
        assert_eq!(PERMISSIONS, 2_252_126_234_463_312);
        assert_eq!(PERMISSIONS & (CONNECT | SPEAK), CONNECT | SPEAK);
        assert_eq!(
            PERMISSIONS & (EMBED_LINKS | ATTACH_FILES),
            EMBED_LINKS | ATTACH_FILES
        );
    }

    #[test]
    fn voice_access_follows_roles_then_channel_overwrites() {
        let guild = |everyone: u64| {
            json!({ "id": "1", "owner_id": "9", "roles": [
                { "id": "1", "name": "@everyone", "permissions": everyone.to_string() },
                { "id": "2", "name": "Cataly", "permissions": SPEAK.to_string() },
            ]})
        };
        let member = json!({ "roles": ["2"] });
        let all = VIEW_CHANNEL | CONNECT | SPEAK;
        let none = Value::Null;
        assert_eq!(voice_blocked(&guild(all), &member, "5", &none), None);
        // Speak comes from the bot's role; Connect is missing server-wide.
        assert_eq!(
            voice_blocked(&guild(VIEW_CHANNEL), &member, "5", &none),
            Some(Blocked::Server("Connect".into()))
        );
        let admin = json!({ "id": "1", "roles": [
            { "id": "1", "permissions": ADMINISTRATOR.to_string() } ] });
        assert_eq!(voice_blocked(&admin, &member, "5", &none), None);
        // An @everyone deny is lifted by an allow for the bot's role, not by nothing.
        let deny = json!([{ "id": "1", "type": 0, "allow": "0", "deny": CONNECT.to_string() }]);
        assert_eq!(
            voice_blocked(&guild(all), &member, "5", &deny),
            Some(Blocked::Overwrite("Connect".into(), "@everyone".into()))
        );
        let lifted = json!([
            { "id": "1", "type": 0, "allow": "0", "deny": CONNECT.to_string() },
            { "id": "2", "type": 0, "allow": CONNECT.to_string(), "deny": "0" },
        ]);
        assert_eq!(voice_blocked(&guild(all), &member, "5", &lifted), None);
        let bot = json!([{ "id": "5", "type": 1, "allow": "0", "deny": SPEAK.to_string() }]);
        assert_eq!(
            voice_blocked(&guild(all), &member, "5", &bot),
            Some(Blocked::Overwrite("Speak".into(), "the bot".into()))
        );
    }

    #[test]
    fn voice_access_accepts_permissions_granted_only_by_channel_overwrites() {
        let guild = json!({ "id": "1", "owner_id": "9", "roles": [
            { "id": "1", "name": "@everyone", "permissions": VIEW_CHANNEL.to_string() },
            { "id": "2", "name": "Cataly", "permissions": "0" },
        ]});
        let member = json!({ "roles": ["2"] });
        // Each overwrite level can grant Connect and Speak absent from all server roles.
        for (id, kind) in [("1", 0), ("2", 0), ("5", 1)] {
            let overwrites = json!([
                { "id": id, "type": kind, "allow": (CONNECT | SPEAK).to_string(), "deny": "0" },
            ]);
            assert_eq!(
                voice_blocked(&guild, &member, "5", &overwrites),
                None,
                "overwrite for {id}"
            );
        }
        // A partial grant reports only what is still missing from the effective permissions.
        let partial = json!([
            { "id": "5", "type": 1, "allow": CONNECT.to_string(), "deny": "0" },
        ]);
        assert_eq!(
            voice_blocked(&guild, &member, "5", &partial),
            Some(Blocked::Server("Speak".into()))
        );
        // A later member deny still overrides an earlier channel grant.
        let denied = json!([
            { "id": "1", "type": 0, "allow": (CONNECT | SPEAK).to_string(), "deny": "0" },
            { "id": "5", "type": 1, "allow": "0", "deny": SPEAK.to_string() },
        ]);
        assert_eq!(
            voice_blocked(&guild, &member, "5", &denied),
            Some(Blocked::Overwrite("Speak".into(), "the bot".into()))
        );
    }

    #[test]
    fn the_images_are_jpegs() {
        for (field, bytes) in IMAGES {
            assert!(bytes.starts_with(&[0xFF, 0xD8, 0xFF]), "{field}");
            assert!(bytes.len() <= 512 * 1024, "{field}");
        }
    }

    #[test]
    fn the_owner_comes_from_the_team_or_the_user() {
        let user =
            json!({ "owner": { "id": "100000000000000001", "username": "me" }, "team": null });
        assert_eq!(
            app_owner(&user).map(|(id, n)| (id.to_string(), n)),
            Some(("100000000000000001".into(), "me".into()))
        );
        let team = json!({ "owner": { "id": "100000000000000009", "username": "team123" },
            "team": { "owner_user_id": "100000000000000002",
                "members": [{ "user": { "id": "100000000000000002", "username": "lead" } }] } });
        assert_eq!(
            app_owner(&team).map(|(id, n)| (id.to_string(), n)),
            Some(("100000000000000002".into(), "lead".into()))
        );
        assert!(intent_on(&json!({ "flags": MESSAGE_CONTENT_LIMITED })));
        assert!(!intent_on(&json!({ "flags": 1 << 23 })));
    }

    #[test]
    fn flags_parse_trims_wait_guild_and_owner_while_preserving_zero_wait() {
        let words: Vec<String> = [
            "setup",
            "--wait",
            " 5m ",
            "--guild",
            " 100000000000000001 ",
            "--owner",
            " APP ",
        ]
        .into_iter()
        .map(str::to_string)
        .collect();
        let crate::cli::args::Invocation::Run(parsed) =
            crate::cli::args::parse(&words).expect("args parse")
        else {
            panic!("expected Run");
        };
        let flags = Flags::parse(&parsed).expect("Flags::parse");
        assert_eq!(flags.wait, Some(std::time::Duration::from_secs(300)));
        assert_eq!(
            flags.guild,
            Some(crate::relay::discord::Snowflake::parse("100000000000000001").unwrap())
        );
        assert!(matches!(flags.owner, Some(OwnerFlag::Application)));

        let id_words: Vec<String> = ["setup", "--wait", "0s", "--owner", " 100000000000000002 "]
            .into_iter()
            .map(str::to_string)
            .collect();
        let crate::cli::args::Invocation::Run(id_parsed) =
            crate::cli::args::parse(&id_words).expect("id args parse")
        else {
            panic!("expected Run");
        };
        let id_flags = Flags::parse(&id_parsed).expect("id Flags::parse");
        assert_eq!(id_flags.wait, Some(std::time::Duration::ZERO));
        assert!(matches!(
            id_flags.owner,
            Some(OwnerFlag::Id(id))
                if id == crate::relay::discord::Snowflake::parse("100000000000000002").unwrap()
        ));
    }
}
