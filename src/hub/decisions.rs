//! The decisions board (`[decisions]`): one Discord room where Cataly keeps one message per
//! decision the owner still has to make. Cataly's tool opens a decision (`decision.open`: a key, a
//! title, a short summary, a verified linked message and a watched reply route); opening it again
//! under its key edits the same message. Closing it (`decision.close`) requires an original owner
//! message on that route after the latest ask and deletes the board post.
//!
//! Decisions are kept in the store as coordination documents of kind [`DECISION`], so they outlive
//! the hub. The store, not the room, is the record: a message deleted by hand is posted again at
//! the decision's next change, and closing a decision whose message is gone just forgets it. A
//! create is marked before it is sent; one whose outcome is unknown is looked for among the bot's
//! messages in the room (by the saved create attempt's marker), read back to when it was sent,
//! before another create, and a history that cannot be read, or not that far back, is never taken
//! for absence.
//!
//! A decision is never closed by the hub. When the owner writes on its reply route, the hub marks its
//! message and tells Cataly once with a quiet `decision.replied` event: whether his words settle it
//! is Cataly's call. With the board off, the kept decisions are left as they are: not watched,
//! changed or deleted.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::{Arc, Mutex as StdMutex, PoisonError};
use std::time::Duration;

use ring::rand::{SecureRandom as _, SystemRandom};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Mutex, OwnedMutexGuard, watch};

use crate::config::{Config, Destination, DiscordSettings, Language};
use crate::jobs::Jobs;
use crate::jobs::event::{Emit, EventKind, Severity, one_line};
use crate::lanes::docs;
use crate::log;
use crate::params as p;
use crate::relay::discord::{Rest, RestError, Snowflake, types};
use crate::store::Store;
use crate::store::coord::{CoordWrite, DECISION};
use crate::store::relay::{STOP_TARGET, SUPERKIT_TARGET};
use crate::sys::now_ms;

/// Open decisions kept at once.
const OPEN_MAX: usize = 50;
/// The longest title and summary, in characters.
const TITLE_MAX: usize = 100;
const SUMMARY_MAX: usize = 1000;
/// Discord's message limit, in UTF-16 units.
const MESSAGE_MAX: usize = 2000;
/// How often the hub looks for the owner's answers and posts what could not be posted.
const EVERY: Duration = Duration::from_secs(15);
/// A post that failed is not tried again by the hub before this.
const RETRY_MS: i64 = 60_000;
/// A history page, and the pages searched for a create in doubt before it stays in doubt.
const PAGE: u8 = 100;
const PAGES: usize = 20;
/// How far Discord's clock may be behind this machine's when the history is searched.
const SKEW_MS: i64 = 300_000;
/// A 96-bit attempt ID as hex, within Discord's 25-character nonce limit.
const ATTEMPT_BYTES: usize = 12;

/// One open decision as stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Decision {
    key: String,
    title: String,
    summary: String,
    /// The message it links, as `discord:<room>/<message>`.
    message: String,
    link: String,
    /// Rooms where an owner message written after `asked_ms` marks it answered.
    watch: Vec<String>,
    /// Pre-release rows did not verify the source, route or recovered post identity.
    #[serde(default)]
    verified_route: bool,
    /// When it was first opened: the board shows it waiting since then.
    opened_ms: i64,
    /// When it was last opened or changed: only owner messages written later answer it.
    asked_ms: i64,
    /// When the owner first wrote where it was asked, after `asked_ms`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replied_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reply_source: Option<String>,
    /// The room its message is in, and the message; `None` before the first post.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    channel: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    posted: Option<String>,
    /// A create was sent at `tried_ms` whose outcome is not known yet.
    #[serde(default)]
    doubt: bool,
    /// The bot account that sent the last create: a create in doubt is looked for only among its
    /// messages, so another account holds it rather than posting it again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bot: Option<String>,
    #[serde(default)]
    tried_ms: i64,
    /// The message does not show the decision as stored yet.
    #[serde(default)]
    stale: bool,
    /// The nonce and history marker of this exact create attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    attempt: Option<String>,
    /// Times it was opened: with `opened_ms`, which asking a `decision.replied` event is for.
    #[serde(default)]
    asks: u32,
}

impl Decision {
    /// Which asking of the decision this is, as its `decision.replied` event names it.
    fn ask(&self) -> String {
        format!("{}.{}", self.opened_ms, self.asks)
    }

    fn unverified_post(&self) -> bool {
        !self.verified_route && (self.posted.is_some() || self.doubt)
    }

    /// The visible decision key on the board.
    fn mark(&self) -> String {
        format!("-# {} · ", self.key)
    }

    /// A message of this create attempt, not just a message mentioning the public key.
    fn shown_by(&self, content: &str, attempt: &str) -> bool {
        content.rsplit('\n').next().is_some_and(|last| {
            last.starts_with(&self.mark())
                && last
                    .strip_suffix(attempt)
                    .is_some_and(|line| line.ends_with(" · ref:"))
        })
    }

    /// The message the board shows: title, summary, link, the owner's answer if any, and the key
    /// with the time it has waited, as Discord shows it in the reader's zone.
    fn body(&self, lang: Language) -> String {
        let secs = |ms: i64| ms.div_euclid(1000);
        let mut out = format!("⏳ **{}**\n{}\n→ {}", self.title, self.summary, self.link);
        if let Some(at) = self.replied_ms {
            let _ = match lang {
                Language::Korean => write!(out, "\n💬 질문한 곳에 새 글 <t:{}:R>", secs(at)),
                Language::English => write!(out, "\n💬 the owner wrote there <t:{}:R>", secs(at)),
            };
        }
        out.push('\n');
        out.push_str(&self.mark());
        let _ = match lang {
            Language::Korean => write!(out, "<t:{}:R>부터 대기", secs(self.opened_ms)),
            Language::English => write!(out, "waiting since <t:{}:R>", secs(self.opened_ms)),
        };
        if let Some(attempt) = &self.attempt {
            let _ = write!(out, " · ref:{attempt}");
        }
        out
    }

    /// Whether every message it may come to show fits in one Discord message: marked answered, in
    /// either language.
    fn fits(&self) -> bool {
        let marked = Self {
            replied_ms: Some(self.asked_ms),
            attempt: Some("0".repeat(ATTEMPT_BYTES * 2)),
            ..self.clone()
        };
        [Language::Korean, Language::English]
            .iter()
            .all(|lang| marked.body(*lang).encode_utf16().count() <= MESSAGE_MAX)
    }
}

/// A decision key: 1 to 64 letters, digits, `-`, `_` or `.`, and nothing that reads as a secret,
/// as the key is shown on the board as it is.
fn key_of(input: &Value) -> Result<String, String> {
    let key = p::KEY.text(input).unwrap_or_default();
    let valid = !key.is_empty()
        && key.len() <= 64
        && key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c));
    if !valid {
        return Err("key: 1 to 64 letters, digits, '-', '_' or '.'".into());
    }
    if crate::sys::secrets::mask(key) != key {
        return Err("key: it reads as a secret; choose a plain name".into());
    }
    Ok(key.to_string())
}

/// A Discord room or message ID from a citation.
fn snowflake(text: &str, what: &str) -> Result<Snowflake, String> {
    Snowflake::parse(text).ok_or_else(|| format!("{what}: '{text}' is not a Discord ID"))
}

/// The first of the owner's messages `(room, message)` written after `since_ms`, by the time in its
/// ID, as `((room, message), written at)`.
fn first_answer(messages: &[(String, String)], since_ms: i64) -> Option<(&(String, String), i64)> {
    messages
        .iter()
        .filter_map(|source @ (_, message)| {
            let at = Snowflake::parse(message)?.sent_ms();
            (at > since_ms).then_some((source, at))
        })
        .min_by_key(|(_, at)| *at)
}

/// The message a decision links and the rooms where it was asked.
struct Linked {
    room: Snowflake,
    message: Snowflake,
    asked: Snowflake,
}

/// A citation names a single exact Discord message, not just a room or a rendered link.
fn citation(cited: &str) -> Result<(Snowflake, Snowflake), String> {
    let (relay, room, message) = super::owner::cited(cited.trim())
        .ok_or("message: cite a Discord message as discord:<room>/<message>")?;
    if relay != "discord" {
        return Err("message: the decisions board links Discord messages only".into());
    }
    Ok((snowflake(room, "message")?, snowflake(message, "message")?))
}

fn linked(input: &Value) -> Result<Linked, String> {
    let (room, message) = citation(p::MESSAGE.need(input, 400, true)?)?;
    let asked = if p::ROOM.raw(input).is_some() {
        let place = p::ROOM
            .need(input, 64, true)?
            .strip_prefix("discord:")
            .ok_or("room: where you asked it, as discord:<room>; only Discord rooms are watched")?;
        snowflake(place, "room")?
    } else {
        room
    };
    Ok(Linked {
        room,
        message,
        asked,
    })
}

/// A channel's parent, only when Discord identified it as a thread.
fn thread_parent(room: &Value) -> Option<Snowflake> {
    if !matches!(room.get("type").and_then(Value::as_u64), Some(10..=12)) {
        return None;
    }
    room.get("parent_id")
        .and_then(Value::as_str)
        .and_then(Snowflake::parse)
}

/// REST proves the exact object. A successful read of its room alone is not proof.
async fn exact_message(rest: &Rest, room: Snowflake, message: Snowflake) -> Result<Value, String> {
    let raw = rest.message(room, message).await.map_err(|e| {
        format!(
            "message: discord:{room}/{message} could not be read ({})",
            e.why
        )
    })?;
    if types::ids(&raw) != Some((message, room)) {
        return Err(format!(
            "message: Discord did not return discord:{room}/{message}"
        ));
    }
    Ok(raw)
}

/// Mirror Discord intake's scope: a listed room, or a thread under a listed parent when enabled.
/// A readable destination alone need not be a room intake can follow.
async fn watch_rooms(
    rest: &Rest,
    settings: &DiscordSettings,
    linked: &Linked,
    source: &Value,
) -> Result<Vec<String>, String> {
    let refused = || {
        format!(
            "room: discord:{} is not a readable reply route in [discord] channels or their followed threads",
            linked.asked
        )
    };
    if !settings.intake() {
        return Err(refused());
    }
    let asked = if linked.asked == linked.room {
        source.clone()
    } else {
        rest.channel(linked.asked)
            .await
            .map_err(|e| format!("{} ({e})", refused()))?
    };
    let kind = asked.get("type").and_then(Value::as_u64);
    let listed = settings.channels.contains(&linked.asked);
    let followed = settings.follow_threads
        && thread_parent(&asked).is_some_and(|p| settings.channels.contains(&p));
    if !(listed || followed)
        || !matches!(kind, Some(0 | 1 | 3 | 5 | 10..=12))
        || asked
            .pointer("/thread_metadata/locked")
            .and_then(Value::as_bool)
            == Some(true)
    {
        return Err(refused());
    }
    rest.history_readable(linked.asked)
        .await
        .map_err(|e| format!("{} ({e})", refused()))?;
    let mut watch = vec![linked.asked.to_string()];
    // A public thread started later from this exact message takes its globally unique ID.
    if linked.asked == linked.room
        && listed
        && settings.follow_threads
        && matches!(kind, Some(0 | 5))
    {
        watch.push(linked.message.to_string());
    }
    Ok(watch)
}

async fn prove_question(
    rest: &Rest,
    settings: &DiscordSettings,
    linked: &Linked,
) -> Result<(String, Vec<String>), String> {
    exact_message(rest, linked.room, linked.message).await?;
    // The link names the server of the message's own room; a direct message has none.
    let source = rest
        .channel(linked.room)
        .await
        .map_err(|e| format!("message: its room could not be read ({})", e.why))?;
    let rooms = watch_rooms(rest, settings, linked, &source).await?;
    let guild = source
        .get("guild_id")
        .and_then(Value::as_str)
        .unwrap_or("@me");
    let link = format!(
        "https://discord.com/channels/{guild}/{}/{}",
        linked.room, linked.message
    );
    Ok((link, rooms))
}

/// Why a post failed, with the permissions to check when Discord refused it.
fn why(error: &RestError) -> String {
    if error.status == Some(403) {
        format!(
            "{}; check that the Cataly bot may view the decisions room, send messages there (Send \
             Messages in Threads for a thread) and read its history",
            error.why
        )
    } else {
        error.why.clone()
    }
}

/// The `[outgoing]` checks on a board message, before anything is sent.
fn outgoing(config: &Config, content: &str) -> Result<(), String> {
    crate::relay::text::check(content, &config.outgoing)
        .map_err(|e| format!("refused by [outgoing]: {e}"))
}

/// A failed step: `closed` when Discord refused the room itself (gone, or no access), so the
/// message there cannot be reached; `gone` when the room no longer exists, so neither can it be
/// there.
struct Failed {
    closed: bool,
    gone: bool,
    why: String,
}

impl From<RestError> for Failed {
    fn from(e: RestError) -> Self {
        Self {
            closed: e.closed() && !e.archived(),
            gone: e.unknown_channel(),
            why: why(&e),
        }
    }
}

impl From<String> for Failed {
    fn from(why: String) -> Self {
        Self {
            closed: false,
            gone: false,
            why,
        }
    }
}

/// Deletes a message; one already gone counts as deleted, an archived thread is opened first.
async fn remove(rest: &Rest, channel: Snowflake, message: &str) -> Result<(), Failed> {
    let message = snowflake(message, "decision message")?;
    let mut result = rest.delete(channel, message).await;
    if result.as_ref().is_err_and(RestError::archived) {
        rest.unarchive(channel).await?;
        result = rest.delete(channel, message).await;
    }
    match result {
        Err(e) if e.unknown_message() => Ok(()),
        other => other.map_err(Failed::from),
    }
}

/// Replaces a message's content; an archived thread is opened first.
async fn edit(
    rest: &Rest,
    channel: Snowflake,
    message: Snowflake,
    content: &str,
) -> Result<(), RestError> {
    let body = json!({ "content": content });
    match rest.edit(channel, message, body.clone()).await {
        Err(e) if e.archived() => {
            rest.unarchive(channel).await?;
            rest.edit(channel, message, body).await
        }
        other => other,
    }
}

/// The open decisions and the task that marks the owner's answers.
pub(crate) struct Decisions {
    jobs: Jobs,
    store: Store,
    /// One writer per decision: every change of one holds its key's lock.
    keys: StdMutex<HashMap<String, Arc<Mutex<()>>>>,
    /// Held while a new decision is counted and saved, so at most [`OPEN_MAX`] are open.
    adding: Mutex<()>,
    /// Decisions whose message failed to post: not tried again by the hub before the time, and why.
    retry: StdMutex<HashMap<String, (i64, String)>>,
    /// The last reason the owner's answers could not be read, logged once.
    trouble: StdMutex<Option<String>>,
}

impl Decisions {
    pub(crate) fn new(jobs: Jobs, store: Store) -> Arc<Self> {
        Arc::new(Self {
            jobs,
            store,
            keys: StdMutex::new(HashMap::new()),
            adding: Mutex::new(()),
            retry: StdMutex::new(HashMap::new()),
            trouble: StdMutex::new(None),
        })
    }

    fn config(&self) -> Arc<Config> {
        Arc::clone(&self.jobs.ctx().config.borrow())
    }

    fn rest(&self, config: &Config) -> Result<Arc<Rest>, String> {
        self.jobs
            .ctx()
            .discord(config)
            .map_err(|e| format!("decisions: Discord is not set up: {e}"))
    }

    /// The board's room and a Discord client, or why there is none.
    async fn board(&self, config: &Config) -> Result<(Arc<Rest>, Snowflake), String> {
        let Some(dest) = config.decisions.as_deref() else {
            return Err(
                "the decisions board is off: the owner turns it on with [decisions] destination \
                 in config.toml"
                    .into(),
            );
        };
        let Some(Destination::Discord { channel }) = config.destination(dest) else {
            return Err(format!("decisions: '{dest}' is not a Discord destination"));
        };
        let rest = self.rest(config)?;
        let channel = rest.resolve(&channel).await?;
        Ok((rest, channel))
    }

    /// The lock of one decision's key. Locks no one holds or waits for are dropped as another is
    /// taken: a lock is shared only under the map's own lock, so none is dropped while in use.
    async fn key_lock(&self, key: &str) -> OwnedMutexGuard<()> {
        let lock = {
            let mut keys = self.keys.lock().unwrap_or_else(PoisonError::into_inner);
            keys.retain(|_, lock| Arc::strong_count(lock) > 1);
            Arc::clone(keys.entry(key.to_string()).or_default())
        };
        lock.lock_owned().await
    }

    fn retry(&self) -> std::sync::MutexGuard<'_, HashMap<String, (i64, String)>> {
        self.retry.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records a failed post: tried again a minute from now, or at the next pass for a create in
    /// doubt Cataly just sent (looking for it only reads), its reason logged once.
    fn failed(&self, key: &str, why: &str, wait: bool) {
        let due = if wait { now_ms() + RETRY_MS } else { 0 };
        let first = self
            .retry()
            .insert(key.to_string(), (due, why.to_string()))
            .is_none();
        if first {
            log::warn(
                "decision message not up to date; tried again in a minute",
                &[("decision", &key), ("error", &why)],
            );
        }
    }

    async fn get(&self, key: &str) -> Result<Option<Decision>, String> {
        Ok(docs::get::<Decision>(&self.store, DECISION, key)
            .await?
            .map(|(d, _)| d))
    }

    async fn save(&self, d: &Decision) -> Result<(), String> {
        docs::put(&self.store, DECISION, &d.key, d, None)
            .await
            .map(drop)
            .map_err(|e| format!("decision {} not saved: {e}", d.key))
    }

    async fn forget(&self, key: &str) -> Result<(), String> {
        self.store
            .coord(CoordWrite::Delete {
                kind: DECISION.into(),
                id: key.into(),
            })
            .await
            .map(drop)
            .map_err(|e| format!("decision {key} not closed: {e}"))?;
        self.retry().remove(key);
        Ok(())
    }

    /// The open decisions in the order they were opened, and those that no longer parse.
    async fn all(&self) -> Result<(Vec<Decision>, Vec<String>), String> {
        let (mut open, damaged) = docs::all::<Decision>(&self.store, DECISION)
            .await
            .map_err(|e| format!("decisions not read: {e}"))?;
        open.sort_by(|(a, _), (b, _)| (a.opened_ms, &a.key).cmp(&(b.opened_ms, &b.key)));
        Ok((open.into_iter().map(|(d, _)| d).collect(), damaged))
    }

    /// How many decisions are open, for the ops panel.
    pub(crate) async fn count(store: &Store) -> Option<usize> {
        store
            .read(|r| r.coord_all(DECISION))
            .await
            .ok()
            .map(|d| d.len())
    }

    /// One-line summary when the decisions board has damaged/held records or open decisions whose
    /// Discord post has stayed unposted, in doubt, or stale past [`RETRY_MS`].
    pub(crate) async fn health_warning(
        store: &Store,
        now: i64,
    ) -> Result<Option<String>, crate::store::StoreError> {
        let docs = store.read(|r| r.coord_all(DECISION)).await?;
        let mut issues = Vec::new();
        for doc in docs {
            let Ok(d) = serde_json::from_str::<Decision>(&doc.body) else {
                issues.push(format!("{}: damaged record", doc.id));
                continue;
            };
            if d.unverified_post() {
                issues.push(format!("{}: held pre-release post", d.key));
                continue;
            }
            if d.doubt || d.posted.is_none() || d.stale {
                // Every failed create rewrites the record and tried_ms. Only a change to
                // what Discord should show starts a new grace period.
                let changed = d.replied_ms.unwrap_or(d.asked_ms);
                if now.saturating_sub(changed) > RETRY_MS {
                    let state = if d.doubt {
                        "post in doubt"
                    } else if d.posted.is_none() {
                        "not posted"
                    } else {
                        "message not updated"
                    };
                    issues.push(format!("{}: {state}", d.key));
                }
            }
        }
        if issues.is_empty() {
            return Ok(None);
        }
        let count = issues.len();
        let mut shown = issues.into_iter().take(3).collect::<Vec<_>>().join(", ");
        if count > 3 {
            shown.push_str(", ...");
        }
        let plural = if count == 1 { "" } else { "s" };
        Ok(Some(format!(
            "{count} open decision{plural} not up to date on Discord ({shown})"
        )))
    }

    /// `decisions`, `decision.open` and `decision.close`.
    pub(crate) async fn op(&self, op: &str, input: &Value) -> Result<String, String> {
        match op {
            "decisions" => self.list().await,
            "decision.open" => self.open(input).await,
            _ => self.close(input).await,
        }
    }

    async fn list(&self) -> Result<String, String> {
        let (open, damaged) = self.all().await?;
        let mut out = String::new();
        if self.config().decisions.is_none() {
            out.push_str(
                "the decisions board is off ([decisions] destination is not set); kept decisions \
                 are left as they are\n",
            );
        }
        if open.is_empty() {
            out.push_str("no open decisions");
        }
        let retry = self.retry().clone();
        for d in &open {
            let _ = write!(
                out,
                "- {}: {} (open since {}; links {}",
                d.key,
                d.title,
                crate::jobs::instant_text(d.opened_ms),
                d.message
            );
            if let Some(at) = d.replied_ms {
                let _ = write!(
                    out,
                    "; the owner wrote there at {}",
                    crate::jobs::instant_text(at)
                );
                if let Some(source) = &d.reply_source {
                    let _ = write!(out, " ({source}, a hint only)");
                }
            }
            if d.unverified_post() {
                out.push_str("; pre-release post identity cannot be verified; held");
            } else if !d.verified_route {
                out.push_str("; reopen with a verified source and reply route before closing");
            }
            match (&d.posted, d.doubt, d.stale) {
                (_, true, _) => out.push_str("; its post is in doubt, looked for again"),
                (None, _, _) => out.push_str("; not posted yet"),
                (Some(_), _, true) => out.push_str("; its message is not updated yet"),
                _ => {}
            }
            if let Some((_, why)) = retry.get(&d.key) {
                let _ = write!(out, "; last try: {}", one_line(why, 200));
            }
            out.push_str(")\n");
        }
        for d in damaged {
            let _ = writeln!(out, "- damaged decision record: {d}");
        }
        Ok(out.trim_end().to_string())
    }

    /// `decision.open`: opens a decision, or changes the open one with that key.
    async fn open(&self, input: &Value) -> Result<String, String> {
        const NOTHING: &str = "nothing was kept; open it again";
        let key = key_of(input)?;
        let mask = |t: &str| crate::sys::secrets::mask(t).into_owned();
        // Masked whole before it is cut, so no part of a secret is left.
        let title = one_line(&mask(p::TITLE.need(input, 400, true)?), TITLE_MAX);
        let summary = p::TEXT.need(input, SUMMARY_MAX * 4, false)?.trim();
        if summary.is_empty() || summary.chars().count() > SUMMARY_MAX {
            return Err(format!("text: 1 to {SUMMARY_MAX} characters"));
        }
        let linked = linked(input)?;
        // The config is read under the decision's lock, so a reload meanwhile is seen.
        let _held = self.key_lock(&key).await;
        let config = self.config();
        let (rest, channel) = self
            .board(&config)
            .await
            .map_err(|e| format!("{e}; {NOTHING}"))?;
        let (link, rooms) = prove_question(&rest, &config.discord, &linked)
            .await
            .map_err(|e| format!("{e}; {NOTHING}"))?;
        let prior = self.get(&key).await?;
        if prior.as_ref().is_some_and(Decision::unverified_post) {
            return Err(format!(
                "decision {key} is held: its pre-release post identity cannot be verified, \
                 so it will not be edited or posted again; use a new key"
            ));
        }
        let now = now_ms();
        let mut d = Decision {
            key: key.clone(),
            title,
            summary: mask(summary),
            message: format!("discord:{}/{}", linked.room, linked.message),
            link,
            watch: rooms,
            verified_route: true,
            opened_ms: prior.as_ref().map_or(now, |p| p.opened_ms),
            asked_ms: now,
            replied_ms: None,
            reply_source: None,
            channel: prior.as_ref().and_then(|p| p.channel.clone()),
            posted: prior.as_ref().and_then(|p| p.posted.clone()),
            doubt: prior.as_ref().is_some_and(|p| p.doubt),
            bot: prior.as_ref().and_then(|p| p.bot.clone()),
            tried_ms: prior.as_ref().map_or(0, |p| p.tried_ms),
            stale: true,
            attempt: prior.as_ref().and_then(|p| p.attempt.clone()),
            asks: prior.as_ref().map_or(0, |p| p.asks).saturating_add(1),
        };
        if !d.fits() {
            return Err("the title and text are too long for one Discord message".into());
        }
        // As it shows now and once marked answered.
        let marked = Decision {
            replied_ms: Some(now),
            ..d.clone()
        };
        for shown in [&d, &marked] {
            outgoing(&config, &shown.body(config.hub.language))?;
        }
        if prior.is_none() {
            let _adding = self.adding.lock().await;
            let (open, _) = self.all().await?;
            if open.len() >= OPEN_MAX {
                return Err(format!(
                    "at most {OPEN_MAX} open decisions; close one with decision.close"
                ));
            }
            self.save(&d).await?;
        } else {
            self.save(&d).await?;
        }
        self.retry().remove(&key);
        let verb = if prior.is_some() { "updated" } else { "opened" };
        match self.show(&rest, channel, &mut d, &config).await {
            Ok(()) => Ok(format!(
                "decision {key} {verb} on the board; close it with decision.close citing the \
                 owner's Discord message that settles it"
            )),
            Err(e) => {
                self.failed(&key, &e, !d.doubt);
                Err(format!(
                    "decision {key} {verb} and kept, but its board message is not up to date: {e}. \
                     Cataly tries again within a minute; nothing to repeat"
                ))
            }
        }
    }

    /// Require the original Discord owner message on this decision's reply route after its latest
    /// ask. The lead judges what it means; an activity hint cannot stand in for this proof.
    async fn resolution(
        &self,
        input: &Value,
        config: &Config,
        d: &Decision,
    ) -> Result<String, String> {
        if !d.verified_route {
            if d.unverified_post() {
                return Err(format!(
                    "decision {} is held: its pre-release post identity cannot be verified, \
                     so it will not be deleted",
                    d.key
                ));
            }
            return Err(format!(
                "reopen decision {} to verify its reply route before closing",
                d.key
            ));
        }
        let (room, message) = citation(p::MESSAGE.need(input, 400, true)?)?;
        let (room_id, message_id) = (room.to_string(), message.to_string());
        let named = format!("discord:{room}/{message}");
        if !d.watch.contains(&room_id) || message.sent_ms() <= d.asked_ms || named == d.message {
            return Err(format!(
                "{named} is not on this decision's reply route after its latest ask"
            ));
        }
        let owner = config
            .discord
            .owner
            .ok_or("no Discord owner is configured")?;
        let rest = self.rest(config)?;
        let raw = exact_message(&rest, room, message).await?;
        let inbound = types::normalise(&raw, None, owner)?;
        if !inbound.authenticated_owner
            || inbound.edited
            || inbound.text.trim().is_empty()
            || raw
                .get("message_snapshots")
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty())
            || raw
                .pointer("/message_reference/type")
                .and_then(Value::as_u64)
                == Some(1)
        {
            return Err(format!(
                "{named} is not an original, unedited message in the owner's own words"
            ));
        }
        // The exact unedited message was handed on by intake, to the lead or a work session.
        // Do not compare reply context: Discord can omit it or show newer quoted text on a REST
        // read. Only the owner's own unedited words count, not the quoted message.
        let handed = self
            .store
            .read(move |r| r.handoff("discord", &room_id, &message_id))
            .await
            .map_err(|e| e.to_string())?;
        if !handed.is_some_and(|h| {
            matches!(h.state.as_str(), "handed" | "delivered")
                && !matches!(h.target.as_str(), STOP_TARGET | SUPERKIT_TARGET)
        }) {
            return Err(format!(
                "{named} has no matching owner hand-off from Discord intake"
            ));
        }
        Ok(named)
    }

    /// `decision.close`: proves the resolution, then deletes its message and forgets it.
    async fn close(&self, input: &Value) -> Result<String, String> {
        let key = key_of(input)?;
        let _held = self.key_lock(&key).await;
        let config = self.config();
        let id = key.clone();
        let doc = self
            .store
            .read(move |r| r.coord(DECISION, &id))
            .await
            .map_err(|e| format!("decision {key} not closed: {e}"))?
            .ok_or_else(|| format!("no open decision {key}: decisions lists the open ones"))?;
        if config.decisions.is_none() {
            return Err(format!(
                "the decisions board is off ([decisions] destination is not set): decision {key} \
                 and its message are left as they are"
            ));
        }
        let d = serde_json::from_str::<Decision>(&doc.body)
            .map_err(|e| format!("decision {key} is still open: its record is damaged ({e})"))?;
        let source = self.resolution(input, &config, &d).await?;
        let mut note = String::new();
        if let Some(channel) = d.channel.as_deref() {
            let rest = self.rest(&config)?;
            let channel = snowflake(channel, "decision room")?;
            let gone = match self.message_of(&rest, channel, &d).await {
                Ok(None) => Ok(()),
                Ok(Some(message)) => remove(&rest, channel, &message).await,
                Err(e) => Err(e),
            };
            match gone {
                Ok(()) => {}
                Err(Failed {
                    closed: true, why, ..
                }) => {
                    let _ = write!(
                        note,
                        "; its board room could not be reached ({why}), so its message, if it is \
                         still there, is left for you to delete"
                    );
                }
                Err(Failed { why, .. }) => {
                    return Err(format!(
                        "decision {key} is still open: its board message was not deleted: {why}"
                    ));
                }
            }
        }
        self.forget(&key).await?;
        Ok(format!(
            "decision {key} closed on {source} and taken off the board{note}"
        ))
    }

    /// The decision's message in `channel`: the one posted, or for a create in doubt the one found.
    async fn message_of(
        &self,
        rest: &Rest,
        channel: Snowflake,
        d: &Decision,
    ) -> Result<Option<String>, Failed> {
        if d.doubt {
            self.find(rest, channel, d).await
        } else {
            Ok(d.posted.clone())
        }
    }

    /// The decision's message among the bot's messages in `channel`, read back to when its create
    /// in doubt was sent; `Err` when the history could not be read, or not that far back, which
    /// never counts as absence.
    async fn find(
        &self,
        rest: &Rest,
        channel: Snowflake,
        d: &Decision,
    ) -> Result<Option<String>, Failed> {
        let attempt = d.attempt.as_deref().ok_or_else(|| {
            Failed::from(
                "this pre-release post in doubt has no exact attempt marker; it is held rather \
                 than guessing from the decision key"
                    .to_string(),
            )
        })?;
        let bot = rest.bot_id().await?;
        if d.bot.as_deref().and_then(Snowflake::parse) != Some(bot) {
            // Its post may be there under the other account, which this one cannot tell: held
            // rather than taken for absence, like a room the bot may not reach.
            return Err(Failed {
                closed: true,
                gone: false,
                why: format!(
                    "its post in doubt was sent by another bot account ({}), not this one \
                     ({bot}); it is held, and closing it leaves that post, if any, to you",
                    d.bot.as_deref().unwrap_or("unknown")
                ),
            });
        }
        let floor = d.tried_ms - SKEW_MS;
        let mut before = None;
        let mut found = None;
        for _ in 0..PAGES {
            let page = rest.messages(channel, before, PAGE).await?;
            // Without Read Message History, Discord answers an empty page.
            if page.is_empty() {
                rest.history_readable(channel).await?;
            }
            let mut oldest = None;
            for m in &page {
                // A page it cannot tell apart is never taken for absence.
                let unclear =
                    || Failed::from("the decisions room's history is unclear".to_string());
                let (id, room) = types::ids(m).ok_or_else(unclear)?;
                if room != channel || oldest.or(before).is_some_and(|previous| id >= previous) {
                    return Err(unclear());
                }
                let author = m
                    .pointer("/author/id")
                    .and_then(Value::as_str)
                    .and_then(Snowflake::parse)
                    .ok_or_else(unclear)?;
                oldest = Some(id);
                if author != bot {
                    continue;
                }
                let content = m
                    .get("content")
                    .and_then(Value::as_str)
                    .ok_or_else(unclear)?;
                if d.shown_by(content, attempt)
                    && m.get("type").and_then(Value::as_u64).ok_or_else(unclear)? == 0
                    && m.get("webhook_id").is_none_or(Value::is_null)
                {
                    if found.is_some() {
                        return Err(Failed::from(
                            "more than one board post has this create attempt's marker; held"
                                .to_string(),
                        ));
                    }
                    found = Some(id.to_string());
                }
            }
            match oldest {
                Some(oldest) if page.len() == usize::from(PAGE) && oldest.sent_ms() >= floor => {
                    before = Some(oldest);
                }
                _ => return Ok(found),
            }
        }
        Err(Failed::from(format!(
            "its post in doubt was not found in the room's last {} messages; looked for again",
            PAGES * usize::from(PAGE)
        )))
    }

    /// The old post goes first when the board moves. A refusal is not proof it disappeared.
    async fn remove_previous_post(
        &self,
        rest: &Rest,
        d: &mut Decision,
        old: &str,
    ) -> Result<(), String> {
        let old_room = snowflake(old, "decision room")?;
        let gone = match self.message_of(rest, old_room, d).await {
            Ok(None) => Ok(()),
            Ok(Some(m)) => remove(rest, old_room, &m).await,
            Err(e) => Err(e),
        };
        match gone {
            Ok(()) | Err(Failed { gone: true, .. }) => {}
            Err(Failed { why, .. }) => {
                return Err(format!(
                    "its message in the board's previous room {old} could not be deleted \
                     ({why}); it moves once that room can be reached, or close it"
                ));
            }
        }
        d.channel = None;
        d.posted = None;
        d.doubt = false;
        d.attempt = None;
        self.save(d).await
    }

    /// Brings the decision's message in `channel` up to date: moves it from another room, finds a
    /// create in doubt, edits it, or (absent or deleted by hand) creates it. Saves each step. The
    /// message is checked against `[outgoing]` before anything is sent.
    async fn show(
        &self,
        rest: &Rest,
        channel: Snowflake,
        d: &mut Decision,
        config: &Config,
    ) -> Result<(), String> {
        let content = d.body(config.hub.language);
        outgoing(config, &content)?;
        let here = channel.to_string();
        if let Some(old) = d.channel.clone().filter(|c| *c != here) {
            self.remove_previous_post(rest, d, &old).await?;
        }
        if d.doubt {
            match self.find(rest, channel, d).await {
                Ok(Some(found)) => d.posted = Some(found),
                Ok(None) => d.attempt = None,
                Err(e) => return Err(e.why),
            }
            d.doubt = false;
            self.save(d).await?;
        }
        if let Some(posted) = d.posted.clone() {
            match edit(
                rest,
                channel,
                snowflake(&posted, "decision message")?,
                &content,
            )
            .await
            {
                Ok(()) => {
                    d.stale = false;
                    return self.save(d).await;
                }
                // Deleted by hand: posted again below.
                Err(e) if e.unknown_message() => {
                    d.posted = None;
                }
                Err(e) => return Err(why(&e)),
            }
        }
        let mut bytes = [0; ATTEMPT_BYTES];
        SystemRandom::new()
            .fill(&mut bytes)
            .map_err(|_| "could not generate an exact decision post identity")?;
        let attempt = crate::sys::hex(&bytes);
        d.attempt = Some(attempt.clone());
        let content = d.body(config.hub.language);
        outgoing(config, &content)?;
        let bot = rest.bot_id().await?;
        d.channel = Some(here);
        d.bot = Some(bot.to_string());
        d.doubt = true;
        d.tried_ms = now_ms();
        self.save(d).await?;
        let body = json!({ "content": content, "nonce": attempt });
        match rest.create(channel, body).await {
            Ok(v) => {
                let same_bot = v
                    .pointer("/author/id")
                    .and_then(Value::as_str)
                    .and_then(Snowflake::parse)
                    == Some(bot);
                let same_attempt = v
                    .get("content")
                    .and_then(Value::as_str)
                    .is_some_and(|content| d.shown_by(content, &attempt));
                let exact = types::ids(&v).and_then(|(id, room)| {
                    (room == channel
                        && same_bot
                        && same_attempt
                        && v.get("type").and_then(Value::as_u64) == Some(0)
                        && v.get("webhook_id").is_none_or(Value::is_null))
                    .then_some(id)
                });
                let Some(id) = exact else {
                    return Err(
                        "Discord did not confirm this post; it may have been posted, and is \
                         looked for before another post"
                            .into(),
                    );
                };
                d.posted = Some(id.to_string());
                d.doubt = false;
                d.stale = false;
                self.save(d).await
            }
            Err(e) if e.uncertain => Err(format!(
                "{}; it may have been posted, and is looked for before another post",
                e.why
            )),
            Err(e) => {
                d.doubt = false;
                d.attempt = None;
                self.save(d).await?;
                Err(why(&e))
            }
        }
    }

    /// One pass with the board on: marks decisions the owner answered, telling Cataly once each,
    /// and brings messages that are not up to date up to date, at most once a minute after a
    /// failure.
    async fn pass(&self) {
        if self.config().decisions.is_none() {
            return;
        }
        let open = match self.all().await {
            Ok((open, _)) => open,
            Err(e) => return self.trouble(Some(e)),
        };
        for listed in open {
            let _held = self.key_lock(&listed.key).await;
            // The config as it is now: a reload while an earlier decision was posted counts.
            let config = self.config();
            if config.decisions.is_none() {
                return;
            }
            // Read again under its lock: it may have changed or closed meanwhile.
            let mut d = match self.get(&listed.key).await {
                Ok(Some(d)) => d,
                Ok(None) => continue,
                Err(e) => {
                    self.trouble(Some(e));
                    continue;
                }
            };
            if !d.verified_route {
                continue;
            }
            if d.replied_ms.is_none() {
                let (watch, since) = (d.watch.clone(), d.asked_ms);
                let read = self
                    .store
                    .read(move |r| r.owner_messages_since("discord", &watch, since))
                    .await;
                match read {
                    Ok(messages) => {
                        self.trouble(None);
                        if let Some(((room, message), at)) = first_answer(&messages, d.asked_ms) {
                            self.replied(&mut d, room, message, at).await;
                        }
                    }
                    Err(e) => self.trouble(Some(e.to_string())),
                }
            }
            let due = self
                .retry()
                .get(&d.key)
                .is_none_or(|(at, _)| *at <= now_ms());
            if !(d.stale || d.doubt) || !due {
                continue;
            }
            let shown = match self.board(&config).await {
                Ok((rest, channel)) => self.show(&rest, channel, &mut d, &config).await,
                Err(e) => Err(e),
            };
            match shown {
                Ok(()) => {
                    self.retry().remove(&d.key);
                }
                Err(e) => self.failed(&d.key, &e, true),
            }
        }
    }

    /// Logs why the owner's answers could not be read, once per reason.
    fn trouble(&self, why: Option<String>) {
        let mut last = self.trouble.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(e) = why.as_ref().filter(|w| last.as_ref() != Some(*w)) {
            log::warn("decision answers not read", &[("error", e)]);
        }
        *last = why;
    }

    /// Tells Cataly the owner wrote in `room` where `d` was asked, unless an earlier pass did, then
    /// marks it; a failed event is tried again at the next pass.
    async fn replied(&self, d: &mut Decision, room: &str, message: &str, at: i64) {
        let (key, ask) = (d.key.clone(), d.ask());
        let source = format!("discord:{room}/{message}");
        let told = self.store.read(move |r| r.decision_told(&key, &ask)).await;
        match told {
            Ok(true) => {}
            Ok(false) => {
                let emit = Emit::new(EventKind::DecisionReplied, Severity::Info, false, &d.key)
                    .with("key", &d.key)
                    .with("ask", d.ask())
                    .with("title", &d.title)
                    .with("room", format!("discord:{room}"))
                    .with("message", &source)
                    .with("at", crate::jobs::instant_text(at));
                if let Err(e) = self.jobs.hub_event(emit).await {
                    return self.trouble(Some(format!("decision answer not told: {e}")));
                }
            }
            Err(e) => return self.trouble(Some(e.to_string())),
        }
        d.replied_ms = Some(at);
        d.reply_source = Some(source);
        d.stale = true;
        if let Err(e) = self.save(d).await {
            self.trouble(Some(e));
        }
    }

    /// Passes every [`EVERY`] until the hub stops.
    pub(crate) async fn run(
        self: Arc<Self>,
        mut stop: watch::Receiver<bool>,
    ) -> Result<(), String> {
        loop {
            if *stop.borrow() {
                return Ok(());
            }
            self.pass().await;
            tokio::select! {
                () = tokio::time::sleep(EVERY) => {}
                _ = stop.changed() => return Ok(()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decision() -> Decision {
        Decision {
            key: "db-choice".into(),
            title: "Which database".into(),
            summary: "SQLite or Postgres for the new service".into(),
            message: "discord:100000000000000010/100000000000000020".into(),
            link: "https://discord.com/channels/9/100000000000000010/100000000000000020".into(),
            watch: vec!["100000000000000010".into(), "100000000000000020".into()],
            verified_route: true,
            opened_ms: 1_800_000_000_000,
            asked_ms: 1_800_000_000_000,
            replied_ms: None,
            reply_source: None,
            channel: None,
            posted: None,
            doubt: false,
            bot: None,
            tried_ms: 0,
            stale: true,
            attempt: None,
            asks: 1,
        }
    }

    #[test]
    fn the_message_shows_title_summary_link_and_how_long_it_waits() {
        let mut d = decision();
        assert_eq!(
            d.body(Language::English),
            "⏳ **Which database**\nSQLite or Postgres for the new service\n\
             → https://discord.com/channels/9/100000000000000010/100000000000000020\n\
             -# db-choice · waiting since <t:1800000000:R>"
        );
        d.replied_ms = Some(1_800_000_060_000);
        assert_eq!(
            d.body(Language::Korean),
            "⏳ **Which database**\nSQLite or Postgres for the new service\n\
             → https://discord.com/channels/9/100000000000000010/100000000000000020\n\
             💬 질문한 곳에 새 글 <t:1800000060:R>\n\
             -# db-choice · <t:1800000000:R>부터 대기"
        );
    }

    #[test]
    fn only_the_exact_create_attempt_matches_its_board_post() {
        let attempt = "1234567890abcdef12345678";
        let d = Decision {
            attempt: Some(attempt.into()),
            ..decision()
        };
        assert!(d.shown_by(&d.body(Language::Korean), attempt));
        assert!(d.shown_by(&d.body(Language::English), attempt));
        assert!(!d.shown_by(&decision().body(Language::English), attempt));
        assert!(!d.shown_by(&d.body(Language::English), "another-attempt"));
        // A later reply quoting the board, or naming the key on another line, is not it.
        let quoted = format!("> {}", d.body(Language::Korean).replace('\n', "\n> "));
        assert!(!d.shown_by(&quoted, attempt));
        assert!(!d.shown_by("-# db-choice · waiting\nand more below", attempt));
    }

    #[test]
    fn a_decision_fits_only_with_room_for_the_answer_line() {
        let mut d = decision();
        d.link = format!(
            "https://discord.com/channels/{0}/{0}/{0}",
            "100000000000000020"
        );
        d.key = "db".into();
        d.title = "Pick a database".into();
        // Fits as opened (1970 units in Korean), not once marked answered.
        d.summary = "😀".repeat(915);
        assert!(d.body(Language::Korean).encode_utf16().count() <= MESSAGE_MAX);
        assert!(!d.fits());
        d.summary = "😀".repeat(875);
        assert!(d.fits());
    }

    #[test]
    fn an_answer_is_a_message_written_after_the_question() {
        let asked = 1_800_000_000_000;
        let id_at = |ms: i64| Snowflake::at_ms(ms).to_string();
        let messages = vec![
            // Written before it was asked, handed on after: not an answer.
            ("10".to_string(), id_at(asked - 60_000)),
            ("20".to_string(), id_at(asked + 9_000)),
            ("10".to_string(), id_at(asked + 5_000)),
            ("10".to_string(), "not-an-id".to_string()),
        ];
        let ((room, _), at) = first_answer(&messages, asked).unwrap();
        assert_eq!(room, "10");
        assert!((asked + 4_000..=asked + 5_000).contains(&at), "{at}");
        assert_eq!(first_answer(&messages[..1], asked), None);
    }

    #[test]
    fn the_panel_counts_open_decisions_only_with_the_board_on() {
        use crate::jobs::ops::render::{People, people_value};
        let mut p = People::default();
        let off = people_value(&p, Some(1), Language::English);
        assert!(off.ends_with("Unanswered messages 1"), "{off}");
        p.decisions = Some(2);
        let on = people_value(&p, Some(1), Language::Korean);
        assert!(on.ends_with("답 안 한 메시지 1 · 결정 대기 2"), "{on}");
        let on = people_value(&p, Some(1), Language::English);
        assert!(
            on.ends_with("Unanswered messages 1 · Open decisions 2"),
            "{on}"
        );
    }

    #[test]
    fn keys_are_short_plain_names() {
        assert_eq!(
            key_of(&json!({ "key": "pr-12.v2_a" })).unwrap(),
            "pr-12.v2_a"
        );
        for bad in [
            json!({}),
            json!({ "key": "" }),
            json!({ "key": "a b" }),
            json!({ "key": "a/b" }),
            json!({ "key": "k".repeat(65) }),
        ] {
            assert!(key_of(&bad).is_err(), "{bad}");
        }
        let token = format!("ghp_{}", "A1b2C3d4E5".repeat(4).get(..36).unwrap());
        let refused = key_of(&json!({ "key": token })).unwrap_err();
        assert!(
            refused.contains("reads as a secret") && !refused.contains(&token),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn health_warning_surfaces_stuck_and_clears_on_post() {
        let (store, _h, _dir) = crate::store::tests::open_temp("decisions-health-warning");
        let base_now = crate::sys::now_ms();
        assert_eq!(
            Decisions::health_warning(&store, base_now).await.unwrap(),
            None
        );

        let put = |key: &str, body: String| {
            let store = &store;
            let key = key.to_string();
            async move {
                store
                    .coord(CoordWrite::Put {
                        kind: DECISION.into(),
                        id: key,
                        doc: body,
                        expect: None,
                    })
                    .await
                    .unwrap();
            }
        };

        let mut d = decision();
        d.asked_ms = base_now;
        d.tried_ms = base_now;
        put(&d.key, serde_json::to_string(&d).unwrap()).await;

        // Within retry grace window: silent.
        assert_eq!(
            Decisions::health_warning(&store, base_now + 10_000)
                .await
                .unwrap(),
            None
        );
        // Overdue unposted.
        let unposted = Decisions::health_warning(&store, base_now + 120_000)
            .await
            .unwrap()
            .unwrap();
        assert!(unposted.contains("db-choice: not posted"), "{unposted}");

        // Retrying an overdue post must not restart the grace period.
        d.doubt = true;
        d.tried_ms = base_now + 119_000;
        put(&d.key, serde_json::to_string(&d).unwrap()).await;
        let doubt = Decisions::health_warning(&store, base_now + 120_000)
            .await
            .unwrap()
            .unwrap();
        assert!(doubt.contains("db-choice: post in doubt"), "{doubt}");

        // Posted & stale -> message not updated.
        d.doubt = false;
        d.posted = Some("100000000000000099".into());
        d.stale = true;
        put(&d.key, serde_json::to_string(&d).unwrap()).await;
        let stale = Decisions::health_warning(&store, base_now + 120_000)
            .await
            .unwrap()
            .unwrap();
        assert!(stale.contains("db-choice: message not updated"), "{stale}");

        // Multiple (>3) overdue items truncate cleanly.
        for idx in 1..=3 {
            let extra = Decision {
                key: format!("extra-{idx}"),
                asked_ms: base_now,
                tried_ms: base_now,
                ..decision()
            };
            put(&extra.key, serde_json::to_string(&extra).unwrap()).await;
        }
        let many = Decisions::health_warning(&store, base_now + 120_000)
            .await
            .unwrap()
            .unwrap();
        assert!(
            many.starts_with("4 open decisions not up to date on Discord")
                && many.ends_with(", ...)"),
            "{many}"
        );

        // Remove extras and mark main decision synced -> clears completely.
        for idx in 1..=3 {
            store
                .coord(CoordWrite::Delete {
                    kind: DECISION.into(),
                    id: format!("extra-{idx}"),
                })
                .await
                .unwrap();
        }
        d.stale = false;
        put(&d.key, serde_json::to_string(&d).unwrap()).await;
        assert_eq!(
            Decisions::health_warning(&store, base_now + 120_000)
                .await
                .unwrap(),
            None
        );
    }
}
