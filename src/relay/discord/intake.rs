//! Discord intake (DISC-IN-01, 02, 04-08, 11-13, 15, 16, 19-21, 23-25): the start-up checks of bot,
//! owner and application, the (bot, owner) binding, the watch scope of listed channels and followed
//! threads, the live Gateway feeding the durable arrival queue, catch-up reads over REST after every
//! READY or RESUMED, and the handling round that drains the queue through the shared pipeline, posts
//! answers, keeps questions in step with the lead's dialogs and drives the typing indicator.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::sync::{Notify, broadcast, watch};

use super::gateway::{self, Gateway, Handler, WsUrl};
use super::questions::Cards;
use super::tap::{DISPATCHES, Seen, Tap};
use super::threadless::Threadless;
use super::types::{self, CommandInteraction, Gate, NativeCommand};
use super::{CALLBACK_BUDGET, DONE, Rest, RestError, SEEN, Snowflake, nonce};
use crate::config::{Config, DiscordSettings, Language};
use crate::host::lead::{Events, Lead};
use crate::host::{Runtime, SessionEvent, Snapshot, Status};
use crate::jobs::event::{Emit, EventKind, Severity};
use crate::jobs::ops::render::LeadState;
use crate::log;
pub(crate) use crate::relay::intake::Shared;
use crate::relay::intake::{Stop, supervise};
use crate::relay::pipeline::{Arrival, HandoffSource, Pipeline, Step};
use crate::relay::superkit::Command;
use crate::relay::text::{self, Checks, DISCORD_LIMIT};
use crate::relay::{Facts, Inbound, PartOutcome, Relay};
use crate::store::Store;
use crate::store::relay::{Arrived, QueueRow, RelayDone, RelayWrite};
use crate::sys::backoff::Backoff;
use crate::sys::now_ms;

/// The relay's store key.
pub(crate) const NAME: &str = "discord";
/// Catch-up pages of 100 messages read at most per room (DISC-IN req. 32).
const PAGES_MAX: usize = 100;
/// Followed threads at most per listing (DISC-IN req. 8).
const THREADS_MAX: usize = 128;
/// Cached thread lookups (DISC-IN req. 10).
const LOOKUPS_MAX: usize = 256;
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
/// The handling round runs at least this often while work is open.
const TICK: Duration = Duration::from_secs(3);
const IDLE_TICK: Duration = Duration::from_secs(30);
/// Typing lasts about 10 s on Discord; it is renewed while a turn runs.
const TYPING_EVERY: Duration = Duration::from_secs(8);
/// Typing shows for one turn at most as long as an owner message counts as owed (DISC-OUT req. 34).
const TYPING_MAX: Duration = Duration::from_mins(30);
/// Catch-up retry backoff (DISC-IN req. 34).
const CATCH_UP_BACKOFF: Backoff = Backoff::new(Duration::from_secs(2), Duration::from_secs(30));
/// A configured channel can disappear briefly while its category is being reorganised.
const WATCH_BACKOFF: Backoff = Backoff::new(Duration::from_secs(5), Duration::from_mins(5));
/// The REST client for a config.
pub(crate) type RestFor = Arc<dyn Fn(&Config) -> Result<Arc<Rest>, String> + Send + Sync>;

/// What intake needs from the hub.
pub(crate) struct Env<T: Runtime> {
    pub(crate) config: watch::Receiver<Arc<Config>>,
    pub(crate) store: Store,
    pub(crate) lead: Arc<Lead<T>>,
    pub(crate) lanes: Arc<crate::lanes::Lanes<T>>,
    pub(crate) events: Events,
    /// The REST client for the token the config names (shared with job posting).
    pub(crate) rest: RestFor,
    /// The job engine, for the ops panel's buttons.
    pub(crate) jobs: crate::jobs::Jobs,
    pub(crate) spill_dir: std::path::PathBuf,
    /// Voice's tap on the Gateway connection (voice builds only).
    pub(crate) tap: Option<Arc<Tap>>,
}

/// The Discord side of the relay trait.
pub(crate) struct DiscordRelay {
    pub(crate) rest: Arc<Rest>,
    pub(crate) bot: Snowflake,
    /// The owner's accounts: `owner`, then `allow`.
    owners: Vec<Snowflake>,
    pub(crate) checks: Checks,
    /// `[discord] follow_threads`: only then may an answer go into a thread started from its request.
    pub(crate) follow_threads: bool,
    /// The requests the Gateway alone proves threadless: for those the lookup reads nothing.
    pub(crate) threadless: Arc<Threadless>,
    /// The owner's language for the note naming files left out of a post (DESIGN 12.2 A19).
    pub(crate) language: crate::config::Language,
}

fn id(text: &str) -> Result<Snowflake, String> {
    Snowflake::parse(text).ok_or_else(|| format!("'{text}' is not a Discord ID"))
}

impl Relay for DiscordRelay {
    const NAME: &'static str = NAME;
    const REPEATABLE: bool = true;
    const LIVE_ONCE: bool = true;

    fn parts(&self, answer: &str) -> Result<Vec<text::SplitPart>, String> {
        text::answer_parts(answer, &self.checks, DISCORD_LIMIT)
    }

    fn nonce(&self, room: &str, source: &str, index: usize) -> String {
        nonce(&format!("reply:{}:{room}:{source}", self.bot), index)
    }

    fn normalise(&self, row: &QueueRow) -> Result<Inbound, String> {
        let raw: Value = serde_json::from_str(&row.raw).map_err(|e| e.to_string())?;
        let parent = row.parent.as_deref().and_then(Snowflake::parse);
        types::normalise(&raw, parent, &self.owners)
    }

    /// The time in the message's own ID.
    fn sent_ms(&self, row: &QueueRow) -> Option<i64> {
        let raw: Value = serde_json::from_str(&row.raw).ok()?;
        Snowflake::parse(raw.get("id")?.as_str()?).map(Snowflake::sent_ms)
    }

    /// The thread started from the request, looked up within 5 s (DISC-OUT req. 25).
    async fn answer_room(&self, room: &str, source: &str) -> Result<Option<String>, String> {
        if !self.follow_threads {
            return Ok(None);
        }
        let (Ok(channel), Ok(message)) = (id(room), id(source)) else {
            return Ok(None);
        };
        if self.threadless.none_started(message) {
            return Ok(None);
        }
        let lookup = self.rest.started_thread(channel, message);
        match tokio::time::timeout(LOOKUP_TIMEOUT, lookup).await {
            Ok(Ok(thread)) => Ok(thread.map(|t| t.to_string())),
            Ok(Err(why)) => Err(why),
            Err(_) => Err("no answer within 5 s".into()),
        }
    }

    /// A thread started from a message takes the message's ID; one made beside a thread's message,
    /// or as a forum post, does not (DISC-OUT req. 25, 53).
    fn started_from(&self, thread: &str, source: &str) -> bool {
        self.follow_threads && thread == source
    }

    /// The pointer back to the thread where the answer began (DISC-OUT req. 25).
    fn moved_note(&self, from: &str) -> Option<String> {
        Some(format!("-# continued from <#{from}>"))
    }

    async fn post(
        &self,
        room: &str,
        reply_to: Option<&str>,
        text: &str,
        nonce: &str,
    ) -> PartOutcome {
        let Ok(channel) = id(room) else {
            return PartOutcome::Rejected("bad room".into());
        };
        let reply_to = reply_to.and_then(Snowflake::parse);
        self.rest
            .reply_part(channel, reply_to, text, nonce, &[])
            .await
    }

    async fn post_files(
        &self,
        room: &str,
        text: &str,
        nonce: &str,
        paths: &[String],
    ) -> PartOutcome {
        let Ok(channel) = id(room) else {
            return PartOutcome::Rejected("bad room".into());
        };
        let (files, left_out) = crate::lanes::attach::load(paths, self.language);
        let uploads: Vec<super::Upload<'_>> = files.iter().map(super::Upload::of).collect();
        let text = format!("{text}{left_out}");
        self.rest
            .reply_part(channel, None, &text, nonce, &uploads)
            .await
    }

    async fn seen(&self, room: &str, message: &str) -> Result<(), String> {
        self.rest
            .react(id(room)?, id(message)?, SEEN)
            .await
            .map_err(|e| e.to_string())
    }

    /// Add ✅ before removing ⏳ so the request always has a mark.
    async fn done(&self, room: &str, message: &str) -> Result<(), String> {
        let (channel, message_id) = (id(room)?, id(message)?);
        self.rest
            .react(channel, message_id, DONE)
            .await
            .map_err(|e| e.to_string())?;
        // Debug builds only: the crash test of a stop between the two steps.
        #[cfg(debug_assertions)]
        crate::sys::fault::point("done_before_unseen");
        self.rest
            .unreact(channel, message_id, SEEN)
            .await
            .map_err(|e| format!("the seen mark was not removed: {e}"))?;
        Ok(())
    }

    async fn typing(&self, room: &str) -> Result<(), String> {
        self.rest.typing(id(room)?).await.map_err(|e| e.to_string())
    }

    async fn facts(&self, room: &str) -> Result<Facts, String> {
        let info = self
            .rest
            .channel(id(room)?)
            .await
            .map_err(|e| e.to_string())?;
        let kind = info.get("type").and_then(Value::as_u64);
        Ok(Facts {
            name: str_field(&info, "name").map(str::to_string),
            topic: str_field(&info, "topic")
                .filter(|t| !t.trim().is_empty())
                .map(str::to_string),
            dm: matches!(kind, Some(1 | 3)),
        })
    }
}

/// A watched channel.
#[derive(Debug, Clone, Copy)]
struct Listed {
    kind: u64,
    guild: Option<Snowflake>,
    /// Lower bound for history under a parent added on this connection, including its threads.
    added_after: Option<i64>,
}

struct Missing {
    /// Keep the original reload boundary across failed probes and unrelated reloads.
    added_after: Option<i64>,
    retry_at: Instant,
    backoff: Backoff,
}

impl Missing {
    fn new(added_after: Option<i64>) -> Self {
        let mut backoff = WATCH_BACKOFF;
        Self {
            added_after,
            retry_at: Instant::now() + backoff.next_delay(),
            backoff,
        }
    }
}

impl Listed {
    /// Forum and media channels hold no messages of their own (DISC-IN req. 7).
    fn forum(self) -> bool {
        matches!(self.kind, 15 | 16)
    }
}

/// The watch scope (DISC-IN req. 5-10).
#[derive(Default)]
struct Scope {
    listed: HashMap<Snowflake, Listed>,
    /// Still configured, temporarily inaccessible. Deliberately removed rooms never retry.
    missing: HashMap<Snowflake, Missing>,
    /// Followed thread -> its listed parent.
    threads: HashMap<Snowflake, Snowflake>,
    /// Recent lookups of unknown channels: the parent when it is a thread under a listed channel.
    lookups: VecDeque<(Snowflake, Option<Snowflake>)>,
    /// The first active-thread listing of this run is done.
    listed_once: bool,
    /// Live passes must not overtake owner messages still undiscovered by REST.
    catching_up: HashMap<Snowflake, PendingRoom>,
    revision: u64,
}

/// A pending history read survives thread discovery and is renewed by a later overflow.
#[derive(Clone, Copy)]
struct PendingRoom {
    parent: Option<Snowflake>,
    revision: u64,
    /// Until history recovers a rejected owner, newer live owners must not finish past it.
    overflowed: bool,
}

impl Scope {
    fn next_probe(&self) -> Option<(Snowflake, Instant)> {
        self.missing
            .iter()
            .map(|(id, missing)| (*id, missing.retry_at))
            .min_by_key(|(_, at)| *at)
    }

    fn fence(&mut self, room: Snowflake, parent: Option<Snowflake>) {
        self.revision = self.revision.wrapping_add(1);
        self.catching_up.insert(
            room,
            PendingRoom {
                parent,
                revision: self.revision,
                overflowed: true,
            },
        );
    }

    fn fence_scope(&mut self) {
        self.revision = self.revision.wrapping_add(1);
        let revision = self.revision;
        for (room, parent) in self
            .listed
            .iter()
            .filter(|(_, l)| !l.forum())
            .map(|(c, _)| (*c, None))
            .chain(self.threads.iter().map(|(t, p)| (*t, Some(*p))))
        {
            // A reconnect renews the read, but must not forget an earlier overflow.
            self.catching_up
                .entry(room)
                .and_modify(|pending| {
                    pending.parent = parent;
                    pending.revision = revision;
                })
                .or_insert(PendingRoom {
                    parent,
                    revision,
                    overflowed: false,
                });
        }
    }

    fn pending_rooms(&mut self) -> Vec<(Snowflake, PendingRoom)> {
        for (room, parent) in self
            .listed
            .iter()
            .filter(|(_, l)| !l.forum())
            .map(|(c, _)| (*c, None))
            .chain(self.threads.iter().map(|(t, p)| (*t, Some(*p))))
        {
            self.catching_up.entry(room).or_insert(PendingRoom {
                parent,
                revision: self.revision,
                overflowed: false,
            });
        }
        // A missing active-thread listing does not discard a pending read under a watched parent.
        // A room whose configured watch scope was removed no longer owes a read.
        self.catching_up.retain(|room, pending| {
            self.listed.get(room).is_some_and(|l| !l.forum())
                || pending.parent.is_some_and(|p| self.listed.contains_key(&p))
        });
        self.catching_up
            .iter()
            .map(|(room, pending)| (*room, *pending))
            .collect()
    }

    fn finish_read(&mut self, room: Snowflake, revision: u64) {
        if self
            .catching_up
            .get(&room)
            .is_some_and(|p| p.revision == revision)
        {
            self.catching_up.remove(&room);
        }
    }

    /// Whether the channel is in scope, and its listed parent when it is a followed thread.
    fn room(&self, channel: Snowflake) -> InScope {
        if self.listed.get(&channel).is_some_and(|l| !l.forum()) {
            return InScope::Listed;
        }
        self.threads
            .get(&channel)
            .map_or(InScope::No, |p| InScope::Thread(*p))
    }
}

/// Where a channel stands in the watch scope.
enum InScope {
    Listed,
    Thread(Snowflake),
    No,
}

enum QueueScope {
    Listed,
    Waiting,
    Removed,
}

enum HistoryError {
    Rest(RestError),
    Store(String),
    InvalidOrder,
}

impl From<RestError> for HistoryError {
    fn from(error: RestError) -> Self {
        Self::Rest(error)
    }
}

/// Maps a REST failure at start to how intake stops.
fn rest_stop(what: &str, e: &RestError) -> Stop {
    if e.status == Some(401) {
        Stop::Fatal(format!("{what}: the bot token was refused (401)"))
    } else if e
        .status
        .is_some_and(|s| s != 429 && (400..500).contains(&s))
    {
        Stop::Fatal(format!("{what}: {e}"))
    } else {
        Stop::Retry(format!("{what}: {e}"))
    }
}

/// The supervised intake task: runs while the config enables intake; fatal conditions wait for the
/// owner instead of ending the task (DISC-IN req. 1-3, 20).
pub(crate) async fn run<T: Runtime>(
    shared: Arc<Shared>,
    env: Arc<Env<T>>,
    shutdown: watch::Receiver<bool>,
) -> Result<(), String> {
    let off = |c: &Config| {
        (!c.discord.intake()).then(|| "set [discord] owner and channels to start intake".into())
    };
    let (task, stop, rx) = (Arc::clone(&shared), shutdown.clone(), env.config.clone());
    supervise(
        NAME,
        shared,
        env.config.clone(),
        shutdown,
        Arc::clone(&env.events),
        off,
        move |config: Arc<Config>| {
            let (shared, env, stop, rx) = (
                Arc::clone(&task),
                Arc::clone(&env),
                stop.clone(),
                rx.clone(),
            );
            async move {
                shared.set(|h| {
                    h.owner = config.discord.owner.map(|o| o.to_string());
                    h.watched_channels = None;
                    h.last_round_ms = None;
                    h.connected_ms = None;
                    h.caught_up = false;
                });
                let started = Intake::start(&shared, &env, &config, &stop).await;
                // This connection can outlive many unrelated config reloads.
                drop(config);
                match started {
                    Ok(intake) => intake.serve(stop, rx).await,
                    Err(stop) => stop,
                }
            }
        },
    )
    .await
}

/// One running intake.
pub(crate) struct Intake<T: Runtime> {
    /// The running `[discord]` settings; the watched channels and home change in place
    /// ([`Intake::rewatch`]), any other change restarts intake.
    settings: Mutex<DiscordSettings>,
    /// The owner's language for fixed card wording (DESIGN 12.2 A19).
    pub(super) language: crate::config::Language,
    pub(super) rest: Arc<Rest>,
    pub(super) bot: Snowflake,
    pub(super) owner: Snowflake,
    /// The owner's accounts: `owner`, then `allow`.
    pub(super) owners: Vec<Snowflake>,
    pub(super) application: Snowflake,
    /// Buttons work: the application has no interactions endpoint URL (DISC-OUT req. 68).
    pub(super) buttons: bool,
    pub(super) pipeline: Arc<Pipeline<DiscordRelay, T>>,
    pub(super) store: Store,
    pub(super) lead: Arc<Lead<T>>,
    /// The lanes, for their eval approval cards.
    pub(super) lanes: Arc<crate::lanes::Lanes<T>>,
    pub(super) jobs: crate::jobs::Jobs,
    shared: Arc<Shared>,
    gateway_url: WsUrl,
    intents: u64,
    scope: Mutex<Scope>,
    /// What the Gateway showed of live requests and threads, shared with the relay's lookup.
    threadless: Arc<Threadless>,
    /// Serializes owner admission and clearing the durable catch-up flag.
    admission: tokio::sync::Mutex<()>,
    pub(super) wake: Notify,
    started_ms: i64,
    /// When the current connection was established, for the catch-up latency.
    established: Mutex<Option<Instant>>,
    catch_up_backoff: Mutex<(Backoff, Option<Instant>)>,
    turn_running: AtomicBool,
    /// A turn ended (no continuation) since the last turn start.
    turn_ended: AtomicBool,
    typed: Mutex<Option<Instant>>,
    pub(super) cards: Cards,
    pub(super) events: Events,
    /// Voice's tap and whether the config wanted it at start.
    tap: (Option<Arc<Tap>>, bool),
    /// An aborted Gateway must not report READY or a command after its final Down.
    tap_retired: Mutex<bool>,
}

/// A task aborted when its handle is dropped.
struct AbortOnDrop<'a>(
    tokio::task::JoinHandle<()>,
    Option<(&'a Tap, &'a Mutex<bool>)>,
);

impl Drop for AbortOnDrop<'_> {
    fn drop(&mut self) {
        self.0.abort();
        // Cancelling Gateway::run bypasses its normal link-down callback.
        if let Some((tap, retired)) = self.1 {
            let mut retired = retired.lock().unwrap_or_else(PoisonError::into_inner);
            *retired = true;
            (tap.seen)(Seen::Down);
        }
    }
}

impl<T: Runtime> Intake<T> {
    fn active_tap(&self) -> Option<&Tap> {
        self.tap.0.as_deref().filter(|_| self.tap.1)
    }

    fn tap_seen(&self, seen: Seen<'_>) {
        if let Some(tap) = self.active_tap() {
            let retired = self
                .tap_retired
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if !*retired {
                (tap.seen)(seen);
            }
        }
    }
}

fn str_field<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str)
}

impl<T: Runtime> Intake<T> {
    /// Start-up checks (DISC-IN req. 1-3, 5, 11; DISC-OUT req. 85) and the first-run baseline.
    async fn start(
        shared: &Arc<Shared>,
        env: &Arc<Env<T>>,
        config: &Config,
        stop: &watch::Receiver<bool>,
    ) -> Result<Arc<Self>, Stop> {
        let settings = &config.discord;
        let owners = settings.owners();
        let owner = settings
            .owner
            .ok_or_else(|| Stop::Fatal("no owner configured".into()))?;
        let rest = (env.rest)(config).map_err(Stop::Fatal)?;
        let (bot, application, buttons) = account(&rest, &owners).await?;
        let bound = env
            .store
            .relay(RelayWrite::Bind {
                relay: NAME.into(),
                account: bot.to_string(),
                owner: owner.to_string(),
            })
            .await
            .map_err(|e| Stop::Retry(e.to_string()))?;
        if let RelayDone::Bound(Some((account, was))) = bound {
            return Err(Stop::Fatal(format!(
                "intake state belongs to bot {account} and owner {was}; `cataly discord reset` starts afresh"
            )));
        }
        let gateway_url = gateway_url(&rest, settings).await?;
        let threadless = Arc::new(Threadless::default());
        let pipeline = Arc::new(Pipeline::new(
            Arc::new(DiscordRelay {
                rest: Arc::clone(&rest),
                bot,
                owners: owners.clone(),
                checks: config.outgoing.clone(),
                follow_threads: settings.follow_threads,
                threadless: Arc::clone(&threadless),
                language: config.hub.language,
            }),
            crate::relay::pipeline::Parts {
                store: env.store.clone(),
                lead: Arc::clone(&env.lead),
                lanes: Arc::clone(&env.lanes),
                spill_dir: env.spill_dir.clone(),
                events: Arc::clone(&env.events),
                config: env.config.clone(),
                stop: stop.clone(),
            },
            shared,
        ));
        shared.set(|h| {
            h.bot = Some(bot.to_string());
            h.buttons = buttons;
            h.reason = None;
        });
        let voice = env.tap.as_ref().is_some_and(|t| (t.wanted)(config));
        let intake = Arc::new(Self {
            intents: gateway::intents(settings.follow_threads, voice),
            tap: (env.tap.clone(), voice),
            tap_retired: Mutex::new(false),
            events: Arc::clone(&env.events),
            settings: Mutex::new(settings.clone()),
            language: config.hub.language,
            rest,
            bot,
            owner,
            owners,
            application,
            buttons,
            pipeline,
            store: env.store.clone(),
            lead: Arc::clone(&env.lead),
            lanes: Arc::clone(&env.lanes),
            jobs: env.jobs.clone(),
            shared: Arc::clone(shared),
            gateway_url,
            scope: Mutex::default(),
            threadless,
            admission: tokio::sync::Mutex::new(()),
            wake: Notify::new(),
            started_ms: now_ms(),
            established: Mutex::new(None),
            catch_up_backoff: Mutex::new((CATCH_UP_BACKOFF, None)),
            turn_running: AtomicBool::new(false),
            turn_ended: AtomicBool::new(false),
            typed: Mutex::new(None),
            cards: Cards::default(),
        });
        intake.recover(&settings.channels).await?;
        if buttons {
            crate::sys::spawn_detached(register_commands(Arc::clone(&intake.rest), application));
        }
        Ok(intake)
    }

    async fn recover(self: &Arc<Self>, channels: &[Snowflake]) -> Result<(), Stop> {
        self.close_left_open().await;
        let known: HashSet<String> = self
            .store
            .read(|r| r.positions(NAME))
            .await
            .map_err(|e| Stop::Retry(e.to_string()))?
            .into_iter()
            .map(|p| p.room)
            .collect();
        for &channel in channels {
            self.watch(channel, None, known.contains(&channel.to_string()))
                .await?;
        }
        self.publish_scope();
        // A queue left from before is drained after a full catch-up read (DISC-IN req. 28).
        let waiting = self
            .store
            .read(|r| r.queue_waiting(NAME))
            .await
            .map_err(|e| Stop::Retry(e.to_string()))?;
        if waiting {
            self.flag(true).await;
        }
        Ok(())
    }

    fn scope(&self) -> MutexGuard<'_, Scope> {
        self.scope.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Clearing the flag cannot race an admission that renews a room's fence.
    async fn flag(&self, on: bool) -> bool {
        let _admission = self.admission.lock().await;
        if on {
            self.scope().fence_scope();
        } else if !self.scope().catching_up.is_empty() {
            return false;
        }
        let write = RelayWrite::Flag {
            relay: NAME.into(),
            flag: "catch_up".into(),
            on,
        };
        if let Err(e) = self.store.relay(write).await {
            log::warn("catch-up flag not recorded", &[("error", &e)]);
            return false;
        }
        true
    }

    async fn write(&self, write: RelayWrite) -> Result<RelayDone, String> {
        self.store.relay(write).await.map_err(|e| e.to_string())
    }

    /// The newest message of a channel, 0 when it has none.
    async fn newest(&self, channel: Snowflake) -> Result<i64, RestError> {
        let page = self.rest.messages(channel, None, 1).await?;
        Ok(page
            .first()
            .and_then(types::ids)
            .map_or(0, |(id, _)| id.seq()))
    }

    /// Check metadata and (unless a cursor already exists at startup) history before admitting
    /// live messages. A category is a container, not a room; never infer access to its children.
    async fn inspect(
        &self,
        channel: Snowflake,
        known: bool,
    ) -> Result<Option<(Listed, Option<i64>)>, RestError> {
        let info = self.rest.channel(channel).await?;
        let listed = Listed {
            kind: info.get("type").and_then(Value::as_u64).unwrap_or(0),
            guild: str_field(&info, "guild_id").and_then(Snowflake::parse),
            added_after: None,
        };
        let reason = if listed.kind == 4 {
            Some("a Discord category cannot receive messages; watch its individual channels")
        } else if listed.forum() && !self.settings().follow_threads {
            Some("a forum or media channel needs follow_threads enabled to receive posts")
        } else {
            None
        };
        if let Some(reason) = reason {
            log::warn(
                "Discord channel not watched",
                &[("room", &channel), ("reason", &reason)],
            );
            self.alert_held(channel, reason);
            return Ok(None);
        }
        let newest = if known || listed.forum() {
            None
        } else {
            Some(self.newest(channel).await?)
        };
        Ok(Some((listed, newest)))
    }

    /// A failed probe is local to this room: never restart a working Gateway for it.
    async fn watch(
        &self,
        channel: Snowflake,
        added_after: Option<i64>,
        known: bool,
    ) -> Result<bool, Stop> {
        let retry = self.scope().missing.get(&channel).map(|m| m.added_after);
        let added_after = retry.unwrap_or(added_after);
        let check = self.inspect(channel, known);
        let result = if retry.is_some() {
            let Ok(result) = tokio::time::timeout(LOOKUP_TIMEOUT, check).await else {
                self.postpone(channel);
                return Ok(false);
            };
            result
        } else {
            check.await
        };
        let (mut listed, newest) = match result {
            Ok(Some(found)) => found,
            Ok(None) => {
                self.scope().missing.remove(&channel);
                return Ok(false);
            }
            Err(e) if matches!(e.status, Some(403 | 404)) => {
                self.unlist(channel, &e, added_after);
                return Ok(false);
            }
            Err(e) if retry.is_some() && e.status != Some(401) => {
                self.postpone(channel);
                return Ok(false);
            }
            Err(e) => return Err(rest_stop(&format!("reading channel {channel}"), &e)),
        };
        listed.added_after = added_after;
        if let Some(newest) = newest {
            // First start takes the newest message. A missing first cursor starts at the
            // original watch boundary, not at the later instant the probe succeeded.
            let boundary =
                added_after.or_else(|| retry.map(|_| Snowflake::at_ms(self.started_ms) - 1));
            let position = boundary.map_or(newest, |at| newest.min(at));
            let room = channel.to_string();
            self.write(RelayWrite::Baseline {
                relay: NAME.into(),
                room: room.clone(),
                position,
                parent: None,
            })
            .await
            .map_err(Stop::Retry)?;
            // Baseline preserves a saved cursor. Only a deliberate re-add skips an unwatched gap.
            if added_after.is_some() {
                self.write(RelayWrite::Pass {
                    relay: NAME.into(),
                    room,
                    seq: position,
                })
                .await
                .map_err(Stop::Retry)?;
            }
        }
        let mut scope = self.scope();
        scope.missing.remove(&channel);
        scope.listed.insert(channel, listed);
        // A live pass arriving between publication and flag(true) must not skip an older request.
        if !listed.forum() && (retry.is_some() || added_after.is_some()) {
            scope.fence(channel, None);
        }
        scope.lookups.clear();
        Ok(true)
    }

    fn postpone(&self, channel: Snowflake) {
        if let Some(missing) = self.scope().missing.get_mut(&channel) {
            missing.retry_at = Instant::now() + missing.backoff.next_delay();
        }
    }

    fn publish_scope(&self) {
        let scope = self.scope();
        self.shared.set(|h| {
            h.watched_channels = Some(scope.listed.len());
            h.followed_threads = scope.threads.len();
            h.caught_up = false;
        });
    }

    pub(super) fn settings(&self) -> MutexGuard<'_, DiscordSettings> {
        self.settings.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether `new` differs from the running settings in the watched channels and home only.
    fn rooms_only(&self, new: &DiscordSettings) -> bool {
        let now = self.settings();
        if *now == *new {
            return true;
        }
        let mut same = new.clone();
        same.channels.clone_from(&now.channels);
        same.home = now.home;
        same == *now
    }

    /// Applies a new list of watched channels on the running connection (the ops
    /// panel's picker or `config reload`). An added channel is checked like a listed one at start
    /// and read from the moment the config was applied (or its newest message, if older), so a
    /// message sent while this runs is caught up; its threads are followed from the next listing,
    /// which the catch-up read starts. A removed channel leaves scope at once with its threads,
    /// so its queued messages are dropped. One the bot cannot read leaves scope alone.
    async fn rewatch(&self, new: &DiscordSettings, applied_ms: i64) -> Result<(), Stop> {
        let unchanged = {
            let now = self.settings();
            now.channels == new.channels && now.home == new.home
        };
        {
            let mut scope = self.scope();
            if unchanged && scope.listed.len() == new.channels.len() {
                return Ok(());
            }
            scope.listed.retain(|c, _| new.channels.contains(c));
            scope.missing.retain(|c, _| new.channels.contains(c));
            scope
                .threads
                .retain(|_, parent| new.channels.contains(parent));
            scope.lookups.clear();
        }
        let applied = Snowflake::at_ms(applied_ms) - 1;
        let mut added = 0;
        for &channel in &new.channels {
            if self.scope().listed.contains_key(&channel) {
                continue;
            }
            let since = (!self.settings().channels.contains(&channel)).then_some(applied);
            if self.watch(channel, since, false).await? {
                added += 1;
            }
        }
        {
            let mut settings = self.settings();
            settings.channels.clone_from(&new.channels);
            settings.home = new.home;
        }
        self.publish_scope();
        log::info(
            "Discord watched channels changed",
            &[("channels", &new.channels.len()), ("added", &added)],
        );
        self.flag(true).await;
        self.wake.notify_one();
        Ok(())
    }

    /// Check at most one missing channel per round, even with no scheduled jobs or reconnects.
    async fn retry_watch(&self) -> Result<(), Stop> {
        let next = self.scope().next_probe();
        let Some((channel, at)) = next else {
            return Ok(());
        };
        if at > Instant::now()
            || !self
                .jobs
                .ctx()
                .config
                .borrow()
                .discord
                .channels
                .contains(&channel)
        {
            return Ok(());
        }
        if self.watch(channel, None, false).await? {
            log::info("Discord channel back in scope", &[("room", &channel)]);
            self.publish_scope();
            self.flag(true).await;
        }
        Ok(())
    }

    /// Runs the connection and the handling round until something ends them.
    async fn serve(
        self: Arc<Self>,
        mut shutdown: watch::Receiver<bool>,
        mut config: watch::Receiver<Arc<Config>>,
    ) -> Stop {
        let _cards = self.cards.running();
        let _notices = self.pipeline.promise_notices();
        let mut presence = (self.settings().presence == crate::config::Presence::Auto)
            .then(|| Presence::new(self.lead.state(), config.borrow().hub.language));
        let gateway = Gateway {
            url: self.gateway_url.clone(),
            token: self.rest.token().to_string(),
            intents: self.intents,
            ops: self.active_tap().map(|t| Arc::clone(&t.ops)),
            presence: presence.as_ref().map(Presence::follow),
            presence_gap: gateway::PRESENCE_GAP,
        };
        let (fatal_tx, mut fatal_rx) = tokio::sync::oneshot::channel();
        self.shared.set(|h| h.state = "connecting".into());
        // The connection ends with this run, so a restarted intake never meets an old one.
        let _connection = {
            let me = Arc::clone(&self);
            let stop = shutdown.clone();
            AbortOnDrop(
                crate::sys::spawn(async move {
                    let end = gateway.run(&me, stop).await;
                    let _ = fatal_tx.send(end);
                }),
                self.active_tap().map(|tap| (tap, &self.tap_retired)),
            )
        };
        let mut events = self.lead.follow();
        loop {
            if let Err(stop) = self.round().await {
                return stop;
            }
            let mut tick = if self.busy().await { TICK } else { IDLE_TICK };
            if let Some((_, at)) = self.scope().next_probe() {
                tick = tick.min(at.saturating_duration_since(Instant::now()));
            }
            self.shared.set(|h| h.last_round_ms = Some(now_ms()));
            // The next typing renewal is waited for itself, not found by the next tick. A renewal
            // still due after the round found no room to show in: the tick looks again.
            let tick = match self.typing_wait() {
                Some(wait) if !wait.is_zero() => wait.min(tick),
                _ => tick,
            };
            // The newest state is published at once; the Gateway paces what it shows.
            if let Some(p) = presence.as_mut() {
                let lang = config.borrow().hub.language;
                p.show(self.lead.state(), lang);
            }
            // The stop first: a wake-up ready beside it starts no new round.
            tokio::select! {
                biased;
                _ = shutdown.changed() => return Stop::Shutdown,
                _ = config.changed() => {
                    let config = Arc::clone(&config.borrow_and_update());
                    let voice = self.tap.0.as_ref().is_some_and(|t| (t.wanted)(&config));
                    if voice != self.tap.1 || !self.rooms_only(&config.discord) {
                        return Stop::Again;
                    }
                    if let Err(stop) = self.rewatch(&config.discord, config.applied_ms).await {
                        return stop;
                    }
                }
                () = self.wake.notified() => {}
                () = self.shared.answer_wake.notified() => {}
                () = self.lanes.approvals.notified() => {}
                () = self.lanes.answered.notified() => {}
                event = events.recv() => match event {
                    Ok(event) => self.on_event(&event).await,
                    // Events were missed, a turn's end among them perhaps: the session says
                    // whether a turn runs.
                    Err(broadcast::error::RecvError::Lagged(_)) => self.turn_running.store(
                        self.lead
                            .snapshot()
                            .is_some_and(|s| s.status == Status::Working),
                        Ordering::Release,
                    ),
                    Err(broadcast::error::RecvError::Closed) => events = self.lead.follow(),
                },
                () = tokio::time::sleep(tick) => {}
                end = &mut fatal_rx => {
                    return match end {
                        Ok(Some(reason)) => Stop::Fatal(reason),
                        _ => Stop::Shutdown,
                    };
                }
                () = self.shared.kick.notified() => return Stop::Again,
            }
        }
    }

    /// Whether the round should come back soon: queue, answers, typing or catch-up work is open.
    /// A turn past [`TYPING_MAX`] shows no typing, so it alone keeps no fast round.
    async fn busy(&self) -> bool {
        self.typing_wait().is_some()
            || self
                .store
                .read(|r| {
                    Ok(r.queue_waiting(NAME)?
                        || !r.answers_open(NAME)?.is_empty()
                        // A replay can leave the arrival queue before its final text
                        // or idle readback is visible. Keep polling those replies too.
                        || !r.work_answers_open(NAME)?.is_empty()
                        || !r.controls_posting(NAME)?.is_empty()
                        || r.flag(NAME, "catch_up")?)
                })
                .await
                .unwrap_or(true)
    }

    async fn on_event(self: &Arc<Self>, event: &SessionEvent) {
        match event {
            SessionEvent::TurnStarted => {
                self.turn_running.store(true, Ordering::Release);
                self.turn_ended.store(false, Ordering::Release);
                self.typing().await;
            }
            event if event.ends_turn() => {
                self.turn_running.store(false, Ordering::Release);
                self.turn_ended.store(true, Ordering::Release);
                *self.typed.lock().unwrap_or_else(PoisonError::into_inner) = None;
                self.wake.notify_one();
            }
            // The session failed or stopped: no turn runs any more, so typing stops with it.
            SessionEvent::Fault { .. } | SessionEvent::Stopped { .. } => {
                self.turn_running.store(false, Ordering::Release);
                *self.typed.lock().unwrap_or_else(PoisonError::into_inner) = None;
                self.wake.notify_one();
            }
            SessionEvent::DialogOpened { .. } | SessionEvent::DialogClosed { .. } => {
                self.wake.notify_one();
            }
            _ => {}
        }
    }

    /// The handling round: catch-up when owed, the queue, answers, questions, typing.
    async fn round(self: &Arc<Self>) -> Result<(), Stop> {
        self.retry_watch().await?;
        if self
            .store
            .read(|r| r.flag(NAME, "catch_up"))
            .await
            .unwrap_or(false)
        {
            self.catch_up().await?;
        }
        if let Err(e) = self.drain().await {
            log::warn("Discord queue not drained", &[("error", &e)]);
        }
        self.pipeline.lead_answers(&self.shared).await;
        let turn_over =
            !self.turn_running.load(Ordering::Acquire) && self.turn_ended.load(Ordering::Acquire);
        if let Err(e) = self.pipeline.answers(turn_over).await {
            log::warn("Discord answers not posted", &[("error", &e)]);
        }
        self.sync_cards().await;
        self.typing().await;
        Ok(())
    }

    /// How long until typing shows again: `None` when no turn runs or the turn is past
    /// [`TYPING_MAX`].
    fn typing_wait(&self) -> Option<Duration> {
        typing_wait(
            Instant::now(),
            self.turn_running.load(Ordering::Acquire),
            self.lead.turn_started(),
            *self.typed.lock().unwrap_or_else(PoisonError::into_inner),
        )
    }

    /// Renews the typing indicator while a lead turn runs (DESIGN 12.2 C4), for at most
    /// [`TYPING_MAX`] of one turn.
    async fn typing(self: &Arc<Self>) {
        if self.typing_wait() != Some(Duration::ZERO) {
            return;
        }
        let Some((room, message)) = self.pipeline.core.typing_room().await else {
            return;
        };
        // A pending lookup wakes the handling round as soon as its destination is known.
        let Some(room) = self.typing_target(room, message) else {
            return;
        };
        *self.typed.lock().unwrap_or_else(PoisonError::into_inner) = Some(Instant::now());
        if let Err(e) = self.pipeline.relay.typing(&room).await {
            log::debug("typing not shown", &[("error", &e)]);
        }
    }

    /// Where typing shows for the request `message` in `room`: where its answer would go now
    /// (DISC-OUT req. 25). Only a followed thread with the request's ID (a thread started from a
    /// message takes its ID) needs the answer's own lookup, shared with posting and run off the
    /// handling round; `None` while it runs or after it failed (a later round looks again).
    fn typing_target(self: &Arc<Self>, room: String, message: String) -> Option<String> {
        let followed = Snowflake::parse(&message).is_some_and(|m| {
            self.scope()
                .threads
                .get(&m)
                .is_some_and(|p| Some(*p) == Snowflake::parse(&room))
        });
        if !followed {
            return Some(room);
        }
        if let Some(known) = self.pipeline.core.known_answer_room(&room, &message) {
            return Some(known);
        }
        let intake = Arc::clone(self);
        crate::sys::spawn_detached(async move {
            // A failure is logged and counted by the pipeline; only success wakes immediately.
            if intake
                .pipeline
                .core
                .answer_room(&room, &message)
                .await
                .is_ok()
            {
                intake.wake.notify_one();
            }
        });
        None
    }

    /// Lists active threads and follows those under listed channels (DISC-IN req. 8).
    async fn refresh_threads(&self) -> Result<(), RestError> {
        if !self.settings().follow_threads {
            return Ok(());
        }
        let guilds: HashSet<Snowflake> = self
            .scope()
            .listed
            .values()
            .filter_map(|l| l.guild)
            .collect();
        let mut found: Vec<(Snowflake, Snowflake)> = Vec::new();
        for guild in guilds {
            let v = self.rest.active_threads(guild).await?;
            for t in v
                .get("threads")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let archived = t
                    .get("thread_metadata")
                    .and_then(|m| m.get("archived"))
                    .and_then(Value::as_bool)
                    == Some(true);
                if let (Some(id), Some(parent)) = (
                    str_field(t, "id").and_then(Snowflake::parse),
                    str_field(t, "parent_id").and_then(Snowflake::parse),
                ) && !archived
                    && self.scope().listed.contains_key(&parent)
                {
                    found.push((id, parent));
                }
            }
        }
        if found.len() > THREADS_MAX {
            log::warn(
                "too many active threads; following held this round",
                &[("threads", &found.len())],
            );
            self.shared.set(|h| {
                h.last_error = Some(format!(
                    "{} active threads exceed 128: only listed channels are read",
                    found.len()
                ));
            });
            self.scope().threads.clear();
            return Ok(());
        }
        let first = !self.scope().listed_once;
        let known: HashSet<String> = self.store.read(|r| r.positions(NAME)).await.map_or_else(
            |_| HashSet::new(),
            |p| p.into_iter().map(|p| p.room).collect(),
        );
        let mut threads = HashMap::with_capacity(found.len());
        for (thread, parent) in found {
            let since = {
                let scope = self.scope();
                if scope.listed.contains_key(&thread) {
                    continue;
                }
                scope.listed.get(&parent).and_then(|p| p.added_after)
            };
            let room = thread.to_string();
            if !known.contains(&room) {
                let position = if let Some(after) = since {
                    thread.seq().max(after)
                } else if first {
                    match self.newest(thread).await {
                        Ok(newest) => newest,
                        // An archived or deleted sibling must not wedge every room's catch-up.
                        Err(e) if matches!(e.status, Some(403 | 404)) => continue,
                        Err(e) => return Err(e),
                    }
                } else {
                    thread.seq().max(Snowflake::at_ms(self.started_ms))
                };
                let _ = self
                    .write(RelayWrite::Baseline {
                        relay: NAME.into(),
                        room,
                        position,
                        parent: Some(parent.to_string()),
                    })
                    .await;
            }
            threads.insert(thread, parent);
        }
        let mut scope = self.scope();
        scope.threads = threads;
        scope.listed_once = true;
        let count = scope.threads.len();
        drop(scope);
        self.shared.set(|h| h.followed_threads = count);
        Ok(())
    }

    /// The catch-up read of every room in scope, one at a time (DISC-IN req. 23, 31-34, 62).
    async fn catch_up(self: &Arc<Self>) -> Result<(), Stop> {
        {
            let backoff = self
                .catch_up_backoff
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if backoff.1.is_some_and(|at| Instant::now() < at) {
                return Ok(());
            }
        }
        let result = async {
            self.refresh_threads().await?;
            let rooms = self.scope().pending_rooms();
            for (room, pending) in rooms {
                match self.read_room(room, pending.parent).await {
                    Ok(true) => self.scope().finish_read(room, pending.revision),
                    Ok(false) => {} // Full: keep its fence and continue with the other rooms.
                    Err(HistoryError::Rest(e)) if matches!(e.status, Some(403 | 404)) => {
                        // An unreadable room leaves scope; it no longer owes a history read.
                        if pending.parent.is_some() {
                            self.scope().threads.remove(&room);
                        } else {
                            self.unlist(room, &e, None);
                        }
                        self.scope().catching_up.remove(&room);
                    }
                    Err(e) => return Err(e),
                }
            }
            Ok::<bool, HistoryError>(self.flag(false).await)
        }
        .await;
        match result {
            Ok(true) => {
                *self
                    .catch_up_backoff
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = (CATCH_UP_BACKOFF, None);
                if let Some(at) = self
                    .established
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()
                {
                    self.shared.catch_up_latency.record(at.elapsed());
                }
                self.shared.set(|h| h.caught_up = true);
            }
            Err(HistoryError::InvalidOrder) => {
                return Err(Stop::Fatal(
                    "catch-up read: a history page was not strictly older than the previous one"
                        .into(),
                ));
            }
            Err(HistoryError::Rest(e)) if e.status == Some(401) => {
                self.shared.set(|h| {
                    h.last_error = Some(format!("catch-up read: the token was refused ({e})"));
                });
                self.shared.kick.notify_one();
            }
            Ok(false) => self.retry_catch_up("catch-up remains owed"),
            Err(HistoryError::Rest(e)) => self.retry_catch_up(&e.to_string()),
            Err(HistoryError::Store(e)) => self.retry_catch_up(&e),
        }
        Ok(())
    }

    fn retry_catch_up(&self, error: &str) {
        let mut backoff = self
            .catch_up_backoff
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let wait = backoff.0.next_delay();
        backoff.1 = Some(Instant::now() + wait);
        drop(backoff);
        log::info(
            "catch-up read retried later",
            &[("error", &error), ("after_s", &wait.as_secs())],
        );
        self.shared
            .set(|h| h.last_error = Some(format!("catch-up read: {error}")));
    }

    /// Reads one room forward; false means admission stopped before its history was consumed.
    async fn read_room(
        &self,
        room: Snowflake,
        parent: Option<Snowflake>,
    ) -> Result<bool, HistoryError> {
        let positions = self
            .store
            .read(|r| r.positions(NAME))
            .await
            .unwrap_or_default();
        let Some(pos) = positions.iter().find(|p| p.room == room.to_string()) else {
            let position = self.newest(room).await?;
            let _ = self
                .write(RelayWrite::Baseline {
                    relay: NAME.into(),
                    room: room.to_string(),
                    position,
                    parent: parent.map(|p| p.to_string()),
                })
                .await;
            return Ok(true);
        };
        if pos.held.is_some() {
            return Ok(true);
        }
        // A thread can have a saved cursor from before its parent was deliberately unwatched.
        // Persist that boundary too, so restarting does not read the intervening messages.
        let position = parent
            .and_then(|p| self.scope().listed.get(&p).and_then(|l| l.added_after))
            .map_or(pos.position, |after| pos.position.max(after));
        if position > pos.position {
            self.write(RelayWrite::Pass {
                relay: NAME.into(),
                room: pos.room.clone(),
                seq: position,
            })
            .await
            .map_err(HistoryError::Store)?;
        }
        let mut gathered: Vec<Value> = Vec::new();
        let mut before: Option<Snowflake> = None;
        let mut pages = 0;
        loop {
            let page = self.rest.messages(room, before, 100).await?;
            let len = page.len();
            let mut reached = false;
            let mut oldest: Option<Snowflake> = None;
            for m in page {
                let Some((id, _)) = types::ids(&m) else {
                    continue;
                };
                if before.is_some_and(|b| id >= b) || oldest.is_some_and(|o| id >= o) {
                    return Err(HistoryError::InvalidOrder);
                }
                oldest = Some(id);
                if id.seq() <= position {
                    reached = true;
                } else {
                    gathered.push(m);
                }
            }
            pages += 1;
            if reached || len < 100 {
                break;
            }
            if pages >= PAGES_MAX {
                let reason = "over 10 000 unread messages; the owner may rebaseline it".to_string();
                let _ = self
                    .write(RelayWrite::Hold {
                        relay: NAME.into(),
                        room: room.to_string(),
                        reason: reason.clone(),
                    })
                    .await;
                self.alert_held(room, &reason);
                return Ok(true);
            }
            before = oldest;
        }
        gathered.reverse();
        for m in gathered {
            if !self.take(&m, room, parent, None).await {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn alert_held(&self, room: Snowflake, reason: &str) {
        (self.events)(
            Emit::new(EventKind::RelayHeld, Severity::Warning, true, NAME)
                .with("relay", NAME)
                .with("room", room)
                .with("reason", reason),
        );
    }

    /// A watched channel the bot cannot read leaves scope alone, with its threads and one notice;
    /// the other channels go on. Keep its position and any queued requests until it returns.
    fn unlist(&self, channel: Snowflake, e: &RestError, added_after: Option<i64>) {
        {
            let mut scope = self.scope();
            if let Some(missing) = scope.missing.get_mut(&channel) {
                missing.retry_at = Instant::now() + missing.backoff.next_delay();
                return;
            }
            let previous = scope.listed.remove(&channel);
            scope.threads.retain(|_, parent| *parent != channel);
            let since = previous.and_then(|l| l.added_after).or(added_after);
            scope.missing.insert(channel, Missing::new(since));
        }
        self.publish_scope();
        self.tap_seen(Seen::Unlisted(channel));
        let need = e
            .missing_permission()
            .unwrap_or("View Channel and Read Message History");
        let reason = format!(
            "the bot cannot read channel {channel} ({e}): it needs {need} there; the other \
             channels are read as before"
        );
        log::warn(
            "Discord channel left intake",
            &[("room", &channel), ("reason", &reason)],
        );
        self.alert_held(channel, &reason);
    }

    /// Queues an owner message or passes anything else (DISC-IN req. 12-14, 22, 24). `read_at` is a
    /// live message's frame read time, `None` for one found by a catch-up read. A queued message
    /// wakes the round from the pipeline ([`Core::arrive`](crate::relay::pipeline::Core::arrive)).
    /// False stops history on an owner message that could not be queued; later passes must not
    /// overtake it.
    async fn take(
        &self,
        raw: &Value,
        room: Snowflake,
        parent: Option<Snowflake>,
        read_at: Option<Instant>,
    ) -> bool {
        let Some((message, _)) = types::ids(raw) else {
            return true;
        };
        let mut gate = types::gate(raw, &self.owners);
        // Voice follows `owner` alone: its route binds one user.
        if gate == Gate::Owner
            && let Some(tap) = &self.tap.0
            && types::gate(raw, &[self.owner]) == Gate::Owner
            && let Some(mut command) = types::voice_command(raw, self.owner, read_at.is_some())
        {
            let retired = self
                .tap_retired
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let listed = command.action.is_some()
                && !*retired
                && parent.is_none()
                && self.tap.1
                && self.rooms_only(&self.jobs.ctx().config.borrow().discord)
                && self
                    .scope()
                    .listed
                    .get(&room)
                    .is_some_and(|l| l.kind == 0 && l.guild == command.guild);
            if !listed {
                command.action = None;
            }
            if (tap.command)(command) {
                gate = Gate::Pass;
            }
        }
        match gate {
            Gate::Pass => {
                if read_at.is_some() && self.scope().catching_up.contains_key(&room) {
                    return true;
                }
                let pass = RelayWrite::Pass {
                    relay: NAME.into(),
                    room: room.to_string(),
                    seq: message.seq(),
                };
                if read_at.is_some() {
                    // Live, and nothing waits on it: the position is queued in order behind the
                    // writes before it, and the Gateway's read loop does not wait for its commit.
                    let _ = self.store.relay_queued(pass).await;
                } else {
                    let _ = self.write(pass).await;
                }
            }
            Gate::NoContent => {
                let reason = "an owner message arrived without text: enable Message Content Intent"
                    .to_string();
                let _ = self
                    .write(RelayWrite::Hold {
                        relay: NAME.into(),
                        room: room.to_string(),
                        reason: reason.clone(),
                    })
                    .await;
                self.alert_held(room, &reason);
            }
            Gate::Owner => {
                let admission = self.admission.lock().await;
                if read_at.is_some() {
                    let mut scope = self.scope();
                    if scope.catching_up.get(&room).is_some_and(|p| p.overflowed) {
                        // Leave this owner to history, even after capacity returns. Renew the
                        // fence because an in-flight history snapshot may not include it yet.
                        scope.fence(room, parent);
                        return false;
                    }
                }
                let arrival = Arrival {
                    room: room.to_string(),
                    message: message.to_string(),
                    seq: message.seq(),
                    parent: parent.map(|p| p.to_string()),
                    raw: raw.to_string(),
                };
                match self
                    .pipeline
                    .core
                    .arrive(arrival, read_at, &self.wake)
                    .await
                {
                    Ok(Arrived::Full) => {
                        // Renew even an existing fence: an in-progress read cannot finish it.
                        self.scope().fence(room, parent);
                        return false;
                    }
                    Err(e) => {
                        drop(admission);
                        log::warn("owner message not queued", &[("error", &e)]);
                        self.flag(true).await;
                        return false;
                    }
                    Ok(_) => {}
                }
            }
        }
        true
    }

    /// A live message (DISC-IN req. 22): scope, gate, then the durable queue, which the hand-off
    /// may overlap (decision 15, [`Core::arrive`](crate::relay::pipeline::Core::arrive)).
    async fn arrive(&self, raw: Value, read_at: Instant) {
        let Some((message, channel)) = types::ids(&raw) else {
            return;
        };
        let room = self.scope().room(channel);
        let parent = match room {
            InScope::Listed => None,
            InScope::Thread(parent) => Some(parent),
            InScope::No => match self.adopt(channel, &raw).await {
                Some(parent) => Some(parent),
                None => return,
            },
        };
        // Its own MESSAGE_CREATE: any thread started from it is shown from here on.
        if parent.is_none() && types::gate(&raw, &self.owners) == Gate::Owner {
            self.threadless.request(message);
        }
        self.take(&raw, channel, parent, Some(read_at)).await;
        self.shared.set(|h| h.last_event_ms = Some(now_ms()));
    }

    /// An owner message from an unknown channel: one bounded lookup; a thread under a listed parent
    /// is adopted (DISC-IN req. 10). Results are cached for 256 channels.
    async fn adopt(&self, channel: Snowflake, raw: &Value) -> Option<Snowflake> {
        if !self.settings().follow_threads || types::gate(raw, &self.owners) != Gate::Owner {
            return None;
        }
        let cached = {
            let mut scope = self.scope();
            let hit = scope.lookups.iter().position(|(c, _)| *c == channel);
            hit.and_then(|i| scope.lookups.remove(i))
                .inspect(|e| scope.lookups.push_back(*e))
        };
        let parent = if let Some((_, parent)) = cached {
            parent
        } else {
            let parent = match tokio::time::timeout(LOOKUP_TIMEOUT, self.rest.channel(channel))
                .await
            {
                Ok(Ok(info)) => {
                    let thread = matches!(info.get("type").and_then(Value::as_u64), Some(10..=12));
                    str_field(&info, "parent_id")
                        .and_then(Snowflake::parse)
                        .filter(|p| thread && self.scope().listed.contains_key(p))
                }
                Ok(Err(e)) if e.closed() => None,
                // A timeout or transient failure says nothing about the channel's parent.
                _ => return None,
            };
            let mut scope = self.scope();
            if scope.lookups.len() >= LOOKUPS_MAX {
                scope.lookups.pop_front();
            }
            scope.lookups.push_back((channel, parent));
            parent
        }?;
        let mark = channel.seq().max(Snowflake::at_ms(self.started_ms));
        let message = types::ids(raw).map_or(i64::MAX, |(m, _)| m.seq());
        let _ = self
            .write(RelayWrite::Baseline {
                relay: NAME.into(),
                room: channel.to_string(),
                position: mark.min(message - 1),
                parent: Some(parent.to_string()),
            })
            .await;
        self.scope().threads.insert(channel, parent);
        Some(parent)
    }

    /// Thread changes (DISC-IN req. 9): a new thread under a listed parent is followed from its
    /// start; an archived or deleted one is no longer followed (its queue still drains).
    async fn thread_changed(&self, kind: &str, data: &Value) {
        if !self.settings().follow_threads {
            return;
        }
        let Some(thread) = str_field(data, "id").and_then(Snowflake::parse) else {
            return;
        };
        let parent = str_field(data, "parent_id").and_then(Snowflake::parse);
        let archived = data
            .get("thread_metadata")
            .and_then(|m| m.get("archived"))
            .and_then(Value::as_bool)
            == Some(true);
        if kind == "THREAD_DELETE" || archived {
            self.scope().threads.remove(&thread);
            return;
        }
        let Some(parent) = parent.filter(|p| self.scope().listed.contains_key(p)) else {
            return;
        };
        if self.scope().threads.insert(thread, parent).is_none() {
            let _ = self
                .write(RelayWrite::Baseline {
                    relay: NAME.into(),
                    room: thread.to_string(),
                    position: thread.seq().max(Snowflake::at_ms(self.started_ms)),
                    parent: Some(parent.to_string()),
                })
                .await;
        }
    }

    /// Hands queued messages on, lowest first per room (DISC-IN req. 26-27, 40, 43, 49).
    async fn drain(self: &Arc<Self>) -> Result<(), String> {
        let me = Arc::clone(self);
        self.pipeline
            .core
            .drain(move |row| {
                let me = Arc::clone(&me);
                async move {
                    match me.queue_scope(&row) {
                        QueueScope::Listed => me.handle(&row).await,
                        QueueScope::Waiting => Ok(Step::Deferred),
                        QueueScope::Removed => {
                            log::info("queued message left scope; dropped", &[("room", &row.room)]);
                            me.pipeline
                                .core
                                .finish(&row.room, &row.message, None)
                                .await?;
                            Ok(Step::Done)
                        }
                    }
                }
            })
            .await
    }

    /// Whether the row's channel, or a thread's parent, is listed on this connection and watched by
    /// the config in force. A channel the owner dropped is out once that config is applied, when
    /// the picker reports the change, not only once [`Self::rewatch`] has followed it.
    fn queue_scope(&self, row: &QueueRow) -> QueueScope {
        let config = self.jobs.ctx().config.borrow();
        let scope = self.scope();
        let mut state = QueueScope::Removed;
        for id in [Some(row.room.as_str()), row.parent.as_deref()]
            .into_iter()
            .flatten()
            .filter_map(Snowflake::parse)
        {
            if config.discord.channels.contains(&id) {
                if scope.listed.contains_key(&id) {
                    return QueueScope::Listed;
                }
                state = QueueScope::Waiting;
            }
        }
        state
    }

    pub(super) fn watches_command_room(&self, channel: Snowflake, thread_only: bool) -> bool {
        let room = {
            let scope = self.scope();
            match scope.room(channel) {
                InScope::Listed
                    if !thread_only
                        || scope
                            .listed
                            .get(&channel)
                            .is_some_and(|listed| matches!(listed.kind, 10..=12)) =>
                {
                    Some(channel)
                }
                InScope::Thread(parent) => Some(parent),
                _ => None,
            }
        };
        room.is_some_and(|channel| {
            self.jobs
                .ctx()
                .config
                .borrow()
                .discord
                .channels
                .contains(&channel)
        })
    }

    async fn command_interaction(&self, interaction: CommandInteraction, read_at: Instant) {
        enum Action {
            Superkit(Command),
            Resume(String, Arc<Snapshot>),
            Refuse(String),
        }
        if !self.buttons || interaction.application != self.application {
            return;
        }
        let channel = interaction.channel;
        let owner =
            interaction.user.is_some_and(|u| self.owners.contains(&u)) && !interaction.user_is_bot;
        let message = interaction.id.to_string();
        let room = channel.to_string();
        let sent_ms = interaction.id.sent_ms();
        let deadline = tokio::time::Instant::from_std(read_at) + CALLBACK_BUDGET;
        let action = match interaction.command {
            NativeCommand::Superkit(command) => Action::Superkit(if !owner {
                Command::OwnerOnly
            } else if !self.watches_command_room(channel, false) {
                Command::OutsideWatch
            } else {
                command
            }),
            NativeCommand::WorkResume if !owner => {
                Action::Refuse("Only the owner can resume a work goal.".into())
            }
            NativeCommand::WorkResume if !self.watches_command_room(channel, true) => {
                Action::Refuse("Run /work-resume in the watched Discord work thread.".into())
            }
            NativeCommand::WorkResume if !crate::relay::stop::fresh(Some(sent_ms), now_ms()) => {
                Action::Refuse("That /work-resume command is no longer fresh.".into())
            }
            NativeCommand::WorkResume => {
                match self.lanes.paused_thread_target(&room, sent_ms).await {
                    Ok((key, selected)) => Action::Resume(key, selected),
                    Err(why) => Action::Refuse(why),
                }
            }
        };
        let deferred = matches!(
            action,
            Action::Superkit(Command::Set(_)) | Action::Resume(..)
        );
        let outcome = async {
            if deferred {
                // Mutate only after Discord takes the interaction. Discord rejects a second
                // callback for that interaction, even across reconnects or hub restarts.
                self.rest
                    .callback_until(
                        &message,
                        &interaction.token,
                        json!({"type": 5, "data": {"flags": 64}}),
                        deadline,
                    )
                    .await?;
            }
            let reply = match action {
                Action::Superkit(command) => {
                    self.pipeline
                        .core
                        .superkit_reply(command, &room, &message, sent_ms)
                        .await
                }
                Action::Resume(key, selected) if self.watches_command_room(channel, true) => {
                    match self.lanes.resume_paused_thread(&room, &key, &selected).await {
                        Ok(()) => "The Tern goal resumed.".into(),
                        Err(why) => format!("The Tern goal was not confirmed resumed: {why}"),
                    }
                }
                Action::Resume(..) => "The Discord work thread is no longer watched.".into(),
                Action::Refuse(why) => why,
            };
            if deferred {
                self.rest
                    .edit_original(
                        self.application,
                        &interaction.token,
                        json!({"content": crate::sys::secrets::mask(&reply)}),
                    )
                    .await
            } else {
                self.rest
                    .callback_until(
                        &message,
                        &interaction.token,
                        json!({"type": 4, "data": {"content": crate::sys::secrets::mask(&reply), "flags": 64}}),
                        deadline,
                    )
                    .await
            }
        }
        .await;
        if let Err(e) = outcome {
            log::warn("Discord command response failed", &[("error", &e)]);
        }
    }

    async fn handle(self: &Arc<Self>, row: &QueueRow) -> Result<Step, String> {
        let (inbound, read_at) = match self.pipeline.prepare_inbound(row).await? {
            std::ops::ControlFlow::Break(step) => return Ok(step),
            std::ops::ControlFlow::Continue(ready) => ready,
        };
        // An answer to an open question goes there first (DISC-IN req. 40; DISC-OUT req. 71).
        if self.answer_by_text(row, &inbound).await {
            self.pipeline.core.taken(row).await?;
            return Ok(Step::Done);
        }
        let previous = self
            .store
            .read(|r| r.meta("owner_last_ms"))
            .await
            .ok()
            .flatten()
            .and_then(|v| v.parse::<i64>().ok());
        let away = crate::jobs::duration_ms(self.settings().away);
        // A stop word is no return: it would wake Cataly with a digest right after stopping it.
        let stop_word = self.pipeline.core.stop_word(&inbound);
        // A configured work session can claim any snowflake. Only Discord's watch
        // scope can attest that it really names a thread, including a listed one.
        let source =
            if Snowflake::parse(&row.room).is_some_and(|c| self.watches_command_room(c, true)) {
                HandoffSource::Thread
            } else {
                HandoffSource::Room
            };
        let step = self
            .pipeline
            .core
            .hand_off(row, &inbound, read_at, source)
            .await;
        if let Some(previous) = previous
            && !stop_word
            && now_ms() - previous >= away
        {
            self.digest(previous);
        }
        step
    }
}

/// Registration must not hold up ordinary Gateway intake.
async fn register_commands(rest: Arc<Rest>, application: Snowflake) {
    let superkit = "superkit";
    let work_resume = "work-resume";
    for (name, command) in [
        (
            superkit,
            json!({
                "type": 1,
                "name": superkit,
                "description": "Change Superkit for new Cataly-hosted sessions",
                "contexts": [0, 1],
                "options": [{
                    "type": 3,
                    "name": "setting",
                    "description": "Turn Superkit on or off",
                    "choices": [{"name": "on", "value": "on"}, {"name": "off", "value": "off"}]
                }]
            }),
        ),
        (
            work_resume,
            json!({
                "type": 1,
                "name": work_resume,
                "description": "Resume the paused Tern goal in this work thread",
                "contexts": [0]
            }),
        ),
    ] {
        match tokio::time::timeout(
            Duration::from_secs(5),
            rest.register_command(application, command),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => log::warn(
                "Discord command not registered",
                &[("command", &name), ("error", &e)],
            ),
            Err(_) => log::warn(
                "Discord command registration timed out",
                &[("command", &name)],
            ),
        }
    }
}

async fn gateway_url(rest: &Rest, settings: &DiscordSettings) -> Result<WsUrl, Stop> {
    if settings.api_base.is_none() {
        return WsUrl::parse("wss://gateway.discord.gg").map_err(Stop::Fatal);
    }
    let url = rest
        .gateway_url()
        .await
        .map_err(|e| rest_stop("reading the Gateway URL", &e))?;
    WsUrl::parse(&url).map_err(Stop::Fatal)
}

/// The bot account and application checks (DISC-IN req. 1-2; DISC-OUT req. 68): the bot ID, the
/// application ID, and whether buttons arrive over the Gateway.
async fn account(rest: &Rest, owners: &[Snowflake]) -> Result<(Snowflake, Snowflake, bool), Stop> {
    let me = rest
        .me()
        .await
        .map_err(|e| rest_stop("reading the bot account", &e))?;
    let bot = str_field(&me, "id")
        .and_then(Snowflake::parse)
        .ok_or_else(|| Stop::Retry("Discord named no bot ID".into()))?;
    if me.get("bot").and_then(Value::as_bool) != Some(true) {
        return Err(Stop::Fatal("the token is not a bot account".into()));
    }
    if owners.contains(&bot) {
        return Err(Stop::Fatal("the configured owner is the bot itself".into()));
    }
    let app = rest
        .application()
        .await
        .map_err(|e| rest_stop("reading the application", &e))?;
    let flags = app.get("flags").and_then(Value::as_u64).unwrap_or(0);
    if flags & ((1 << 18) | (1 << 19)) == 0 {
        return Err(Stop::Fatal(
            "enable Message Content Intent for the bot in the Discord Developer Portal".into(),
        ));
    }
    let application = str_field(&app, "id")
        .and_then(Snowflake::parse)
        .unwrap_or(bot);
    let buttons = str_field(&app, "interactions_endpoint_url").is_none_or(str::is_empty);
    Ok((bot, application, buttons))
}

impl<T: Runtime> Handler for Arc<Intake<T>> {
    async fn established(&self, resumed: bool) {
        self.threadless.established(resumed);
        // A new connection is a chance to recover dropped watches before reading history.
        if resumed || self.shared.health().connected_ms.is_some() {
            for missing in self.scope().missing.values_mut() {
                missing.retry_at = Instant::now();
            }
        }
        *self
            .established
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Instant::now());
        self.flag(true).await;
        *self
            .catch_up_backoff
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = (CATCH_UP_BACKOFF, None);
        self.shared.set(|h| {
            h.state = "connected".into();
            h.connected_ms = Some(now_ms());
            h.caught_up = false;
            h.reason = None;
        });
        log::info("Discord Gateway ready", &[("resumed", &resumed)]);
        if let Ok(bot) = self.bot.to_string().parse::<u64>() {
            self.tap_seen(Seen::Up { bot, resumed });
        }
        self.wake.notify_one();
    }

    async fn dispatch(&self, kind: &str, data: Value, read_at: Instant) {
        self.threadless.dispatch(kind, &data);
        match kind {
            "MESSAGE_CREATE" => self.arrive(data, read_at).await,
            "THREAD_CREATE" | "THREAD_UPDATE" | "THREAD_DELETE" => {
                self.thread_changed(kind, &data).await;
            }
            "INTERACTION_CREATE" => {
                if let Some(press) = types::Press::parse(&data, read_at) {
                    let me = Arc::clone(self);
                    crate::sys::spawn_detached(async move { me.press(press).await });
                } else if let Some(interaction) = CommandInteraction::parse(&data) {
                    let me = Arc::clone(self);
                    crate::sys::spawn_detached(async move {
                        me.command_interaction(interaction, read_at).await;
                    });
                }
            }
            kind if DISPATCHES.contains(&kind) => {
                self.tap_seen(Seen::Dispatch(kind, &data));
            }
            // Edits and deletions are never delivered (DISC-IN req. 15).
            _ => {}
        }
    }

    fn link(&self, down: Option<&str>) {
        if down.is_some() {
            self.threadless.down();
            self.tap_seen(Seen::Down);
        }
        self.shared.set(|h| match down {
            Some(why) => {
                if h.state == "connected" {
                    h.state = "connecting".into();
                }
                h.caught_up = false;
                h.last_error = Some(why.to_string());
            }
            None => h.state = "connected".into(),
        });
    }

    fn pulse(&self, answered: bool) {
        self.threadless.pulse(answered);
    }
}

/// How long from `now` until typing shows again: zero when it is due, `None` when no turn runs or
/// the turn (started at `started`) reaches [`TYPING_MAX`] before the next renewal. A renewal comes
/// [`TYPING_EVERY`] after the last typing (`typed`); with none, at once.
fn typing_wait(
    now: Instant,
    running: bool,
    started: Option<Instant>,
    typed: Option<Instant>,
) -> Option<Duration> {
    let next = typed.map_or(now, |t| (t + TYPING_EVERY).max(now));
    let capped = started.is_some_and(|s| next.saturating_duration_since(s) >= TYPING_MAX);
    (running && !capped).then(|| next.saturating_duration_since(now))
}

/// The automatic presence (`[discord] presence = "auto"`): Cataly's newest state, published for
/// the Gateway, which paces what it shows ([`gateway::PRESENCE_GAP`]). It is compared by state,
/// so a round that finds the same state builds and publishes nothing.
struct Presence {
    shown: watch::Sender<Value>,
    state: (LeadState, Language),
}

impl Presence {
    fn new(state: LeadState, lang: Language) -> Self {
        Self {
            shown: watch::channel(gateway::presence_of(state, lang)).0,
            state: (state, lang),
        }
    }

    /// What the Gateway shows, following each change.
    fn follow(&self) -> watch::Receiver<Value> {
        self.shown.subscribe()
    }

    /// Publishes `state` when it differs from the last one.
    fn show(&mut self, state: LeadState, lang: Language) {
        if self.state != (state, lang) {
            self.shown.send_replace(gateway::presence_of(state, lang));
            self.state = (state, lang);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The automatic presence publishes each new state, and nothing for the same state again.
    #[test]
    fn the_presence_publishes_only_a_new_state() {
        let ko = Language::Korean;
        let mut presence = Presence::new(LeadState::Idle, ko);
        let mut seen = presence.follow();
        presence.show(LeadState::Idle, ko);
        assert!(!seen.has_changed().unwrap(), "the same state sends nothing");
        presence.show(LeadState::Working, ko);
        let now = seen.borrow_and_update().clone();
        assert_eq!(now["status"], "online");
        assert_eq!(now["activities"][0]["state"], "Cataly: 작업 중");
        presence.show(LeadState::Held, ko);
        let now = seen.borrow_and_update().clone();
        assert_eq!(now["status"], "dnd");
        assert_eq!(now["activities"][0]["state"], "Cataly: 보류");
        presence.show(LeadState::Held, Language::English);
        assert_eq!(
            seen.borrow_and_update()["activities"][0]["state"],
            "Cataly: held"
        );
        let of = |s| gateway::presence_of(s, ko);
        assert_eq!(of(LeadState::Asleep)["status"], "idle");
        assert_eq!(of(LeadState::Off)["activities"], serde_json::json!([]));
    }

    /// Typing is renewed exactly every 8 s while a turn runs, and stops once that turn has run for
    /// 30 minutes or when no turn runs.
    #[test]
    fn typing_is_renewed_during_a_turn_for_at_most_thirty_minutes() {
        let start = Instant::now();
        let secs = Duration::from_secs;
        let at = |m: u64, s: u64| start + Duration::from_mins(m) + secs(s);
        let started = Some(start);
        assert_eq!(
            typing_wait(start, true, started, None),
            Some(Duration::ZERO)
        );
        // The wait runs to the renewal itself, not to the next 3 s round.
        assert_eq!(
            typing_wait(at(0, 5), true, started, Some(start)),
            Some(secs(3))
        );
        assert_eq!(
            typing_wait(at(0, 8), true, started, Some(start)),
            Some(Duration::ZERO)
        );
        assert_eq!(
            typing_wait(at(0, 11), true, started, Some(start)),
            Some(Duration::ZERO)
        );
        assert_eq!(
            typing_wait(at(29, 51), true, started, Some(at(29, 43))),
            Some(Duration::ZERO)
        );
        // A renewal that would fall at 30 minutes or later is not waited for.
        assert_eq!(
            typing_wait(at(29, 53), true, started, Some(at(29, 52))),
            None
        );
        assert_eq!(typing_wait(at(30, 0), true, started, None), None);
        assert_eq!(typing_wait(start, false, started, None), None);
    }
}
