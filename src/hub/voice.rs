//! The supervised voice task (`DESIGN.md` 5.2): it runs API voice with valid settings and a key,
//! or a Codex call authorized by an owner command or configured conversation auto-join. It feeds voice
//! the configured guild's Gateway facts (VOICE-03), keeping the last READY and guild snapshot with
//! channel changes so a later call sees current channel types, and handles status, restart and reply
//! requests from the hub.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use cataly_voice::{Control, GatewayEvent, Provider, VoiceHost as _};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc, oneshot, watch};

use crate::config::Config;
use crate::config::voice::{VoiceConfig, VoiceOn};
use crate::host::Runtime;
use crate::host::voice::{CODEX_REQUEST, CodexCall, HubVoice};
use crate::log;
use crate::relay::discord::Snowflake;
use crate::relay::discord::tap::{OwnerVoiceCommand, Seen, Tap, VoiceCommand};
use crate::sys::now_ms;

/// A call winds down (accounting and summary) within this long after it is told to stop.
const WIND_DOWN: Duration = Duration::from_secs(90);
/// Gateway frames queued for voice at most.
const FEED: usize = 256;
/// Bound a live command's age as a second check against delayed delivery.
const COMMAND_MAX_AGE_MS: i64 = 60_000;

#[derive(Clone, Copy, PartialEq, Eq)]
struct CodexRoute {
    guild: u64,
    owner: u64,
    text: u64,
    voice: u64,
}

impl CodexRoute {
    fn new(on: &VoiceOn) -> Self {
        Self {
            guild: on.settings.guild,
            owner: on.settings.owner,
            text: on.settings.text_channel,
            voice: on.settings.voice_channel,
        }
    }

    fn matches(self, command: &OwnerVoiceCommand) -> bool {
        let same =
            |id: Snowflake, expected: u64| Snowflake::parse(&expected.to_string()) == Some(id);
        command.guild.is_none_or(|g| same(g, self.guild))
            && same(command.room, self.text)
            && same(command.owner, self.owner)
    }
}

/// A call is bound to one Discord voice session. Rejoining never inherits work permission.
struct ActiveCodex {
    call: Arc<CodexCall>,
    route: CodexRoute,
    owner_session: String,
    bot_session: Option<String>,
    running: bool,
}

impl Drop for ActiveCodex {
    fn drop(&mut self) {
        self.call.revoke();
    }
}

/// The Gateway facts kept for the next call.
#[derive(Default)]
struct Gate {
    guild: Option<u64>,
    bot: Option<u64>,
    up: bool,
    /// Channel types of the configured guild, from its snapshot and channel dispatches.
    channels: HashMap<u64, u64>,
    /// Voice states: user to (channel, voice session ID).
    states: BTreeMap<u64, (Option<u64>, String)>,
    snapshot: bool,
    /// Pre-RESUMED frames are replays, not live controls. Keep a high water mark across reconnects.
    live_since_ms: i64,
    last_command: Option<Snowflake>,
    codex: Option<ActiveCodex>,
    /// One automatic attempt per visit, including across a stop, failure or Gateway resume.
    attempted: Option<(CodexRoute, String)>,
    /// The running call's feed and its voice channel.
    feed: Option<(mpsc::Sender<GatewayEvent>, u64)>,
}

impl Gate {
    fn seen(&mut self, guild: Option<u64>, seen: Seen<'_>) {
        if guild.is_some() && self.guild != guild {
            self.guild = guild;
            self.snapshot = false;
            self.states.clear();
            self.channels.clear();
        }
        match seen {
            Seen::Up { bot, resumed } => {
                self.bot = Some(bot);
                self.up = true;
                self.live_since_ms = now_ms();
                if !resumed {
                    self.snapshot = false;
                    self.states.clear();
                    self.channels.clear();
                }
                self.send(GatewayEvent::Ready { bot, resumed });
            }
            Seen::Down => {
                self.up = false;
                self.send(GatewayEvent::Down);
            }
            Seen::Unlisted(channel) => {
                if let Ok(id) = channel.to_string().parse::<u64>() {
                    self.channels.remove(&id);
                }
            }
            Seen::Dispatch(kind, d) => {
                let for_guild = |key: &str| guild.is_some() && id(&d[key]) == guild;
                match kind {
                    "GUILD_CREATE" if for_guild("id") => {
                        self.guild_snapshot(d);
                    }
                    "GUILD_DELETE" if for_guild("id") => {
                        self.snapshot = false;
                        self.states.clear();
                        self.channels.clear();
                    }
                    "CHANNEL_CREATE" | "CHANNEL_UPDATE" if for_guild("guild_id") => {
                        if let (Some(channel), Some(kind)) = (id(&d["id"]), d["type"].as_u64()) {
                            self.channels.insert(channel, kind);
                        }
                    }
                    "CHANNEL_DELETE" if for_guild("guild_id") => {
                        if let Some(channel) = id(&d["id"]) {
                            self.channels.remove(&channel);
                        }
                    }
                    "VOICE_STATE_UPDATE" if for_guild("guild_id") => {
                        let (Some(user), Some(session)) =
                            (id(&d["user_id"]), d["session_id"].as_str())
                        else {
                            self.snapshot = false;
                            self.revoke_codex();
                            return;
                        };
                        let channel = id(&d["channel_id"]);
                        if channel.is_none() && !d["channel_id"].is_null() {
                            self.snapshot = false;
                            self.revoke_codex();
                        } else if self.attempted.as_ref().is_some_and(|(route, _)| {
                            user == route.owner && channel != Some(route.voice)
                        }) {
                            self.attempted = None;
                        }
                        self.states.insert(user, (channel, session.to_string()));
                        self.send(GatewayEvent::VoiceState {
                            user,
                            channel,
                            session_id: session.to_string(),
                        });
                    }
                    "VOICE_SERVER_UPDATE" if for_guild("guild_id") => {
                        let endpoint = d["endpoint"].as_str().map(str::to_string);
                        if endpoint.is_none() {
                            self.revoke_codex();
                        }
                        let Some(token) = d["token"].as_str() else {
                            return;
                        };
                        self.send(GatewayEvent::VoiceServer {
                            token: token.to_string(),
                            endpoint,
                        });
                    }
                    _ => {}
                }
            }
        }
        self.refresh_codex();
    }

    fn guild_snapshot(&mut self, guild: &Value) {
        let channels = guild.get("channels").and_then(Value::as_array);
        let states = guild.get("voice_states").and_then(Value::as_array);
        self.channels = channels
            .into_iter()
            .flatten()
            .filter_map(|c| Some((id(c.get("id")?)?, c.get("type")?.as_u64()?)))
            .collect();
        self.states = states
            .into_iter()
            .flatten()
            .filter_map(|v| {
                let raw_channel = v.get("channel_id")?;
                let channel = id(raw_channel);
                if channel.is_none() && !raw_channel.is_null() {
                    return None;
                }
                Some((
                    id(v.get("user_id")?)?,
                    (channel, v.get("session_id")?.as_str()?.into()),
                ))
            })
            .collect();
        self.snapshot = channels.is_some() && states.is_some_and(|v| v.len() == self.states.len());
        if let Some((_, channel)) = self.feed {
            self.send(self.guild_event(channel));
        }
    }

    fn alone(&self, route: CodexRoute) -> Option<(&str, Option<&str>)> {
        let bot = self.bot.filter(|bot| *bot != route.owner)?;
        if !self.up
            || !self.snapshot
            || self.guild != Some(route.guild)
            || self.channels.get(&route.voice) != Some(&2)
            || self.channels.get(&route.text) != Some(&0)
        {
            return None;
        }
        let in_room = |user| {
            self.states.get(&user).and_then(|(channel, session)| {
                (*channel == Some(route.voice)).then_some(session.as_str())
            })
        };
        let owner = in_room(route.owner).filter(|s| !s.is_empty())?;
        if self.states.iter().any(|(user, (channel, _))| {
            *channel == Some(route.voice) && *user != route.owner && *user != bot
        }) {
            return None;
        }
        Some((owner, in_room(bot)))
    }

    fn auto_ready(&self, route: CodexRoute) -> bool {
        self.alone(route).is_some_and(|(owner, bot)| {
            bot.is_none()
                && !self
                    .attempted
                    .as_ref()
                    .is_some_and(|(last, session)| *last == route && session == owner)
        })
    }

    fn start_codex(&mut self, route: CodexRoute, make_call: impl FnOnce() -> CodexCall) {
        // Never replace a call while its feed is winding down or its bot is still present.
        if self.codex.is_none()
            && self.feed.is_none()
            && let Some((owner, None)) = self.alone(route)
        {
            let owner_session = owner.to_string();
            self.attempted = Some((route, owner_session.clone()));
            self.codex = Some(ActiveCodex {
                call: Arc::new(make_call()),
                route,
                owner_session,
                bot_session: None,
                running: false,
            });
        }
    }

    fn refresh_codex(&mut self) {
        let Some(active) = &self.codex else {
            return;
        };
        let sessions = self.alone(active.route);
        if !active.call.active()
            || !sessions.is_some_and(|(owner, bot)| {
                owner == active.owner_session
                    && active
                        .bot_session
                        .as_deref()
                        .is_none_or(|was| bot == Some(was))
            })
        {
            self.revoke_codex();
        } else if active.bot_session.is_none()
            && let Some((_, Some(bot))) = sessions
        {
            let bot = bot.to_string();
            if let Some(active) = &mut self.codex {
                active.bot_session = Some(bot);
            }
        }
    }

    fn revoke_codex(&mut self) {
        if let Some(active) = &self.codex {
            active.call.revoke();
            // Do not replace an active call until it has finished disconnecting.
            if !active.running {
                self.codex = None;
            }
        }
    }

    fn command(
        &mut self,
        route: CodexRoute,
        command: OwnerVoiceCommand,
        make_call: impl FnOnce(bool) -> CodexCall,
    ) -> bool {
        if !route.matches(&command) {
            return false;
        }
        let Some(action) = command.action else {
            return true;
        };
        let sent = command.message.sent_ms();
        // A small clock lead may revoke consent, never grant it.
        let age = now_ms() - sent;
        let earliest = match action {
            VoiceCommand::Stop => -COMMAND_MAX_AGE_MS,
            VoiceCommand::Start { .. } => 0,
        };
        if !self.up
            || sent < self.live_since_ms
            || !(earliest..=COMMAND_MAX_AGE_MS).contains(&age)
            || self.last_command.is_some_and(|id| command.message <= id)
        {
            return true;
        }
        self.last_command = Some(command.message);
        match action {
            VoiceCommand::Stop => {
                // A stop can arrive before the voice task consumes a pending join.
                if let Some((Some(channel), session)) = self.states.get(&route.owner)
                    && *channel == route.voice
                {
                    self.attempted = Some((route, session.clone()));
                }
                self.revoke_codex();
            }
            VoiceCommand::Start { work } => self.start_codex(route, || make_call(work)),
        }
        true
    }

    fn guild_event(&self, channel: u64) -> GatewayEvent {
        GatewayEvent::Guild {
            channel_type: self.channels.get(&channel).copied(),
            voice_states: self
                .states
                .iter()
                .map(|(u, (c, s))| (*u, *c, s.clone()))
                .collect(),
        }
    }

    fn send(&self, event: GatewayEvent) {
        if let Some((tx, _)) = &self.feed
            && tx.try_send(event).is_err()
        {
            log::warn("voice Gateway feed full; event dropped", &[]);
        }
    }
}

/// Where voice stands, for `cataly status voice`.
#[derive(Debug, Clone)]
struct State {
    state: &'static str,
    reason: Option<String>,
}

/// The voice task's shared state.
pub(crate) struct Voice<R: Runtime> {
    config: watch::Receiver<Arc<Config>>,
    config_file: PathBuf,
    host: Arc<HubVoice<R>>,
    gate: Mutex<Gate>,
    control: Mutex<Option<mpsc::Sender<Control>>>,
    state: Mutex<State>,
    wake: Notify,
    /// A call runs: the hub's stop waits for it to wind down.
    calling: watch::Sender<bool>,
}

/// Marks a call running until dropped, also when its task ends by a panic.
struct Calling<'a>(&'a watch::Sender<bool>);

impl<'a> Calling<'a> {
    fn begin(flag: &'a watch::Sender<bool>) -> Self {
        flag.send_replace(true);
        Self(flag)
    }
}

impl Drop for Calling<'_> {
    fn drop(&mut self) {
        self.0.send_replace(false);
    }
}

struct CallFeed<'a>(&'a Mutex<Gate>, &'a Mutex<Option<mpsc::Sender<Control>>>);

impl Drop for CallFeed<'_> {
    fn drop(&mut self) {
        *lock(self.1) = None;
        let mut gate = lock(self.0);
        gate.feed = None;
        gate.codex = None;
    }
}

fn id(v: &Value) -> Option<u64> {
    v.as_str().and_then(|s| s.parse().ok())
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How one call ended.
enum Ended {
    Shutdown,
    /// The voice settings changed: start again with the new ones.
    Changed,
    Revoked,
    Failed(String),
}

#[derive(Deserialize)]
struct ReplyParams {
    request: Option<String>,
    subject: Option<String>,
    reply: Option<String>,
}

impl<R: Runtime> Voice<R> {
    pub(crate) fn new(
        config: watch::Receiver<Arc<Config>>,
        config_file: PathBuf,
        host: HubVoice<R>,
    ) -> Arc<Self> {
        Arc::new(Self {
            config,
            config_file,
            host: Arc::new(host),
            gate: Mutex::default(),
            control: Mutex::default(),
            state: Mutex::new(State {
                state: "off",
                reason: None,
            }),
            wake: Notify::new(),
            calling: watch::channel(false).0,
        })
    }

    /// The tap for the Discord Gateway connection; `ops` receives the frames voice sends.
    pub(crate) fn tap(
        self: &Arc<Self>,
        ops: mpsc::Receiver<crate::relay::discord::gateway::QueuedOp>,
    ) -> Arc<Tap> {
        let me = Arc::clone(self);
        let commands = Arc::clone(self);
        Arc::new(Tap {
            wanted: Box::new(|c: &Config| matches!(c.voice, VoiceConfig::On(_))),
            seen: Box::new(move |s| me.seen(s)),
            command: Box::new(move |c| commands.command(c)),
            ops: Arc::new(tokio::sync::Mutex::new(ops)),
        })
    }

    fn command(&self, command: OwnerVoiceCommand) -> bool {
        let current = Arc::clone(&self.config.borrow());
        let VoiceConfig::On(on) = &current.voice else {
            return false;
        };
        if on.settings.provider != Provider::Codex {
            return false;
        }
        let route = CodexRoute::new(on);
        let mut gate = lock(&self.gate);
        let command = OwnerVoiceCommand {
            action: command.action.filter(|_| {
                current.discord.intake()
                    && current.discord.channels.contains(&command.room)
                    && current.discord.guild == command.guild
                    && current.discord.owner == Some(command.owner)
            }),
            ..command
        };
        let handled = gate.command(route, command, |work| {
            CodexCall::new(self.config.clone(), current, work)
        });
        if gate.codex.as_ref().is_some_and(|c| !c.running) {
            self.wake.notify_one();
        }
        handled
    }

    fn seen(&self, seen: Seen<'_>) {
        let current = Arc::clone(&self.config.borrow());
        let guild = current
            .discord
            .guild
            .and_then(|g| g.to_string().parse().ok());
        let mut gate = lock(&self.gate);
        gate.seen(guild, seen);
        if let VoiceConfig::On(on) = &current.voice
            && on.codex_auto_join
            && gate.auto_ready(CodexRoute::new(on))
        {
            self.wake.notify_one();
        }
    }

    fn set(&self, state: &'static str, reason: Option<String>) {
        *lock(&self.state) = State { state, reason };
    }

    /// The valid settings and the provider key, or why voice stays off, naming the field.
    fn prepare(&self, config: &Config) -> Result<(VoiceOn, String), String> {
        let on = match &config.voice {
            VoiceConfig::Off => return Err("voice.enabled is not true".into()),
            VoiceConfig::Refused(errors) => return Err(crate::config::describe(errors)),
            VoiceConfig::On(on) => (**on).clone(),
        };
        if !config.discord.intake() {
            return Err(
                "discord.channels: voice needs Discord intake ([discord] owner and channels)"
                    .into(),
            );
        }
        if on.settings.provider == Provider::Codex {
            let watched = Snowflake::parse(&on.settings.text_channel.to_string())
                .is_some_and(|channel| config.discord.channels.contains(&channel));
            if !watched {
                return Err(
                    "voice.text_channel: Codex needs a watched Discord text channel".into(),
                );
            }
            return Ok((on, String::new()));
        }
        let path =
            crate::relay::intake::secret_path(on.key_file.as_ref(), &self.config_file, "voice-key");
        let key =
            crate::relay::intake::read_secret(&path).map_err(|e| format!("voice.key_file: {e}"))?;
        Ok((on, key))
    }

    /// Waits until no call runs. Told to stop, a call winds down (its accounting and summary)
    /// within [`WIND_DOWN`]; the hub waits for it so the store is still open for its writes. A
    /// ledger write cut off by the hub's exit would hold voice across the restart.
    pub(crate) async fn wound_down(&self) {
        let _ = self.calling.subscribe().wait_for(|calling| !*calling).await;
    }

    /// How long a running call may take to wind down once told to stop; `None` without a call.
    pub(crate) fn wind_down(&self) -> Option<Duration> {
        (*self.calling.borrow()).then_some(WIND_DOWN)
    }

    /// The supervised task: one call at a time while the settings allow it.
    pub(crate) async fn run(
        self: Arc<Self>,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<(), String> {
        let mut config = self.config.clone();
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            let current = Arc::clone(&config.borrow_and_update());
            match self.prepare(&current) {
                Err(reason) => {
                    if matches!(current.voice, VoiceConfig::On(_) | VoiceConfig::Refused(_)) {
                        log::warn("voice is off", &[("reason", &reason)]);
                    }
                    self.set("off", Some(reason));
                }
                Ok((on, key)) => {
                    let auto = on.codex_auto_join;
                    let authorized = if on.settings.provider == Provider::Codex {
                        let mut gate = lock(&self.gate);
                        gate.refresh_codex();
                        let route = CodexRoute::new(&on);
                        if auto && gate.auto_ready(route) {
                            gate.start_codex(route, || {
                                CodexCall::new(self.config.clone(), Arc::clone(&current), false)
                            });
                        }
                        gate.codex.is_some()
                    } else {
                        true
                    };
                    if authorized {
                        match Box::pin(self.call(on, key, &current, &mut config, &mut shutdown))
                            .await
                        {
                            Ended::Shutdown => return Ok(()),
                            Ended::Changed => continue,
                            Ended::Revoked => self.waiting(auto),
                            Ended::Failed(why) => {
                                log::warn("voice stopped", &[("reason", &why)]);
                                self.set("stopped", Some(why));
                            }
                        }
                    } else {
                        self.waiting(auto);
                    }
                }
            }
            tokio::select! {
                _ = config.changed() => {}
                () = self.wake.notified() => {}
                _ = shutdown.changed() => {}
            }
        }
    }

    fn waiting(&self, auto: bool) {
        self.set("waiting", (!auto).then(|| "use /voice start".into()));
    }

    async fn call(
        &self,
        on: VoiceOn,
        key: String,
        starting: &Arc<Config>,
        config: &mut watch::Receiver<Arc<Config>>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Ended {
        let _calling = Calling::begin(&self.calling);
        let (feed, gateway) = mpsc::channel(FEED);
        let codex = {
            let mut gate = lock(&self.gate);
            let codex = if on.settings.provider == Provider::Codex {
                gate.refresh_codex();
                let Some(active) = &mut gate.codex else {
                    return Ended::Revoked;
                };
                if !active.call.started_from(starting) {
                    return Ended::Changed;
                }
                active.running = true;
                Some(Arc::clone(&active.call))
            } else {
                None
            };
            gate.feed = Some((feed, on.settings.voice_channel));
            if let (true, Some(bot)) = (gate.up, gate.bot) {
                gate.send(GatewayEvent::Ready { bot, resumed: true });
            }
            if gate.snapshot {
                let event = gate.guild_event(on.settings.voice_channel);
                gate.send(event);
            }
            codex
        };
        let _feed = CallFeed(&self.gate, &self.control);
        let revoked = async {
            match &codex {
                Some(call) => call.revoked().await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(revoked);
        let host = match &codex {
            Some(call) => Arc::new(self.host.with_codex_call(Arc::clone(call))),
            None => Arc::clone(&self.host),
        };
        let (control_tx, control) = mpsc::channel(16);
        *lock(&self.control) = Some(control_tx);
        let (stop_tx, stop) = watch::channel(false);
        self.set("running", None);
        log::info(
            "voice started",
            &[
                ("provider", &on.settings.provider.name()),
                ("transport", &on.settings.transport.name()),
            ],
        );
        let run = cataly_voice::run(on.settings.clone(), key, host, gateway, control, stop);
        tokio::pin!(run);
        if codex.as_ref().is_some_and(|call| !call.active()) {
            return Ended::Revoked;
        }
        loop {
            tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    if let Some(call) = &codex {
                        call.revoke();
                    }
                    let _ = stop_tx.send(true);
                    let _ = tokio::time::timeout(WIND_DOWN, &mut run).await;
                    break Ended::Shutdown;
                }
                () = &mut revoked => {
                    let _ = stop_tx.send(true);
                    let _ = tokio::time::timeout(WIND_DOWN, &mut run).await;
                    break Ended::Revoked;
                }
                r = &mut run => break Ended::Failed(match r {
                    Ok(()) => "the call ended".into(),
                    Err(e) => e,
                }),
                _ = config.changed() => {
                    let now = Arc::clone(&config.borrow_and_update());
                    let same = matches!(&now.voice, VoiceConfig::On(n) if **n == on)
                        && now.discord.intake();
                    if !same || codex.is_some() {
                        if let Some(call) = &codex {
                            call.revoke();
                        }
                        let _ = stop_tx.send(true);
                        let _ = tokio::time::timeout(WIND_DOWN, &mut run).await;
                        break Ended::Changed;
                    }
                }
            }
        }
    }

    fn control(&self) -> Option<mpsc::Sender<Control>> {
        lock(&self.control).clone()
    }

    /// `voice.status`, `voice.restart` and `voice.reply`.
    pub(crate) async fn call_method(&self, method: &str, params: Value) -> Result<Value, String> {
        match method {
            crate::proto::method::VOICE_STATUS => Ok(self.status().await),
            crate::proto::method::VOICE_RESTART => {
                let lifted = self.host.lift().await?;
                let codex = matches!(&self.config.borrow().voice, VoiceConfig::On(on)
                    if on.settings.provider == Provider::Codex);
                if codex {
                    lock(&self.gate).revoke_codex();
                    return Ok(json!({ "lifted": lifted }));
                }
                match self.control() {
                    Some(c) => {
                        c.send(Control::Restart)
                            .await
                            .map_err(|_| "voice is not running".to_string())?;
                    }
                    None => self.wake.notify_one(),
                }
                Ok(json!({ "lifted": lifted }))
            }
            crate::proto::method::VOICE_REPLY => {
                let p: ReplyParams = serde_json::from_value(params).map_err(|e| e.to_string())?;
                let (Some(request), Some(reply)) = (p.request, p.reply) else {
                    return Err("a reply needs the request ID and the text".into());
                };
                let subject = p.subject.unwrap_or_default();
                if request.starts_with(CODEX_REQUEST) {
                    self.host
                        .post_codex_result(&request, &subject, &reply)
                        .await?;
                    return Ok(json!({ "posted": true, "request": request }));
                }
                let id = self.host.queue_reply(&request, &subject, &reply).await?;
                if let Some(c) = self.control() {
                    let _ = c.send(Control::Replies).await;
                }
                Ok(json!({ "queued": id, "request": request }))
            }
            other => Err(format!("unknown voice method {other}")),
        }
    }

    /// The Discord connection state, independent of whether a paid session is open.
    pub(crate) async fn summary(&self) -> Option<crate::jobs::ops::voice::Voice> {
        use crate::jobs::ops::voice::Voice as Summary;
        let config = Arc::clone(&self.config.borrow());
        let VoiceConfig::On(on) = &config.voice else {
            return None;
        };
        match self.host.held().await {
            Ok(Some(reason)) => return Some(Summary::Held(reason)),
            Err(e) => return Some(Summary::Held(format!("unreadable: {}", e.0))),
            Ok(None) => {}
        }
        let state = lock(&self.state).clone();
        if state.state == "waiting" && on.codex_auto_join {
            let gate = lock(&self.gate);
            if gate.alone(CodexRoute::new(on)).is_none() {
                return Some(Summary::Waiting(on.settings.voice_channel));
            }
            return Some(Summary::Stopped("use /voice start".into()));
        }
        if state.state != "running" {
            return Some(Summary::Stopped(
                state.reason.unwrap_or_else(|| state.state.into()),
            ));
        }
        let gate = lock(&self.gate);
        let channel = on.settings.voice_channel;
        let inside = |user| {
            gate.states
                .get(&user)
                .is_some_and(|(c, _)| *c == Some(channel))
        };
        Some(if !inside(on.settings.owner) {
            Summary::Waiting(channel)
        } else if gate.up && gate.bot.is_some_and(inside) {
            Summary::InCall(channel)
        } else {
            Summary::Joining(channel)
        })
    }

    async fn status(&self) -> Value {
        let state = lock(&self.state).clone();
        let mut out = serde_json::Map::new();
        let mut put = |k: &str, v: Value| {
            out.insert(k.to_string(), v);
        };
        put("state", json!(state.state));
        put("reason", json!(state.reason));
        if let Some(summary) = self.summary().await {
            put(
                "activity",
                json!(summary.text(crate::config::Language::English)),
            );
        }
        put("gateway", json!(lock(&self.gate).up));
        let config = Arc::clone(&self.config.borrow());
        if let VoiceConfig::On(on) = &config.voice {
            put("provider", json!(on.settings.provider.name()));
            if on.settings.provider == Provider::Codex {
                put("codex_auto_join", json!(on.codex_auto_join));
            }
            put("transport", json!(on.settings.transport.name()));
            match self.host.held().await {
                Ok(h) => put("held", json!(h)),
                Err(e) => put("held", json!(format!("unreadable: {}", e.0))),
            }
            match self.host.ledger(&on.settings.zone).await {
                Ok((day, total)) => {
                    put(
                        "today",
                        json!({
                            "day": day.day,
                            "speech_seconds": day.speech_seconds,
                            "sessions": day.sessions,
                            "spend_usd": day.spend_usd,
                        }),
                    );
                    put("total_speech_seconds", json!(total));
                }
                Err(e) => put("ledger_error", json!(e.0)),
            }
            let waiting = self.host.replies().await.map_or(0, |r| r.len());
            put("replies_waiting", json!(waiting));
        }
        if let Some(c) = self.control() {
            let (tx, rx) = oneshot::channel();
            if c.send(Control::Status(tx)).await.is_ok()
                && let Ok(Ok(s)) = tokio::time::timeout(Duration::from_secs(2), rx).await
            {
                put("call", json!(s.state));
                put("present", json!(s.present));
            }
        }
        Value::Object(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::relay::discord::tap::DISPATCHES;

    fn snapshot() -> Gate {
        let mut gate = Gate::default();
        gate.seen(
            Some(1),
            Seen::Dispatch(
                "GUILD_CREATE",
                &json!({"id": "1", "channels": [{"id": "3", "type": 2}], "voice_states": []}),
            ),
        );
        gate
    }

    #[test]
    fn channel_create_is_known_to_the_next_call() {
        let mut gate = snapshot();
        assert!(gate.snapshot);
        assert!(matches!(
            gate.guild_event(4),
            GatewayEvent::Guild {
                channel_type: None,
                ..
            }
        ));
        gate.seen(
            Some(1),
            Seen::Dispatch(
                "CHANNEL_CREATE",
                &json!({"guild_id": "1", "id": "4", "type": 2}),
            ),
        );
        assert!(matches!(
            gate.guild_event(4),
            GatewayEvent::Guild {
                channel_type: Some(2),
                ..
            }
        ));
        assert_eq!(gate.channels.get(&3), Some(&2));
    }

    #[test]
    fn channel_updates_and_deletes_refresh_the_next_call() {
        let mut gate = snapshot();
        gate.seen(
            Some(1),
            Seen::Dispatch(
                "CHANNEL_UPDATE",
                &json!({"guild_id": "1", "id": "3", "type": 13}),
            ),
        );
        assert!(matches!(
            gate.guild_event(3),
            GatewayEvent::Guild {
                channel_type: Some(13),
                ..
            }
        ));
        gate.seen(
            Some(1),
            Seen::Dispatch("CHANNEL_DELETE", &json!({"guild_id": "1", "id": "3"})),
        );
        assert!(matches!(
            gate.guild_event(3),
            GatewayEvent::Guild {
                channel_type: None,
                ..
            }
        ));
    }

    #[test]
    fn channel_dispatches_ignore_other_guilds_and_invalid_data() {
        let mut gate = snapshot();
        for kind in ["CHANNEL_CREATE", "CHANNEL_UPDATE", "CHANNEL_DELETE"] {
            for data in [
                json!({"guild_id": "2", "id": "3", "type": 13}),
                json!({"id": "3", "type": 13}),
                json!({"guild_id": "1", "id": "invalid", "type": 13}),
                json!({"guild_id": "1", "type": 13}),
            ] {
                gate.seen(Some(1), Seen::Dispatch(kind, &data));
            }
            gate.seen(
                None,
                Seen::Dispatch(kind, &json!({"guild_id": "1", "id": "3", "type": 13})),
            );
        }
        for kind in ["CHANNEL_CREATE", "CHANNEL_UPDATE"] {
            gate.seen(
                Some(1),
                Seen::Dispatch(kind, &json!({"guild_id": "1", "id": "3"})),
            );
        }
        assert_eq!(gate.channels, HashMap::from([(3, 2)]));
    }

    #[test]
    fn channel_changes_are_tapped() {
        for kind in ["CHANNEL_CREATE", "CHANNEL_UPDATE", "CHANNEL_DELETE"] {
            assert!(DISPATCHES.contains(&kind), "missing voice dispatch: {kind}");
        }
    }

    #[test]
    fn codex_auto_join_is_private_and_stop_lasts_for_the_visit() {
        let route = CodexRoute {
            guild: 1,
            owner: 5,
            text: 4,
            voice: 3,
        };
        let mut gate = snapshot();
        gate.bot = Some(6);
        gate.up = true;
        gate.channels.insert(4, 0);
        let presence = |gate: &mut Gate, user: &str, channel: Option<&str>| {
            let data = json!({
                "guild_id": "1", "user_id": user, "channel_id": channel, "session_id": user,
            });
            gate.seen(Some(1), Seen::Dispatch("VOICE_STATE_UPDATE", &data));
        };
        let config = Arc::new(Config::default());
        let (_tx, rx) = watch::channel(Arc::clone(&config));
        let conversation = || CodexCall::new(rx.clone(), Arc::clone(&config), false);
        assert!(!gate.auto_ready(route));
        presence(&mut gate, "7", Some("3"));
        presence(&mut gate, "5", Some("3"));
        assert!(!gate.auto_ready(route));
        presence(&mut gate, "7", None);
        assert!(gate.auto_ready(route));
        gate.start_codex(route, conversation);
        let call = Arc::clone(&gate.codex.as_ref().unwrap().call);
        assert!(call.active() && !call.work);
        presence(&mut gate, "7", Some("3"));
        assert!(!call.active());
        presence(&mut gate, "7", None);
        assert!(
            !gate.auto_ready(route),
            "guest departure cannot restart audio"
        );
        presence(&mut gate, "5", Some("8"));
        presence(&mut gate, "5", Some("3"));
        assert!(gate.auto_ready(route));
        // A live stop can win the race with the supervisor waking up.
        let stop = OwnerVoiceCommand {
            owner: Snowflake::parse("5").unwrap(),
            room: Snowflake::parse("4").unwrap(),
            guild: Snowflake::parse("1"),
            message: Snowflake::parse(&Snowflake::at_ms(now_ms() - 50).to_string()).unwrap(),
            action: Some(VoiceCommand::Stop),
        };
        assert!(gate.command(route, stop, |_| unreachable!()));
        presence(&mut gate, "5", Some("3"));
        assert!(!gate.auto_ready(route));
        gate.seen(Some(1), Seen::Down);
        gate.seen(
            Some(1),
            Seen::Up {
                bot: 6,
                resumed: true,
            },
        );
        assert!(!gate.auto_ready(route));
        presence(&mut gate, "5", None);
        presence(&mut gate, "5", Some("3"));
        assert!(gate.auto_ready(route));
        gate.start_codex(route, conversation);
        let active = Arc::clone(&gate.codex.as_ref().unwrap().call);
        let ahead = |ms| OwnerVoiceCommand {
            message: Snowflake::parse(&Snowflake::at_ms(now_ms() + ms).to_string()).unwrap(),
            ..stop
        };
        assert!(gate.command(route, ahead(120_000), |_| unreachable!()));
        assert!(active.active(), "a distant timestamp cannot stop the call");
        assert!(gate.command(route, ahead(10_000), |_| unreachable!()));
        assert!(!active.active(), "a live stop tolerates clock skew");
        presence(&mut gate, "5", None);
        presence(&mut gate, "5", Some("3"));
        assert!(gate.auto_ready(route));
        gate.seen(Some(1), Seen::Unlisted(stop.room));
        assert!(!gate.auto_ready(route));
    }

    #[test]
    fn codex_consent_needs_the_live_owner_route_and_is_not_restored_on_rejoin() {
        let route = CodexRoute {
            guild: 1,
            owner: 5,
            text: 4,
            voice: 3,
        };
        let mut gate = Gate::default();
        gate.seen(
            Some(1),
            Seen::Up {
                bot: 6,
                resumed: false,
            },
        );
        gate.seen(
            Some(1),
            Seen::Dispatch(
                "GUILD_CREATE",
                &json!({
                    "id": "1", "channels": [{"id": "3", "type": 2}, {"id": "4", "type": 0}],
                    "voice_states": [{"user_id": "5", "channel_id": "3", "session_id": "owner"}],
                }),
            ),
        );
        let start_at = now_ms() - 100;
        gate.live_since_ms = start_at;
        let command = |owner, room, seq: i64, action| OwnerVoiceCommand {
            owner: Snowflake::parse(owner).unwrap(),
            room: Snowflake::parse(room).unwrap(),
            guild: Snowflake::parse("1"),
            message: Snowflake::parse(&(Snowflake::at_ms(start_at) + seq).to_string()).unwrap(),
            action,
        };
        let config = Arc::new(Config::default());
        let (config_tx, config_rx) = watch::channel(Arc::clone(&config));
        let make = |work| CodexCall::new(config_rx.clone(), Arc::clone(&config), work);
        let start = Some(VoiceCommand::Start { work: true });
        assert!(!gate.command(route, command("7", "4", 1, start), make));
        assert!(!gate.command(route, command("5", "2", 2, start), make));
        assert!(gate.command(route, command("5", "4", 3, None), make));
        assert!(gate.codex.is_none());

        let presence = |gate: &mut Gate, user: &str, channel: Option<&str>, session: &str| {
            gate.seen(Some(1), Seen::Dispatch("VOICE_STATE_UPDATE", &json!({
                "guild_id": "1", "user_id": user, "channel_id": channel, "session_id": session,
            })));
        };
        presence(&mut gate, "7", Some("3"), "guest");
        assert!(gate.command(route, command("5", "4", 4, start), make));
        assert!(gate.codex.is_none());
        presence(&mut gate, "7", None, "guest");
        assert!(gate.command(route, command("5", "4", 4, start), make));
        assert!(
            gate.codex.is_none(),
            "an old start may not gain authority on redelivery"
        );
        assert!(gate.command(route, command("5", "4", 5, start), make));
        let old = Arc::clone(&gate.codex.as_ref().unwrap().call);
        assert!(old.work && old.active());
        presence(&mut gate, "5", Some("3"), "new owner voice session");
        assert!(!old.active());
        assert!(gate.codex.is_none());
        let start = Some(VoiceCommand::Start { work: false });
        let future = OwnerVoiceCommand {
            message: Snowflake::parse(&Snowflake::at_ms(now_ms() + 10_000).to_string()).unwrap(),
            ..command("5", "4", 6, start)
        };
        assert!(gate.command(route, future, make));
        assert!(gate.codex.is_none(), "a future start grants no consent");
        assert!(gate.command(route, command("5", "4", 6, start), make));
        let next = &gate.codex.as_ref().unwrap().call;
        assert!(!next.work && next.active());
        let next = Arc::clone(next);
        let stop = Some(VoiceCommand::Stop);
        assert!(gate.command(route, command("5", "4", 7, stop), make));
        assert!(!next.active());
        assert!(gate.command(route, command("5", "4", 8, start), make));
        let next = &gate.codex.as_ref().unwrap().call;
        config_tx.send_replace(Arc::new(Config::default()));
        assert!(
            !next.active(),
            "a configuration change must revoke both modes"
        );
    }
}
