//! The hub's side of voice (`DESIGN.md` 5.2, 10.1): [`HubVoice`] implements the voice crate's
//! `VoiceHost`. Network goes through `relay::http`; op 4 goes out on the one Gateway connection;
//! pass-to-lead is the lead's inbox with its receipt (VOICE-15); status reads come from the lanes;
//! notes post through the Discord client; the ledger, the hold and the reply queue are records in
//! the `coord` table.

use std::sync::Arc;
use std::time::{Duration, Instant};

use cataly_voice::{
    CodexConnection, Day, Io, LedgerError, Passed, Posted, Provider, Reply, StatusPart, StatusRead,
    VoiceHost,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};

use super::Runtime;
use super::inbox::{Message, ReceiptState};
use super::lead::{Lead, Phase};
use crate::config::Config;
use crate::log;
use crate::relay::discord::{ChannelRef, Rest, Sent, Snowflake};
use crate::relay::http::{self, Base, Kind, Outcome, Policy, Request};
use crate::store::Store;
use crate::store::coord::{CoordDone, CoordWrite};
use crate::sys::now_ms;
use hyper::Method;
use hyper::header::{HeaderName, HeaderValue};

mod codex;
#[cfg(test)]
mod result_tests;

#[cfg(windows)]
pub(crate) use codex::{codex_installed, codex_sign_in, codex_signed_in};

/// Ledger rows, one per day in the configured zone (VOICE req. 81).
const DAY: &str = "voice_day";
/// The hold (VOICE req. 83), one record.
const HOLD: &str = "voice_hold";
/// Lead replies waiting to be spoken (VOICE-17), ids in arrival order.
const REPLY: &str = "voice_reply";
/// Only positive proof that no part was created allows another manual result attempt.
const CODEX_RESULT: &str = "voice_codex_result";
const RESULT_ATTEMPTED: &str = "{}";
const RESULT_RETRYABLE: &str = r#"{"retryable":true}"#;
const RESULT_ALREADY_ATTEMPTED: &str =
    "a result was already attempted; check the original text channel";
pub(crate) const CODEX_REQUEST: &str = "v-codex:";
/// Proof of receipt must arrive within this long (VOICE req. 75).
const RECEIPT_WITHIN: Duration = Duration::from_secs(10);
/// How often the receipt is looked at while waiting.
const RECEIPT_POLL: Duration = Duration::from_millis(100);
/// Replies waiting at most; more are refused so the queue stays bounded.
const REPLIES_MAX: usize = 64;
/// Longest reply text and subject.
const REPLY_TEXT_MAX: usize = 8 * 1024;
const SUBJECT_MAX: usize = 120;

/// The stored form of a ledger row.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DayDoc {
    speech_seconds: f64,
    sessions: u32,
    spend_usd: f64,
    /// Today's cap notice went out (VOICE req. 82).
    #[serde(default)]
    notice: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplyDoc {
    request_id: String,
    subject: String,
    text: String,
    spoken: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HoldDoc {
    reason: String,
}

/// The Discord client for the current config.
pub(crate) type RestNow = Arc<dyn Fn() -> Result<Arc<Rest>, String> + Send + Sync>;

/// Unforgeable, single-use authority for one private Discord call. A detached provider callback
/// holds this instance, never whichever call the hub happens to be running later.
pub(crate) struct CodexCall {
    config: watch::Receiver<Arc<Config>>,
    started: Arc<Config>,
    pub(crate) work: bool,
    stop: watch::Sender<bool>,
    prefix: String,
}

impl CodexCall {
    pub(crate) fn new(
        config: watch::Receiver<Arc<Config>>,
        started: Arc<Config>,
        work: bool,
    ) -> Self {
        Self {
            config,
            started,
            work,
            stop: watch::channel(false).0,
            prefix: super::random_hex(8),
        }
    }

    pub(crate) fn active(&self) -> bool {
        !*self.stop.borrow() && self.started_from(&self.config.borrow())
    }

    pub(crate) fn started_from(&self, config: &Arc<Config>) -> bool {
        Arc::ptr_eq(&self.started, config)
    }

    pub(crate) fn revoke(&self) {
        self.stop.send_replace(true);
    }

    pub(crate) async fn revoked(&self) {
        let mut stop = self.stop.subscribe();
        let mut config = self.config.clone();
        tokio::select! {
            _ = stop.wait_for(|stop| *stop) => {}
            _ = config.wait_for(|config| !self.started_from(config)) => {}
        }
    }

    fn request_id(&self, delegation: &str) -> String {
        let digest = super::inbox::digest("codex-voice-work", delegation);
        format!("{CODEX_REQUEST}{}{}", self.prefix, &digest[..32])
    }
}

/// What `VoiceHost` needs from the hub.
pub(crate) struct HubVoice<R: Runtime> {
    pub(crate) store: Store,
    pub(crate) lead: Arc<Lead<R>>,
    pub(crate) lanes: Arc<crate::lanes::Lanes<R>>,
    pub(crate) config: watch::Receiver<Arc<Config>>,
    pub(crate) rest: RestNow,
    /// Frames for the Gateway connection.
    pub(crate) ops: mpsc::Sender<crate::relay::discord::gateway::QueuedOp>,
    pub(crate) codex_call: Option<Arc<CodexCall>>,
}

/// Today's date in `zone`, `YYYY-MM-DD`.
fn today(zone: &str) -> Result<String, LedgerError> {
    let tz =
        jiff::tz::TimeZone::get(zone).map_err(|e| LedgerError(format!("time zone {zone}: {e}")))?;
    Ok(jiff::Timestamp::now()
        .to_zoned(tz)
        .date()
        .strftime("%Y-%m-%d")
        .to_string())
}

fn ledger_error(e: impl std::fmt::Display) -> LedgerError {
    LedgerError(e.to_string())
}

impl<R: Runtime> HubVoice<R> {
    pub(crate) fn with_codex_call(&self, call: Arc<CodexCall>) -> Self {
        Self {
            codex_call: Some(call),
            store: self.store.clone(),
            lead: Arc::clone(&self.lead),
            lanes: Arc::clone(&self.lanes),
            config: self.config.clone(),
            rest: Arc::clone(&self.rest),
            ops: self.ops.clone(),
        }
    }

    /// Deliver a Lead-authored Codex work response to its original watched text room, not to the
    /// voice playback queue. The inbox receipt proves provenance but grants no written authority.
    pub(crate) async fn post_codex_result(
        &self,
        request: &str,
        subject: &str,
        text: &str,
    ) -> Result<(), String> {
        CodexResult {
            store: &self.store,
            config: &self.config,
            rest: &self.rest,
        }
        .post(request, subject, text)
        .await
    }
}

struct CodexResult<'a> {
    store: &'a Store,
    config: &'a watch::Receiver<Arc<Config>>,
    rest: &'a RestNow,
}

impl CodexResult<'_> {
    async fn post(&self, request: &str, subject: &str, text: &str) -> Result<(), String> {
        if !request
            .strip_prefix(CODEX_REQUEST)
            .is_some_and(|tag| tag.len() == 48 && tag.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err("invalid Codex voice request ID".into());
        }
        let text = text.trim();
        let subject = subject.trim();
        if text.is_empty() || text.len() > REPLY_TEXT_MAX || subject.chars().count() > SUBJECT_MAX {
            return Err("a Codex voice result is empty or too long".into());
        }
        let (guild, owner, room) = self.route(request).await?;
        let id = request.to_string();
        let revision = match self.store.read(move |r| r.coord(CODEX_RESULT, &id)).await {
            Ok(None) => 0,
            Ok(Some(d)) if d.body == RESULT_RETRYABLE => d.version,
            Ok(Some(_)) => return Err(RESULT_ALREADY_ATTEMPTED.into()),
            Err(e) => return Err(e.to_string()),
        };

        let config = Arc::clone(&self.config.borrow());
        let crate::config::voice::VoiceConfig::On(on) = &config.voice else {
            return Err("the original Codex voice result route is no longer configured".into());
        };
        if on.settings.provider != Provider::Codex
            || config.discord.guild != Some(guild)
            || config.discord.owner != Some(owner)
            || !config.discord.channels.contains(&room)
            || Snowflake::parse(&on.settings.text_channel.to_string()) != Some(room)
        {
            return Err("the original Codex voice result route is no longer configured".into());
        }
        let content = if subject.is_empty() {
            format!("[Voice work result]\n{text}")
        } else {
            format!("[Voice work result] {subject}\n{text}")
        };
        let prepared =
            Rest::prepare_post_text(&crate::sys::secrets::mask(&content), &config.outgoing)?;
        let rest = (self.rest)()?;
        let channel = rest.channel(room).await.map_err(|e| e.to_string())?;
        if channel.get("type").and_then(Value::as_u64) != Some(0)
            || channel
                .get("guild_id")
                .and_then(Value::as_str)
                .and_then(Snowflake::parse)
                != Some(guild)
        {
            return Err("the original Codex voice result route is not a guild text channel".into());
        }
        let changed = "configuration changed before the Codex voice result was posted";
        if !Arc::ptr_eq(&config, &self.config.borrow()) {
            return Err(changed.into());
        }
        let CoordDone::Saved(reserved) = self.mark(request, RESULT_ATTEMPTED, revision).await?
        else {
            return Err(RESULT_ALREADY_ATTEMPTED.into());
        };

        let mut config_rx = self.config.clone();
        let mut posting = false;
        let posted = tokio::select! {
            biased;
            _ = config_rx.wait_for(|current| !Arc::ptr_eq(&config, current)) => None,
            posted = async {
                posting = true;
                rest.post_prepared_once(room, prepared, request).await
            } => Some(posted),
        };
        let why = match posted {
            Some(posted) => match posted.outcome {
                Sent::Confirmed => return Ok(()),
                Sent::Rejected(why) if posted.ids.is_empty() => why,
                Sent::Rejected(why) => {
                    return Err(format!(
                        "some parts were posted: {why}; check the original text channel"
                    ));
                }
                Sent::Uncertain(why) => {
                    return Err(format!("uncertain: {why}; check the original text channel"));
                }
            },
            None if posting => {
                return Err(
                    "configuration changed during posting; check the original text channel".into(),
                );
            }
            None => changed.into(),
        };
        // Only this attempt may release its reservation. Unknown and partial sends stay blocked,
        // including after restart; the existing empty document still means attempted.
        match self.mark(request, RESULT_RETRYABLE, reserved).await {
            Ok(CoordDone::Saved(_)) => Err(why),
            _ => Err(format!("{why}; result reservation could not be cleared")),
        }
    }

    async fn mark(&self, request: &str, doc: &str, revision: i64) -> Result<CoordDone, String> {
        self.store
            .coord(CoordWrite::Put {
                kind: CODEX_RESULT.into(),
                id: request.into(),
                doc: doc.into(),
                expect: Some(revision),
            })
            .await
            .map_err(|e| e.to_string())
    }

    async fn route(&self, request: &str) -> Result<(Snowflake, Snowflake, Snowflake), String> {
        let request_id = request.to_string();
        self.store
            .read(move |r| {
                let row = match r
                    .receipt(super::inbox::LEAD, &request_id)?
                    .and_then(|r| r.inbox_id)
                {
                    Some(id) => r.inbox_row(id)?,
                    None => None,
                };
                Ok(row.and_then(|row| {
                    if row.sender != "voice" || !row.owner || row.identity.is_some() {
                        return None;
                    }
                    let (route, body) = row.text.split_once('\n')?;
                    if !body.starts_with(&format!("[voice request {request_id}] [high risk] ")) {
                        return None;
                    }
                    let mut parts = route
                        .strip_prefix("[Codex voice route ")?
                        .strip_suffix(']')?
                        .split(':');
                    let guild = Snowflake::parse(parts.next()?)?;
                    let owner = Snowflake::parse(parts.next()?)?;
                    let room = Snowflake::parse(parts.next()?)?;
                    parts.next().is_none().then_some((guild, owner, room))
                }))
            })
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "no matching spoken Codex work request was admitted".into())
    }
}

impl<R: Runtime> HubVoice<R> {
    /// Every stored day: (day, version, row). A row that does not read is corruption.
    async fn days(&self) -> Result<Vec<(String, i64, DayDoc)>, LedgerError> {
        let docs = self
            .store
            .read(|r| r.coord_all(DAY))
            .await
            .map_err(ledger_error)?;
        docs.into_iter()
            .map(|d| {
                serde_json::from_str::<DayDoc>(&d.body)
                    .map(|row| (d.id.clone(), d.version, row))
                    .map_err(|e| LedgerError(format!("ledger row {} is damaged: {e}", d.id)))
            })
            .collect()
    }

    /// Changes today's row with compare-and-swap; a damaged row is never rewritten.
    async fn change_day(
        &self,
        zone: &str,
        change: impl FnOnce(&mut DayDoc) -> bool,
    ) -> Result<bool, LedgerError> {
        let day = today(zone)?;
        let id = day.clone();
        let stored = self
            .store
            .read(move |r| r.coord(DAY, &id))
            .await
            .map_err(ledger_error)?;
        let (mut row, version) = match stored {
            Some(d) => (
                serde_json::from_str::<DayDoc>(&d.body)
                    .map_err(|e| LedgerError(format!("ledger row {day} is damaged: {e}")))?,
                d.version,
            ),
            None => (DayDoc::default(), 0),
        };
        let sound = |r: &DayDoc| {
            r.speech_seconds.is_finite()
                && r.speech_seconds >= 0.0
                && r.spend_usd.is_finite()
                && r.spend_usd >= 0.0
        };
        if !sound(&row) {
            return Err(LedgerError(format!("ledger row {day} is damaged")));
        }
        if !change(&mut row) {
            return Ok(false);
        }
        if !sound(&row) {
            return Err(LedgerError(
                "refused a ledger write that is not sound".into(),
            ));
        }
        let doc = serde_json::to_string(&row).map_err(ledger_error)?;
        match self
            .store
            .coord(CoordWrite::Put {
                kind: DAY.into(),
                id: day,
                doc,
                expect: Some(version),
            })
            .await
            .map_err(ledger_error)?
        {
            CoordDone::Saved(_) => Ok(true),
            _ => Err(LedgerError("the ledger row changed underneath".into())),
        }
    }

    /// Queues a lead reply (VOICE-17); returns its queue id.
    pub(crate) async fn queue_reply(
        &self,
        request_id: &str,
        subject: &str,
        text: &str,
    ) -> Result<i64, String> {
        let text = text.trim();
        let subject = subject.trim();
        if !request_id.starts_with('v') || !super::inbox::valid_request_id(request_id) {
            return Err(format!("'{request_id}' is not a voice request ID"));
        }
        if text.is_empty() {
            return Err("an empty reply is refused".into());
        }
        if text.len() > REPLY_TEXT_MAX || subject.chars().count() > SUBJECT_MAX {
            return Err(format!(
                "a reply holds at most {REPLY_TEXT_MAX} bytes and a subject {SUBJECT_MAX} characters"
            ));
        }
        let waiting = self
            .store
            .read(|r| r.coord_all(REPLY))
            .await
            .map_err(|e| e.to_string())?;
        if waiting.len() >= REPLIES_MAX {
            return Err(format!("{REPLIES_MAX} replies already wait to be spoken"));
        }
        let last = waiting
            .iter()
            .filter_map(|d| d.id.parse::<i64>().ok())
            .max()
            .unwrap_or(0);
        let id = (now_ms() * 1000).max(last + 1);
        let doc = serde_json::to_string(&ReplyDoc {
            request_id: request_id.into(),
            subject: subject.into(),
            text: text.into(),
            spoken: 0,
        })
        .map_err(|e| e.to_string())?;
        match self
            .store
            .coord(CoordWrite::Put {
                kind: REPLY.into(),
                id: format!("{id:020}"),
                doc,
                expect: Some(0),
            })
            .await
            .map_err(|e| e.to_string())?
        {
            CoordDone::Saved(_) => Ok(id),
            _ => Err("a reply with that id exists; try again".into()),
        }
    }

    /// Lifts the hold for the owner's `voice.restart` operation.
    pub(crate) async fn lift(&self) -> Result<Option<String>, String> {
        let held = self.held().await.map_err(|e| e.0)?;
        self.store
            .coord(CoordWrite::Delete {
                kind: HOLD.into(),
                id: HOLD.into(),
            })
            .await
            .map_err(|e| e.to_string())?;
        Ok(held)
    }

    /// The lead's live session ID when it can take a voice request now (VOICE req. 73). A sleeping
    /// lead can: the request waits in its inbox and wakes it on the same session.
    async fn lead_ready(&self) -> Result<Option<String>, String> {
        let view = self.lead.view().await;
        if let Some(asleep) = view.asleep {
            return Ok(Some(asleep.session_id));
        }
        if view.phase != Phase::Live {
            return Err("Cataly is not running".into());
        }
        let Some(s) = view.session else {
            return Err("Cataly has no session".into());
        };
        if !s.dialogs.is_empty() {
            return Err("Cataly has a pending approval or question".into());
        }
        if s.input_blocked || s.quota_blocked.is_some() || s.reason.is_some() {
            return Err("Cataly cannot take input now".into());
        }
        Ok(s.session_id)
    }

    /// Waits up to 10 s from `sent` for the request to show in the same lead session.
    async fn proven(&self, request_id: &str, session: Option<&str>, sent: Instant) -> bool {
        loop {
            if let Ok(Some(r)) = self.lead.receipt(request_id).await
                && r.state == ReceiptState::Delivered
            {
                let now = self.lead.snapshot().and_then(|s| s.session_id.clone());
                return session.is_some() && now.as_deref() == session;
            }
            if sent.elapsed() >= RECEIPT_WITHIN {
                return false;
            }
            tokio::time::sleep(RECEIPT_POLL).await;
        }
    }
}

impl<R: Runtime> VoiceHost for HubVoice<R> {
    async fn open_codex(
        &self,
        offer: &str,
        voice: &str,
        instructions: &str,
    ) -> Result<CodexConnection, String> {
        let call = self
            .codex_call
            .as_ref()
            .filter(|c| c.active())
            .ok_or("the private voice call is no longer authorized")?;
        let mode = if call.work {
            "Work mode is enabled. Hand off only an explicit work instruction from the live owner."
        } else {
            "This is a conversation-only call. Do not hand off work."
        };
        let instructions = format!("{instructions}\n{mode}");
        tokio::select! {
            biased;
            () = call.revoked() => Err("the private voice call is no longer authorized".into()),
            result = codex::connect(offer, voice, &instructions) => {
                if call.active() {
                    result
                } else {
                    Err("the private voice call is no longer authorized".into())
                }
            },
        }
    }

    async fn pass_codex_work(&self, request_id: &str, text: &str) -> Passed {
        let Some(call) = self.codex_call.as_ref().filter(|c| c.work && c.active()) else {
            return Passed::Refused("work mode is not active for this private voice call".into());
        };
        let text = text.trim();
        if request_id.is_empty() || request_id.len() > 256 || text.is_empty() || text.len() > 8192 {
            return Passed::Refused("the voice work request is empty or too long".into());
        }
        let request_id = call.request_id(request_id);
        let crate::config::voice::VoiceConfig::On(on) = &call.started.voice else {
            return Passed::Refused("the private voice call is no longer authorized".into());
        };
        let text = format!(
            "[Codex voice route {}:{}:{}]\n{}",
            on.settings.guild,
            on.settings.owner,
            on.settings.text_channel,
            cataly_voice::lead_request(&request_id, text, true),
        );
        tokio::select! {
            biased;
            // The inbox may already have committed the request. Never claim it was not sent or
            // retry it just because the call lost consent before the delivery receipt arrived.
            () = call.revoked() => Passed::Unproven,
            result = self.pass_to_lead(&request_id, &text) => result,
        }
    }

    async fn codex_status(&self) -> Result<String, String> {
        let call = self
            .codex_call
            .as_ref()
            .filter(|c| c.active())
            .ok_or("the private voice call is no longer authorized")?;
        let status = async {
            let view = self.lead.view().await;
            let lead = match &view.session {
                Some(s) => format!("{:?}", s.status).to_lowercase(),
                None => format!("{:?}", view.phase).to_lowercase(),
            };
            let counts = self.lanes.ops_counts().await;
            if !call.active() {
                return Err("the private voice call is no longer authorized".into());
            }
            // Status lines include arbitrary outcomes and start notes. Return only fixed states
            // and counts to the voice provider, not titles, reports, paths or approval content.
            if counts.work_error.is_some() {
                Ok(format!(
                    "Cataly: {lead}. Work session counts are unavailable."
                ))
            } else {
                Ok(format!(
                    "Cataly: {lead}. Work sessions: {} running, {} waiting.",
                    counts.running, counts.waiting
                ))
            }
        };
        tokio::select! {
            biased;
            () = call.revoked() => Err("the private voice call is no longer authorized".into()),
            result = status => result,
        }
    }

    async fn connect(&self, tls: bool, host: &str, port: u16) -> Result<Box<dyn Io>, String> {
        let io = http::connect(tls, host, port).await?;
        Ok(Box::new(io))
    }

    async fn post_json(
        &self,
        url: &str,
        (header, value): (&'static str, &str),
        body: Vec<u8>,
        deadline: Duration,
    ) -> Posted {
        let split = url
            .find("://")
            .map(|i| i + 3)
            .and_then(|start| url.get(start..).map(|rest| (start, rest)))
            .map(|(start, rest)| start + rest.find('/').unwrap_or(rest.len()));
        let (Some(origin), Some(path)) = (
            split.and_then(|i| url.get(..i)),
            split.and_then(|i| url.get(i..)),
        ) else {
            return Posted::Failed("bad URL".into());
        };
        let base = match Base::parse(origin) {
            Ok(b) => b,
            Err(e) => return Posted::Failed(e),
        };
        let (Ok(name), Ok(auth)) = (
            HeaderName::from_bytes(header.as_bytes()),
            HeaderValue::from_str(value),
        ) else {
            return Posted::Failed("the key is not a valid header value".into());
        };
        let req = Request {
            method: Method::POST,
            path,
            headers: vec![(name, auth)],
            json: Some(body.into()),
            kind: Kind::Once,
        };
        let policy = Policy {
            attempt: deadline,
            attempts: 1,
            budget: Duration::ZERO,
        };
        match http::call(&base, &req, policy, |_| {}).await {
            Outcome::Done(r) => Posted::Done(r.body.to_vec()),
            Outcome::Rejected(r) => Posted::Rejected(r.status, r.body.to_vec()),
            Outcome::RateLimited(_) => Posted::Rejected(429, Vec::new()),
            Outcome::Uncertain(why) => Posted::Uncertain(why),
            Outcome::Failed(why) => Posted::Failed(why),
        }
    }

    async fn voice_state(&self, guild: u64, channel: Option<u64>) -> Result<(), String> {
        let op = json!({"op": 4, "d": {
            "guild_id": guild.to_string(),
            "channel_id": channel.map(|c| c.to_string()),
            "self_mute": false,
            "self_deaf": false,
        }});
        let revoked: Option<futures_util::future::BoxFuture<'static, ()>> = channel
            .and_then(|_| self.codex_call.clone())
            .map(|call| Box::pin(async move { call.revoked().await }) as _);
        let op = crate::relay::discord::gateway::QueuedOp { frame: op, revoked };
        let send = tokio::time::timeout(Duration::from_secs(3), self.ops.send(op));
        let outcome = if let (Some(call), Some(_)) = (&self.codex_call, channel) {
            tokio::select! {
                biased;
                () = call.revoked() => return Err("the private voice call is no longer authorized".into()),
                result = send => result,
            }
        } else {
            send.await
        };
        match outcome {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) => Err("the Gateway connection is gone".into()),
            Err(_) => Err("the Gateway queue stayed full for 3 s".into()),
        }
    }

    async fn pass_to_lead(&self, request_id: &str, text: &str) -> Passed {
        let session = match self.lead_ready().await {
            Ok(s) => s,
            Err(why) => return Passed::Refused(why),
        };
        let sent = Instant::now();
        if self.codex_call.as_ref().is_some_and(|call| !call.active()) {
            return Passed::Refused("the private voice call is no longer authorized".into());
        }
        // Spoken live in this hub run and never resent, so it takes the early wake (decision 15).
        let receipt = self
            .lead
            .deliver_live(
                Message {
                    sender: "voice".into(),
                    text: text.into(),
                    urgent: true,
                    owner: true,
                    identity: None,
                    request_id: Some(request_id.into()),
                },
                None,
            )
            .await;
        match receipt {
            // The inbox may have written it before failing: never resent, never claimed.
            Err(e) => {
                log::warn("voice request not confirmed", &[("error", &e)]);
                Passed::Unproven
            }
            Ok(r) if r.state == ReceiptState::Failed => Passed::Refused(
                r.reason
                    .unwrap_or_else(|| "Cataly's inbox refused it".into()),
            ),
            Ok(r) if r.state == ReceiptState::Duplicate => {
                Passed::Refused("the same request is already with Cataly".into())
            }
            Ok(_) => {
                if self.proven(request_id, session.as_deref(), sent).await {
                    Passed::Received
                } else {
                    Passed::Unproven
                }
            }
        }
    }

    async fn status(&self, part: StatusPart) -> StatusRead {
        let text = match part {
            StatusPart::Lanes => {
                let view = self.lead.view().await;
                let lead = match &view.session {
                    Some(s) => format!(
                        "Cataly: {}, since {}",
                        format!("{:?}", s.status).to_lowercase(),
                        crate::jobs::instant_text(s.updated_ms)
                    ),
                    None => format!("Cataly: {}", format!("{:?}", view.phase).to_lowercase()),
                };
                self.lanes.status_lines(&[lead]).await
            }
            StatusPart::Reports => self.lanes.newest_reports(8, cataly_voice::REPORT_MAX).await,
        };
        StatusRead {
            part,
            read_ms: now_ms(),
            text,
        }
    }

    async fn post(&self, channel: u64, text: &str) -> Result<(), String> {
        let rest = (self.rest)()?;
        let id = Snowflake::parse(&channel.to_string()).ok_or("bad channel ID")?;
        let checks = self.config.borrow().outgoing.clone();
        let seed = format!("voice-{}", super::random_hex(8));
        let posted = rest.post(&ChannelRef::Id(id), text, &seed, &checks).await;
        match posted.outcome {
            Sent::Confirmed => Ok(()),
            Sent::Rejected(why) => Err(why),
            Sent::Uncertain(why) => Err(format!("uncertain: {why}")),
        }
    }

    async fn ledger(&self, zone: &str) -> Result<(Day, f64), LedgerError> {
        let day = today(zone)?;
        let days = self.days().await?;
        let total = days.iter().map(|(_, _, r)| r.speech_seconds).sum();
        let row = days
            .into_iter()
            .find(|(d, _, _)| *d == day)
            .map_or_else(DayDoc::default, |(_, _, r)| r);
        Ok((
            Day {
                day,
                speech_seconds: row.speech_seconds,
                sessions: row.sessions,
                spend_usd: row.spend_usd,
            },
            total,
        ))
    }

    async fn record(
        &self,
        zone: &str,
        speech_seconds: f64,
        sessions: u32,
        spend_usd: f64,
    ) -> Result<(), LedgerError> {
        self.change_day(zone, |r| {
            r.speech_seconds += speech_seconds;
            r.sessions = r.sessions.saturating_add(sessions);
            r.spend_usd += spend_usd;
            true
        })
        .await
        .map(drop)
    }

    async fn held(&self) -> Result<Option<String>, LedgerError> {
        let doc = self
            .store
            .read(|r| r.coord(HOLD, HOLD))
            .await
            .map_err(ledger_error)?;
        match doc {
            None => Ok(None),
            Some(d) => serde_json::from_str::<HoldDoc>(&d.body)
                .map(|h| Some(h.reason))
                .map_err(|e| LedgerError(format!("the voice hold record is damaged: {e}"))),
        }
    }

    async fn hold(&self, reason: &str) -> Result<(), LedgerError> {
        let doc = serde_json::to_string(&HoldDoc {
            reason: reason.into(),
        })
        .map_err(ledger_error)?;
        log::warn("voice held", &[("reason", &reason)]);
        self.store
            .coord(CoordWrite::Put {
                kind: HOLD.into(),
                id: HOLD.into(),
                doc,
                expect: None,
            })
            .await
            .map(drop)
            .map_err(ledger_error)
    }

    async fn replies(&self) -> Result<Vec<Reply>, LedgerError> {
        let docs = self
            .store
            .read(|r| r.coord_all(REPLY))
            .await
            .map_err(ledger_error)?;
        docs.into_iter()
            .map(|d| {
                let id = d.id.parse::<i64>().map_err(ledger_error)?;
                let r: ReplyDoc = serde_json::from_str(&d.body).map_err(ledger_error)?;
                Ok(Reply {
                    id,
                    request_id: r.request_id,
                    subject: r.subject,
                    text: r.text,
                    spoken: r.spoken,
                })
            })
            .collect()
    }

    async fn spoken(&self, id: i64, spoken: usize) -> Result<(), LedgerError> {
        let key = format!("{id:020}");
        let k = key.clone();
        let Some(d) = self
            .store
            .read(move |r| r.coord(REPLY, &k))
            .await
            .map_err(ledger_error)?
        else {
            return Ok(());
        };
        let mut r: ReplyDoc = serde_json::from_str(&d.body).map_err(ledger_error)?;
        let write = if spoken >= r.text.len() {
            CoordWrite::Delete {
                kind: REPLY.into(),
                id: key,
            }
        } else {
            r.spoken = spoken;
            CoordWrite::Put {
                kind: REPLY.into(),
                id: key,
                doc: serde_json::to_string(&r).map_err(ledger_error)?,
                expect: Some(d.version),
            }
        };
        self.store
            .coord(write)
            .await
            .map(drop)
            .map_err(ledger_error)
    }

    fn log(&self, message: &str) {
        log::info("voice", &[("note", &message)]);
    }

    async fn cap_notice_due(&self, zone: &str) -> bool {
        self.change_day(zone, |r| !std::mem::replace(&mut r.notice, true))
            .await
            .unwrap_or(false)
    }
}
