//! The `phone.*` ops of Cataly's tool (`docs/phone.md`): setup on the owner's word, status, calls
//! and escalations, and the rules every call passes in code: the owner's three tiers of hours,
//! the daily cap and one call at a time. A call's end reaches Cataly as `phone.ended`.
//!
//! An escalation is a blocking question already asked in a room: the call waits
//! `escalate_after`, and any owner message in that room meanwhile drops it. Escalations are kept
//! in `<state>/phone/pending.json`, so a hub restart keeps them.

use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::watch;

use super::Hub;
use crate::config::Config;
use crate::config::file::{PublishError, Snapshot};
use crate::config::phone::Carrier;
use crate::config::phone::{PhoneSettings, Tier, Window, e164};
use crate::jobs::event::{Emit, EventKind, Severity};
use crate::params as p;
use crate::phone::{self, Ask, Keys, koreaaitel, twilio};
use crate::sys::now_ms;

/// How often pending escalations are looked at.
const TICK: Duration = Duration::from_secs(15);
/// Escalations kept at most.
const PENDING_MAX: usize = 20;

/// One escalation waiting for its time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Pending {
    pub(crate) id: String,
    pub(crate) ask: Ask,
    /// `<relay>:<room>` where the question was asked.
    pub(crate) room: String,
    pub(crate) asked_ms: i64,
    pub(crate) due_ms: i64,
    /// The reason that lets it call in avoid hours.
    #[serde(default)]
    pub(crate) urgent: Option<String>,
}

/// The call running now.
#[derive(Debug, Clone)]
struct Running {
    id: String,
    question: String,
    live: Option<PathBuf>,
}

#[derive(Debug, Default)]
struct State {
    running: Option<Running>,
    pending: Vec<Pending>,
    /// The local day and the calls placed on it: to the owner, and to other people.
    today: Option<(jiff::civil::Date, u32)>,
    today_others: Option<(jiff::civil::Date, u32)>,
    last: Option<String>,
    /// 한국AI통신: the number's resident agent connection, when incoming calls are on.
    agent: Option<koreaaitel::Agent>,
    /// The resident connection's last problem, for `phone.status`.
    line_error: Option<String>,
}

/// The hub's phone state.
pub(crate) struct Phone {
    dir: PathBuf,
    state: Mutex<State>,
    /// One `phone.setup` at a time, from its plan through its reload, so each plans on what the
    /// one before it saved.
    setup_turn: tokio::sync::Mutex<()>,
}

/// What the hours allow now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Decision {
    Call,
    /// Refused now; the next call time when there is one.
    Wait(String, Option<jiff::Zoned>),
}

fn zone(settings: &PhoneSettings) -> jiff::tz::TimeZone {
    settings
        .zone
        .as_deref()
        .and_then(|z| jiff::tz::TimeZone::get(z).ok())
        .unwrap_or_else(jiff::tz::TimeZone::system)
}

/// The hours rule for a call Cataly places: never refuses, avoid needs a reason.
pub(crate) fn decide(settings: &PhoneSettings, at: &jiff::Zoned, urgent: Option<&str>) -> Decision {
    let next = || settings.hours.next_call(at);
    match settings.hours.tier_at(at) {
        Tier::Call => Decision::Call,
        Tier::Avoid if urgent.is_some_and(|r| r.trim().chars().count() >= 10) => Decision::Call,
        Tier::Avoid => Decision::Wait(
            "this is an avoid hour: only a truly urgent call, with urgent: true and a reason \
             (what is lost by waiting)"
                .into(),
            next(),
        ),
        Tier::Never => Decision::Wait("the owner never wants calls at this hour".into(), next()),
    }
}

/// How long the resident connection waits after a failure, at most; after another program took
/// the number, it waits this long before trying again.
const LINE_BACKOFF_MAX: Duration = Duration::from_mins(5);

/// What to do with a call coming in to the number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Answer {
    /// A matching caller ID and a free line: accept as unverified intake.
    Take,
    /// Someone else, or a call is running: refused as busy.
    Refuse,
}

/// Caller ID is a filter, not authentication. Only a matching number can leave a message.
pub(crate) fn answer_for(settings: &PhoneSettings, from: &str, busy: bool) -> Answer {
    let digits = |n: &str| -> String {
        koreaaitel::domestic(n)
            .chars()
            .filter(char::is_ascii_digit)
            .collect()
    };
    let from = digits(from);
    let owner = settings.to.as_deref().map(digits);
    if !busy && !from.is_empty() && owner.as_deref() == Some(from.as_str()) {
        Answer::Take
    } else {
        Answer::Refuse
    }
}

/// The settings that want the resident connection: 한국AI통신 with incoming calls on.
fn wants_line(config: &Config) -> Option<&PhoneSettings> {
    config
        .phone
        .on()
        .filter(|s| s.carrier == Carrier::KoreaAiTel && s.inbound)
}

/// What the line depends on: a change to any of these takes a new connection.
fn line_key(
    config: &Config,
) -> Option<(&str, Option<&std::path::Path>, &crate::relay::http::Base)> {
    let s = wants_line(config)?;
    Some((
        s.from.as_deref()?,
        s.koreaaitel_file.as_deref(),
        &s.koreaaitel_base,
    ))
}

enum LineEnd {
    Disabled,
    Stopped,
}

/// Keeps the number's agent connection while incoming calls are on: accepts matching caller IDs,
/// refuses the rest, and lends the connection to Cataly's own calls (so no other connection is
/// needed). Reconnects with backoff; lets go when the setting turns off.
async fn line(hub: Arc<Hub>, mut stop: watch::Receiver<bool>) {
    let mut backoff = Duration::from_secs(5);
    loop {
        let wait = match hold(&hub, &mut stop).await {
            Ok(LineEnd::Stopped) => return,
            Ok(LineEnd::Disabled) => {
                let mut s = hub.phone.state();
                s.agent = None;
                s.line_error = None;
                Duration::from_secs(30)
            }
            Err(why) => {
                crate::log::warn("phone line closed", &[("why", &why)]);
                let taken = why.contains("another program");
                {
                    let mut s = hub.phone.state();
                    s.agent = None;
                    s.line_error = Some(why);
                }
                let wait = if taken { LINE_BACKOFF_MAX } else { backoff };
                backoff = (backoff * 2).min(LINE_BACKOFF_MAX);
                wait
            }
        };
        tokio::select! {
            _ = stop.changed() => return,
            () = tokio::time::sleep(wait) => {}
        }
    }
}

/// If enabled, hold one agent connection until it closes, the settings change or the hub stops.
async fn hold(hub: &Arc<Hub>, stop: &mut watch::Receiver<bool>) -> Result<LineEnd, String> {
    // Keep only the line identity across reloads, not the config snapshot or the credentials.
    let (kat, from, file) = {
        let config = hub.config();
        let Some(settings) = wants_line(&config) else {
            return Ok(LineEnd::Disabled);
        };
        let phone::Line::KoreaAiTel(kat) = phone::Line::read(settings, &hub.paths.config_file)?
        else {
            return Err("incoming calls need provider = \"koreaaitel\"".into());
        };
        let from = settings
            .from
            .clone()
            .ok_or("the 070 number (from) is not set")?;
        (kat, from, settings.koreaaitel_file.clone())
    };
    let agent = kat.agent(&from).await?;
    drop(kat);
    let mut events = agent.subscribe();
    {
        let mut s = hub.phone.state();
        s.agent = Some(agent.clone());
        s.line_error = None;
    }
    crate::log::info("phone line open", &[("number", &phone::mask(&from))]);
    loop {
        tokio::select! {
            _ = stop.changed() => return Ok(LineEnd::Stopped),
            () = tokio::time::sleep(Duration::from_secs(30)) => {
                // Only a change to the line itself reconnects, and never under a running call.
                let key = (from.as_str(), file.as_deref(), agent.api());
                if line_key(&hub.config()) != Some(key) && hub.phone.state().running.is_none() {
                    return Err("the phone line settings changed".into());
                }
            }
            event = events.recv() => {
                let v = match event {
                    Ok(v) => v,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        return Err("the agent connection closed".into());
                    }
                };
                let field = |k: &str| v.get(k).and_then(Value::as_str).unwrap_or_default();
                match field("event") {
                    "call.incoming" => incoming(hub, &agent, field("callId"), field("from"), field("mediaUrl")),
                    "agent.closed" => return Err(field("reason").to_string()),
                    _ => {}
                }
            }
        }
    }
}

/// One incoming call: accept as intake only, or refuse it.
fn incoming(hub: &Arc<Hub>, agent: &koreaaitel::Agent, call: &str, from: &str, media_url: &str) {
    let busy = hub.phone.state().running.is_some();
    // The settings of now, not those the line opened with.
    let config = hub.config();
    let Some(settings) = wants_line(&config).filter(|s| {
        !call.is_empty() && !media_url.is_empty() && answer_for(s, from, busy) == Answer::Take
    }) else {
        agent.send(serde_json::json!({"event": "call.reject", "callId": call, "reason": "busy"}));
        crate::log::info(
            "phone call refused",
            &[
                ("from", &phone::mask(from)),
                (
                    "why",
                    &if busy {
                        "busy"
                    } else {
                        "not eligible for intake"
                    },
                ),
            ],
        );
        return;
    };
    let ask = Ask {
        question: "Unverified incoming phone message".into(),
        options: Vec::new(),
        callee: None,
        incoming: Some(phone::call::Incoming {
            call: call.to_string(),
            media_url: media_url.to_string(),
        }),
    };
    let today = jiff::Zoned::now().with_time_zone(zone(settings)).date();
    if let Err(e) = start(
        hub,
        &config,
        settings,
        &new_id(),
        &ask,
        "unverified incoming phone message",
        today,
    ) {
        agent.send(serde_json::json!({"event": "call.reject", "callId": call, "reason": "busy"}));
        crate::log::warn("phone incoming call failed", &[("error", &e)]);
    }
}

/// The country calling code of an E.164 number (ITU-T E.164 assignment: 1 and 7 are one digit,
/// the two-digit codes are listed, the rest take three).
fn calling_code(number: &str) -> &str {
    const TWO: [&str; 44] = [
        "20", "27", "30", "31", "32", "33", "34", "36", "39", "40", "41", "43", "44", "45", "46",
        "47", "48", "49", "51", "52", "53", "54", "55", "56", "57", "58", "60", "61", "62", "63",
        "64", "65", "66", "81", "82", "84", "86", "90", "91", "92", "93", "94", "95", "98",
    ];
    let digits = number.strip_prefix('+').unwrap_or(number);
    let len = if digits.starts_with('1') || digits.starts_with('7') {
        1
    } else if TWO.iter().any(|c| digits.starts_with(c)) {
        2
    } else {
        3
    };
    digits.get(..len).unwrap_or(digits)
}

/// Only an omitted zone permits a default. `Param::text` alone also drops blank values.
fn given_zone(input: &Value) -> Result<Option<&str>, String> {
    p::ZONE.raw(input).map(|_| p::ZONE.some(input)).transpose()
}

/// The time zone of the person called: the one given, or the owner's when the number is in the
/// owner's country.
pub(crate) fn callee_zone(
    settings: &PhoneSettings,
    number: &str,
    given: Option<&str>,
) -> Result<jiff::tz::TimeZone, String> {
    if let Some(z) = given.map(str::trim) {
        return jiff::tz::TimeZone::get(z)
            .map_err(|_| format!("zone: {z} is not an IANA time zone"));
    }
    let number = normalized_number(number);
    let owner_matches = settings.to.as_deref().is_some_and(|owner| {
        let owner = normalized_number(owner);
        let code = calling_code(&owner);
        !code.is_empty() && code == calling_code(&number)
    });
    if owner_matches {
        Ok(zone(settings))
    } else {
        Err(
            "zone: the person is in another country than the owner; give their IANA zone \
                  (such as Europe/London) so their quiet hours are kept"
                .into(),
        )
    }
}

/// The quiet-hours rule for a call to someone else, at `at` in their zone: refused with the next
/// allowed time (if any in eight days) when Cataly must not call them now.
pub(crate) fn quiet_for_callee(
    settings: &PhoneSettings,
    at: &jiff::Zoned,
) -> Result<(), Option<jiff::Zoned>> {
    let hours = crate::config::phone::Hours {
        call: Some(Window::parse("daily 00:00-24:00").into_iter().collect()),
        avoid: Vec::new(),
        never: settings.others_quiet.clone(),
    };
    if hours.tier_at(at) == Tier::Never {
        Err(hours.next_call(at))
    } else {
        Ok(())
    }
}

/// The checks of a call to someone else that need no clock: a real number that is not the
/// owner's or Cataly's own, instructions long enough to say what the call is for, calls to
/// others not turned off. Return the exact E.164 number checked for approval and dialling.
pub(crate) fn check_callee(
    settings: &PhoneSettings,
    number: &str,
    purpose: &str,
) -> Result<String, String> {
    if settings.others_daily_calls == 0 {
        return Err("calls to other people are off (others_daily_calls = 0)".into());
    }
    let number = normalized_number(number);
    if !e164(&number) {
        return Err(
            "number: expected an E.164 number such as +15555550100 (country code first)".into(),
        );
    }
    if settings.to.as_deref().map(normalized_number).as_deref() == Some(number.as_str()) {
        return Err("number: that is the owner's own phone; call him without number".into());
    }
    if settings.from.as_deref().map(normalized_number).as_deref() == Some(number.as_str()) {
        return Err("number: that is Cataly's own carrier number".into());
    }
    if purpose.trim().chars().count() < 10 {
        return Err(
            "question: the owner's instructions for the call: who it is for, what to say or ask, \
                    at least 10 characters"
                .into(),
        );
    }
    Ok(number)
}

fn control(c: char) -> bool {
    c.is_control() || matches!(c, '\u{2028}' | '\u{2029}')
}

fn normalized_number(number: &str) -> String {
    // A copied international number can have a left-to-right wrapper. Never
    // erase an override or other control that can change the visible digit order.
    let number = number.trim().trim_matches(['\u{200e}', '\u{200f}']);
    let number = number
        .strip_prefix('\u{202a}')
        .and_then(|n| n.strip_suffix('\u{202c}'))
        .unwrap_or(number);
    number
        .chars()
        .filter(|c| !matches!(*c, '-' | '(' | ')' | '.') && (!c.is_whitespace() || control(*c)))
        .collect()
}

const OTHER_APPROVAL: &str = "Ask the owner to write `APPROVE PHONE <number>: <exact purpose>` as plain text on one line in trusted chat, \
     then cite that message and pass the same number and purpose.";

fn approves_call(text: &str, number: &str, purpose: &str) -> bool {
    // The relay keeps a prefix of at most 500 UTF-16 units. A clipped prefix can contain
    // 499 units if the next character takes two; do not mistake either for a whole approval.
    if text.encode_utf16().count() >= 499 || text.contains(control) {
        return false;
    }
    text.trim()
        .strip_prefix("APPROVE PHONE ")
        .and_then(|approval| approval.split_once(':'))
        .is_some_and(|(approved_number, approved_purpose)| {
            normalized_number(approved_number) == number
                && approved_purpose.trim() == purpose
                && !purpose
                    .contains(|c| matches!(c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'))
        })
}

/// `phone.call` with `number`: a call to someone else, only with exact, single-use approval.
async fn call_other(
    hub: &Arc<Hub>,
    config: &Config,
    settings: &PhoneSettings,
    input: &Value,
    number: &str,
) -> Result<String, String> {
    if p::MESSAGE.text(input).is_none() {
        return Err(OTHER_APPROVAL.into());
    }
    let word = super::owner::original_word(&hub.store, input).await?;
    let purpose = p::QUESTION.need(input, 2000, false)?;
    let number = check_callee(settings, number, purpose)?;
    if !approves_call(&word.text, &number, purpose) {
        return Err(OTHER_APPROVAL.into());
    }
    let tz = callee_zone(settings, &number, given_zone(input)?)?;
    let at = jiff::Zoned::now().with_time_zone(tz);
    if let Err(next) = quiet_for_callee(settings, &at) {
        return Err(format!(
            "no call: it is {} where they are, inside their quiet hours ({}). Next allowed time: {}",
            at.strftime("%H:%M"),
            settings
                .others_quiet
                .iter()
                .map(|w| w.text())
                .collect::<Vec<_>>()
                .join("; "),
            when(next.as_ref())
        ));
    }
    let ask = Ask {
        question: purpose.to_string(),
        options: Vec::new(),
        callee: Some(number.clone()),
        incoming: None,
    };
    let today = jiff::Zoned::now().with_time_zone(zone(settings)).date();
    // The store commits the once-only identity before start can spawn a carrier request.
    super::owner::once(&hub.store, &word, "phone.call.other").await?;
    start(
        hub,
        config,
        settings,
        &new_id(),
        &ask,
        &format!("requested by {} for {}", word.tag(), phone::mask(&number)),
        today,
    )
}

fn when(z: Option<&jiff::Zoned>) -> String {
    z.map_or_else(
        || "no call time in the next 8 days".into(),
        |z| z.strftime("%Y-%m-%d %H:%M %Z (%a)").to_string(),
    )
}

impl Phone {
    pub(crate) fn new(state_dir: &std::path::Path) -> Arc<Self> {
        let dir = phone::dir(state_dir);
        let pending = std::fs::read(dir.join(phone::PENDING_FILE))
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default();
        Arc::new(Self {
            dir,
            state: Mutex::new(State {
                pending,
                ..State::default()
            }),
            setup_turn: tokio::sync::Mutex::new(()),
        })
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn save(&self, pending: &[Pending]) {
        let file = self.dir.join(phone::PENDING_FILE);
        let written = crate::sys::fs::ensure_private_dir(&self.dir)
            .map_err(|e| e.to_string())
            .and_then(|()| serde_json::to_vec(pending).map_err(|e| e.to_string()))
            .and_then(|bytes| {
                if file.exists() {
                    crate::sys::fs::write_atomic(&file, &bytes)
                } else {
                    crate::sys::fs::create_atomic(&file, &bytes)
                }
                .map_err(|e| e.to_string())
            });
        if let Err(e) = written {
            crate::log::warn("phone escalations not saved", &[("error", &e)]);
        }
    }

    /// Counts a call against today's cap (the owner's, or the one for other people); false when
    /// the cap is reached.
    fn count(&self, settings: &PhoneSettings, today: jiff::civil::Date, other: bool) -> bool {
        let mut s = self.state();
        let (slot, cap) = if other {
            (&mut s.today_others, settings.others_daily_calls)
        } else {
            (&mut s.today, settings.daily_calls)
        };
        let n = match *slot {
            Some((day, n)) if day == today => n,
            _ => 0,
        };
        if cap > 0 && n >= cap {
            return false;
        }
        *slot = Some((today, n + 1));
        true
    }

    /// The escalation loop: due ones are dropped, moved or called.
    pub(crate) async fn run(hub: Arc<Hub>, mut stop: watch::Receiver<bool>) -> Result<(), String> {
        crate::sys::spawn_detached(line(Arc::clone(&hub), stop.clone()));
        loop {
            tokio::select! {
                _ = stop.changed() => return Ok(()),
                () = tokio::time::sleep(TICK) => {}
            }
            Self::tick(&hub).await;
        }
    }

    async fn tick(hub: &Arc<Hub>) {
        let now = now_ms();
        let due: Vec<Pending> = hub
            .phone
            .state()
            .pending
            .iter()
            .filter(|p| p.due_ms <= now)
            .cloned()
            .collect();
        for pending in due {
            let outcome = Box::pin(Self::escalate(hub, &pending)).await;
            let mut s = hub.phone.state();
            match outcome {
                Escalated::Move(due_ms) => {
                    if let Some(p) = s.pending.iter_mut().find(|p| p.id == pending.id) {
                        p.due_ms = due_ms;
                    }
                }
                Escalated::Drop(why) => {
                    s.pending.retain(|p| p.id != pending.id);
                    crate::log::info(
                        "phone escalation dropped",
                        &[("id", &pending.id), ("why", &why)],
                    );
                }
            }
            let list = s.pending.clone();
            drop(s);
            hub.phone.save(&list);
        }
    }

    async fn escalate(hub: &Arc<Hub>, pending: &Pending) -> Escalated {
        if pending.ask.callee.is_some() {
            return Escalated::Drop("only calls to the owner can be escalated".into());
        }
        let config = hub.config();
        let Some(settings) = config.phone.on() else {
            return Escalated::Drop("phone is off".into());
        };
        if let Some((relay, room)) = pending.room.split_once(':') {
            let (relay, room, since) = (relay.to_string(), room.to_string(), pending.asked_ms);
            let answered = hub
                .store
                .read(move |r| r.owner_spoke_since(&relay, &room, since))
                .await
                .unwrap_or(false);
            if answered {
                return Escalated::Drop("the owner answered in the room".into());
            }
        }
        if hub.phone.state().running.is_some() {
            return Escalated::Move(now_ms() + 60_000);
        }
        let at = jiff::Zoned::now().with_time_zone(zone(settings));
        if let Decision::Wait(_, next) = decide(settings, &at, pending.urgent.as_deref()) {
            return match next {
                Some(n) => Escalated::Move(n.timestamp().as_millisecond()),
                None => Escalated::Drop("no call time in the next 8 days".into()),
            };
        }
        let why = pending.urgent.as_ref().map_or_else(
            || "escalated".to_string(),
            |r| format!("escalated, urgent: {r}"),
        );
        match start(
            hub,
            &config,
            settings,
            &pending.id,
            &pending.ask,
            &why,
            at.date(),
        ) {
            Ok(_) => Escalated::Drop("called".into()),
            Err(e) => {
                ended_event(hub, &pending.id, "not-started", "", &e, None).await;
                Escalated::Drop(e)
            }
        }
    }
}

enum Escalated {
    Move(i64),
    Drop(String),
}

/// A duration as the config writes it: `30m`, `1h`, `0s`.
fn span(d: Duration) -> String {
    let s = d.as_secs();
    match s {
        0 => "0s (at once)".into(),
        s if s % 3600 == 0 => format!("{}h", s / 3600),
        s if s % 60 == 0 => format!("{}m", s / 60),
        s => format!("{s}s"),
    }
}

/// Whether `program` is a file, or a name found on `PATH`.
fn which(program: &str) -> bool {
    if program.contains('/') {
        return std::path::Path::new(program).is_file();
    }
    std::env::var_os("PATH")
        .is_some_and(|path| std::env::split_paths(&path).any(|d| d.join(program).is_file()))
}

/// A new call or escalation ID: the local time and a short random part.
fn new_id() -> String {
    let stamp = jiff::Zoned::now().strftime("%Y%m%d-%H%M%S").to_string();
    let mut b = [0u8; 2];
    let _ = ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut b);
    format!("{stamp}-{}", crate::sys::hex(&b))
}

async fn ended_event(
    hub: &Hub,
    id: &str,
    status: &str,
    ended_by: &str,
    answer: &str,
    body: Option<String>,
) {
    let ended_by = if ended_by.is_empty() {
        String::new()
    } else {
        format!(", {ended_by}")
    };
    let mut emit = Emit::new(EventKind::PhoneEnded, Severity::Info, true, id)
        .with("id", id)
        .with("status", status)
        .with("ended_by", ended_by)
        .with(
            "answer",
            if answer.is_empty() {
                "no answer"
            } else {
                answer
            },
        );
    emit.body = body;
    if let Err(e) = hub.jobs.hub_event(emit).await {
        crate::log::warn("phone event not recorded", &[("call", &id), ("error", &e)]);
    }
}

async fn intake_event(hub: &Hub, outcome: &phone::call::Outcome) {
    let Some(message) = &outcome.answer else {
        return;
    };
    let mut emit = Emit::new(EventKind::PhoneIntake, Severity::Info, true, &outcome.id)
        .with("id", &outcome.id);
    let quoted: Vec<_> = message.lines().map(|line| format!("> {line}")).collect();
    emit.body = Some(format!(
        "[data] Unverified caller's words:\n{}",
        quoted.join("\n")
    ));
    if let Err(e) = hub.jobs.hub_event(emit).await {
        crate::log::warn(
            "phone intake not recorded",
            &[("call", &outcome.id), ("error", &e)],
        );
    }
}

/// Starts a call in the background; inbound calls report only an unverified message.
fn start(
    hub: &Arc<Hub>,
    config: &Config,
    settings: &PhoneSettings,
    id: &str,
    ask: &Ask,
    why: &str,
    today: jiff::civil::Date,
) -> Result<String, String> {
    let keys = Keys::read(settings, &hub.paths.config_file)?;
    crate::sys::fs::ensure_private_dir(&hub.phone.dir).map_err(|e| e.to_string())?;
    let mut plan = phone::plan(
        settings,
        keys,
        config.hub.language,
        &hub.phone.dir,
        id,
        ask,
        why,
    )?;
    plan.agent.clone_from(&hub.phone.state().agent);
    let inbound = ask.incoming.is_some();
    {
        let mut s = hub.phone.state();
        if let Some(r) = &s.running {
            return Err(format!(
                "call {} is still running; one call at a time",
                r.id
            ));
        }
        s.running = Some(Running {
            id: id.to_string(),
            question: match &ask.callee {
                Some(n) => format!(
                    "a call to {} for the owner: {}",
                    phone::mask(n),
                    ask.question
                ),
                None => ask.question.clone(),
            },
            live: (!inbound).then(|| phone::record::Files::new(&hub.phone.dir, id).live),
        });
    }
    let other = ask.callee.is_some();
    if ask.incoming.is_none() && !hub.phone.count(settings, today, other) {
        hub.phone.state().running = None;
        return Err(if other {
            format!(
                "today's {} calls to other people are used up (others_daily_calls)",
                settings.others_daily_calls
            )
        } else {
            format!(
                "today's {} calls are used up (daily_calls)",
                settings.daily_calls
            )
        });
    }
    if !inbound {
        phone::record::prune(&hub.phone.dir, settings.keep_days.max(1), Some(id));
    } else if let (Some(agent), Some(call)) = (&plan.agent, &plan.incoming) {
        agent.send(serde_json::json!({"event": "call.accept", "callId": call.call}));
    }
    let (hub, keep_days) = (Arc::clone(hub), settings.keep_days);
    let stop = hub.shutdown.clone();
    crate::sys::spawn_detached(async move {
        let outcome = phone::call::run(plan, stop).await;
        finish_call(&hub, &outcome, inbound).await;
        if !inbound && keep_days == 0 {
            phone::record::prune(&hub.phone.dir, 0, None);
        }
    });
    Ok(format!(
        "calling now (call {id}); the result comes back as [event phone.ended]. While it runs, \
         phone.status shows the conversation so far"
    ))
}

async fn finish_call(hub: &Hub, outcome: &phone::call::Outcome, inbound: bool) {
    let answer = if inbound {
        intake_event(hub, outcome).await;
        "unverified incoming call".into()
    } else {
        let answer = match (&outcome.answer, &outcome.choice) {
            (Some(a), Some(c)) => format!("{a} (choice {c})"),
            (Some(a), None) => a.clone(),
            _ => String::new(),
        };
        ended_event(
            hub,
            &outcome.id,
            &outcome.status,
            &outcome.ended_by,
            &answer,
            serde_json::to_string_pretty(&outcome.value).ok(),
        )
        .await;
        answer
    };
    let mut s = hub.phone.state();
    s.running = None;
    let ended_by = if outcome.ended_by.is_empty() {
        String::new()
    } else {
        format!(", {}", outcome.ended_by)
    };
    let answer = if answer.is_empty() {
        "no answer"
    } else {
        &answer
    };
    s.last = Some(format!(
        "{}: {}{ended_by}, {answer}",
        outcome.id, outcome.status
    ));
}

/// `phone.status`.
#[allow(clippy::too_many_lines)]
async fn status(hub: &Hub) -> Result<String, String> {
    let config = hub.config();
    let pc = &config.phone;
    let s = &pc.settings;
    let mut out = String::new();
    let state = match pc.on() {
        Some(_) => "on".to_string(),
        None if s.enabled => format!("refused: {}", crate::config::describe(&pc.refused)),
        None => "off".into(),
    };
    let _ = writeln!(out, "phone: {state}");
    let mask = |n: &Option<String>| {
        n.as_deref().map_or_else(
            || "not set".into(),
            |n| {
                format!(
                    "…{}",
                    n.chars()
                        .rev()
                        .take(4)
                        .collect::<Vec<_>>()
                        .into_iter()
                        .rev()
                        .collect::<String>()
                )
            },
        )
    };
    let _ = writeln!(
        out,
        "carrier: {}; owner's phone (to): {}; carrier number (from): {}",
        s.carrier.name(),
        mask(&s.to),
        mask(&s.from)
    );
    if s.carrier == Carrier::KoreaAiTel {
        let line = {
            let st = hub.phone.state();
            match (&st.agent, &st.line_error) {
                (Some(a), _) if a.is_open() => "line held (unverified intake only)".to_string(),
                (_, Some(e)) => format!("line not held: {e}"),
                _ => "line not held yet".into(),
            }
        };
        let _ = writeln!(
            out,
            "incoming calls: {}",
            if s.inbound { line } else { "off".into() }
        );
    }
    let _ = writeln!(
        out,
        "hours ({}): {}",
        s.zone.as_deref().unwrap_or("system zone"),
        s.hours.describe()
    );
    let _ = writeln!(
        out,
        "escalate_after: {}; daily_calls: {}; max_call: {} min",
        span(s.escalate_after),
        s.daily_calls,
        s.max_call.as_secs() / 60
    );
    let list = |l: &[String]| {
        if l.is_empty() {
            "not agreed yet".to_string()
        } else {
            l.join(" | ")
        }
    };
    let _ = writeln!(out, "call for: {}", list(&s.call_for));
    let _ = writeln!(out, "never call for: {}", list(&s.skip_for));
    let _ = writeln!(
        out,
        "calls to other people (only on his request): {}; at most {} min; quiet hours their time: {}",
        if s.others_daily_calls == 0 {
            "off".to_string()
        } else {
            format!("{} a day", s.others_daily_calls)
        },
        s.others_max_call.as_secs() / 60,
        s.others_quiet
            .iter()
            .map(|w| w.text())
            .collect::<Vec<_>>()
            .join("; ")
    );
    for line in checks(hub, s).await {
        let _ = writeln!(out, "{line}");
    }
    let st = hub.phone.state();
    if let Some(r) = &st.running {
        let _ = write!(out, "running: call {} about \"{}\"", r.id, r.question);
        if let Some(live) = &r.live {
            let _ = write!(out, "; live record {}", live.display());
        }
        out.push('\n');
    }
    for p in &st.pending {
        let _ = writeln!(
            out,
            "waiting: {} about \"{}\" (asked in {}), calls at {} unless the owner answers there",
            p.id,
            p.ask.question,
            p.room,
            when(
                jiff::Timestamp::from_millisecond(p.due_ms)
                    .ok()
                    .map(|t| t.to_zoned(zone(s)))
                    .as_ref()
            )
        );
    }
    if let Some(last) = &st.last {
        let _ = writeln!(out, "last call: {last}");
    }
    Ok(out.trim_end().to_string())
}

/// The live checks: secrets, keys against the providers, the carrier number, cloudflared.
async fn checks(hub: &Hub, s: &PhoneSettings) -> Vec<String> {
    let file = &hub.paths.config_file;
    let mut out = match s.carrier {
        Carrier::Twilio => twilio_checks(s, file).await,
        Carrier::KoreaAiTel => koreaaitel_checks(s, file).await,
    };
    match crate::relay::intake::read_secret(&s.key_path(file)) {
        Err(e) => out.push(format!("OpenAI key: missing ({e})")),
        Ok(key) => match phone::check_openai(s, &key).await {
            Ok(()) => out.push(format!("OpenAI key: ok ({} reachable)", s.speech_model)),
            Err(e) => out.push(format!("OpenAI key: {e}")),
        },
    }
    if s.carrier == Carrier::Twilio && s.tunnel == crate::config::phone::TunnelKind::Cloudflared {
        let found = which(&s.cloudflared);
        out.push(if found {
            "cloudflared: found".into()
        } else {
            format!(
                "cloudflared: not found ({}); install it (macOS: brew install cloudflared)",
                s.cloudflared
            )
        });
    }
    out
}

async fn koreaaitel_checks(s: &PhoneSettings, file: &std::path::Path) -> Vec<String> {
    let mut out = Vec::new();
    match koreaaitel::Credentials::read(&s.koreaaitel_path(file)) {
        Err(e) => out.push(format!("한국AI통신 key: missing ({e})")),
        Ok(creds) => {
            let kat = koreaaitel::KoreaAiTel::new(s.koreaaitel_base.clone(), creds);
            match &s.from {
                None => {
                    out.push("한국AI통신 key: saved; the 070 number (from) is not set yet".into());
                }
                Some(from) => match kat.owns(from).await {
                    Ok(true) => out.push("한국AI통신 key: ok; 070 number: in this account".into()),
                    Ok(false) => {
                        out.push("한국AI통신 key: ok; 070 number: not in this account".into());
                    }
                    Err(e) => out.push(format!("한국AI통신: {e}")),
                },
            }
        }
    }
    out
}

async fn twilio_checks(s: &PhoneSettings, file: &std::path::Path) -> Vec<String> {
    let mut out = Vec::new();
    match twilio::Credentials::read(&s.twilio_path(file)) {
        Err(e) => out.push(format!("Twilio key: missing ({e})")),
        Ok(creds) => {
            let tw = twilio::Twilio::new(s.twilio_base.clone(), creds);
            match tw.account().await {
                Ok(a) if a.kind == "Trial" => out.push(
                    "Twilio account: TRIAL — trial accounts block media streams, so live calls fail; \
                     upgrade the account (a minimum top-up applies)"
                        .into(),
                ),
                Ok(a) if a.status != "active" => out.push(format!("Twilio account: {}", a.status)),
                Ok(a) => out.push(format!("Twilio account: ok ({})", a.kind)),
                Err(e) => out.push(format!("Twilio account: {e}")),
            }
            if let Some(from) = &s.from {
                match tw.owns(from).await {
                    Ok(Some(true)) => out.push("Twilio number: owned, voice capable".into()),
                    Ok(Some(false)) => {
                        out.push("Twilio number: owned but not voice capable".into());
                    }
                    Ok(None) => out.push("Twilio number: not in this account".into()),
                    Err(e) => out.push(format!("Twilio number: {e}")),
                }
            }
        }
    }
    out
}

/// Limit shared with `relay::intake::read_secret`.
const SECRET_MAX: u64 = 64 * 1024;

struct SecretWrite {
    label: &'static str,
    path: PathBuf,
    before: Snapshot,
    bytes: Vec<u8>,
    secret: String,
}

struct SetupPlan {
    secrets: Vec<SecretWrite>,
    reported_keys: Vec<&'static str>,
    changed_keys: Vec<&'static str>,
    config_before: Snapshot,
    config_text: String,
    config_changed: bool,
}

/// The windows of one hours list, checked.
fn windows(name: &str, lines: &[String]) -> Result<String, String> {
    let mut checked = Vec::with_capacity(lines.len());
    for line in lines {
        let window = Window::parse(line).map_err(|e| format!("{name}: {line}: {e}"))?;
        // Older releases require a space before the span and no spaces around its dash.
        checked.push(window.text());
    }
    Ok(crate::config::file::string_list(&checked))
}

struct SetupKeys {
    entries: Vec<(&'static str, String)>,
    explicit_enabled: Option<bool>,
}

fn setup_keys(input: &Value) -> Result<SetupKeys, String> {
    let given_zone = given_zone(input)?;
    let mut entries = Vec::new();
    if let Some(provider) = p::PROVIDER.text(input) {
        let provider = carrier_provider(provider)?;
        entries.push(("provider", crate::config::file::toml_string(provider)));
    }
    for (param, key) in [(&p::TO, "to"), (&p::FROM, "from")] {
        if let Some(n) = param.text(input) {
            let n = normalized_number(n);
            if !e164(&n) {
                return Err(format!(
                    "{key}: expected an E.164 number such as +15555550100 (country code first)"
                ));
            }
            entries.push((key, crate::config::file::toml_string(&n)));
        }
    }
    for (param, key) in [
        (&p::CALL_HOURS, "call_hours"),
        (&p::AVOID_HOURS, "avoid_hours"),
        (&p::NEVER_HOURS, "never_hours"),
    ] {
        if param.raw(input).is_some() {
            entries.push((key, windows(key, &param.list(input))?));
        }
    }
    for (param, key) in [(&p::CALL_FOR, "call_for"), (&p::SKIP_FOR, "skip_for")] {
        if param.raw(input).is_some() {
            entries.push((key, crate::config::file::string_list(&param.list(input))));
        }
    }
    if let Some(z) = given_zone {
        jiff::tz::TimeZone::get(z).map_err(|_| format!("zone: {z} is not an IANA time zone"))?;
        entries.push(("zone", crate::config::file::toml_string(z)));
    }
    if let Some(d) = p::ESCALATE_AFTER.text(input) {
        crate::config::parse_duration(d)
            .filter(|d| *d <= Duration::from_hours(24))
            .ok_or("escalate_after: a duration such as 30m, 1h or 0s (at once), at most 24h")?;
        entries.push(("escalate_after", crate::config::file::toml_string(d)));
    }
    if p::INBOUND.raw(input).is_some() {
        let on = if p::INBOUND.flag(input) {
            "true"
        } else {
            "false"
        };
        entries.push(("inbound", on.to_string()));
    }
    let explicit_enabled = p::ENABLED.raw(input).map(|_| p::ENABLED.flag(input));
    Ok(SetupKeys {
        entries,
        explicit_enabled,
    })
}

struct StagedSecret {
    label: &'static str,
    path: PathBuf,
    before: Snapshot,
    file_text: String,
    secret: String,
}

fn open_secret(probe: &Config, field: &str, path: &std::path::Path) -> Result<Snapshot, String> {
    if probe.phone.refused.iter().any(|e| e.path == field) {
        return Err(crate::config::describe(&probe.phone.refused));
    }
    crate::config::file::snapshot_bounded(path, SECRET_MAX)
}

/// Where a write to `path` lands, so two spellings of one file compare equal. A part that does not
/// exist yet stays as written: setup creates it as a real folder, so a `..` after it leads back.
fn destination(path: &std::path::Path) -> PathBuf {
    use std::path::Component;

    let mut out = PathBuf::new();
    for part in path.components() {
        if part == Component::ParentDir {
            out.pop();
            continue;
        }
        out.push(part);
        if !matches!(part, Component::Prefix(_))
            && let Ok(real) = std::fs::canonicalize(&out)
        {
            out = real;
        }
    }
    out
}

/// Plans one key file, unless its write would land on the config or on another key's configured
/// file, whether or not this setup gives that key or its carrier is the chosen one.
fn push_secret(
    file: &std::path::Path,
    ps: &PhoneSettings,
    secrets: &mut Vec<SecretWrite>,
    staged: StagedSecret,
) -> Result<(), String> {
    let target = destination(&staged.path);
    let key_files = [
        ("Twilio key", ps.twilio_path(file)),
        ("한국AI통신 key", ps.koreaaitel_path(file)),
        ("OpenAI key", ps.key_path(file)),
    ];
    if destination(file) == target
        || key_files
            .iter()
            .any(|(label, path)| *label != staged.label && destination(path) == target)
    {
        return Err(format!(
            "{} is configured for more than one phone file",
            staged.path.display()
        ));
    }
    let bytes = staged.file_text.into_bytes();
    staged.before.check_size(&staged.path, &bytes)?;
    secrets.push(SecretWrite {
        label: staged.label,
        path: staged.path,
        before: staged.before,
        bytes,
        secret: staged.secret,
    });
    Ok(())
}

fn plan_secrets(
    file: &std::path::Path,
    input: &Value,
    openai_key: Option<&str>,
    probe: &Config,
) -> Result<Vec<SecretWrite>, String> {
    let ps = &probe.phone.settings;
    let mut secrets = Vec::new();
    let sid = p::ACCOUNT_SID.text(input);
    let token = p::AUTH_TOKEN.text(input);
    if sid.is_some() || token.is_some() {
        let path = ps.twilio_path(file);
        let before = open_secret(probe, "phone.twilio_file", &path)?;
        let old = before
            .bytes
            .is_some()
            .then(|| twilio::Credentials::read(&path).ok())
            .flatten();
        let sid = sid
            .or(old.as_ref().map(|c| c.account_sid.as_str()))
            .ok_or("account_sid is needed with auth_token (Twilio console, Account Info)")?;
        let creds = twilio::Credentials::new(sid, token, None).map_err(|e| {
            if token.is_none() {
                "auth_token is needed with account_sid (Twilio console, Account Info)".into()
            } else {
                e
            }
        })?;
        let staged = StagedSecret {
            label: "Twilio key",
            path,
            before,
            file_text: creds.file_text(),
            secret: token.unwrap_or_default().to_string(),
        };
        push_secret(file, ps, &mut secrets, staged)?;
    }
    let kat_id = p::ACCOUNT_ID.text(input);
    let kat_key = p::API_KEY.text(input);
    if kat_id.is_some() || kat_key.is_some() {
        let path = ps.koreaaitel_path(file);
        let before = open_secret(probe, "phone.koreaaitel_file", &path)?;
        let old = before
            .bytes
            .is_some()
            .then(|| koreaaitel::Credentials::read(&path).ok())
            .flatten();
        let id = kat_id
            .or(old.as_ref().map(|c| c.account_id.as_str()))
            .ok_or("account_id is needed with api_key (한국AI통신 console, Developer, API keys)")?;
        let key = kat_key
            .ok_or("api_key is needed with account_id (한국AI통신 console, Developer, API keys)")?;
        let creds = koreaaitel::Credentials::new(id, key)?;
        let staged = StagedSecret {
            label: "한국AI통신 key",
            path,
            before,
            file_text: creds.file_text(),
            secret: key.to_string(),
        };
        push_secret(file, ps, &mut secrets, staged)?;
    }
    if let Some(key) = openai_key {
        let path = ps.key_path(file);
        let before = open_secret(probe, "phone.key_file", &path)?;
        let staged = StagedSecret {
            label: "OpenAI key",
            path,
            before,
            file_text: format!("{key}\n"),
            secret: key.to_string(),
        };
        push_secret(file, ps, &mut secrets, staged)?;
    }
    Ok(secrets)
}

fn parse_candidate(text: &str) -> Result<Config, String> {
    crate::config::parse(text).map_err(|e| {
        format!(
            "the result would not be a valid config: {}",
            crate::config::describe(&e)
        )
    })
}

/// The config's refusals of fields this setup gave (`provider` answers for `inbound` too, whose
/// check needs both), so a value the config only refuses never reaches a file. Refusals of
/// fields left as they were, such as one still missing, stay for the status report.
fn refused_given(probe: &Config, given: &[&str]) -> Result<(), String> {
    let caused: Vec<String> = probe
        .phone
        .refused
        .iter()
        .filter(|e| {
            let field = e.path.strip_prefix("phone.").unwrap_or(&e.path);
            let field = field.split('[').next().unwrap_or(field);
            given.contains(&field) || (field == "inbound" && given.contains(&"provider"))
        })
        .map(ToString::to_string)
        .collect();
    if caused.is_empty() {
        Ok(())
    } else {
        Err(caused.join("; "))
    }
}

/// Whether `key`, given or read from its file, has the shape of an `OpenAI` API key.
fn is_openai_key(key: &str) -> bool {
    key.starts_with("sk-") && !key.contains(char::is_whitespace)
}

/// Validates every credential, setting, target TOML and size bound before anything is written.
fn plan_setup(file: &std::path::Path, input: &Value) -> Result<SetupPlan, String> {
    let openai_key = match p::OPENAI_KEY.text(input) {
        Some(key) if !is_openai_key(key) => {
            return Err("openai_key: expected an OpenAI API key (sk-…)".into());
        }
        other => other,
    };
    let parsed = setup_keys(input)?;
    let config_before = crate::config::file::snapshot(file)?;
    let current = match &config_before.bytes {
        Some(b) => {
            String::from_utf8(b.clone()).map_err(|_| format!("{} is not UTF-8", file.display()))?
        }
        None => String::new(),
    };
    let mut text = current.clone();
    let mut reported_keys = Vec::with_capacity(parsed.entries.len() + 1);
    let mut changed_keys = Vec::with_capacity(parsed.entries.len() + 1);
    for (key, rendered) in &parsed.entries {
        reported_keys.push(*key);
        let next = crate::config::file::set_phone_setting(&text, key, rendered)?;
        if next != text {
            changed_keys.push(*key);
            text = next;
        }
    }
    let probe = parse_candidate(&text)?;
    if probe.phone.refused.iter().any(|e| e.path == "phone") {
        return Err("[phone] must be a table".into());
    }
    refused_given(&probe, &reported_keys)?;
    let secrets = plan_secrets(file, input, openai_key, &probe)?;
    let ps = &probe.phone.settings;

    // Phone turns on once it can work: numbers, hours and both keys (unless he said off). A key
    // this setup writes stands for its file; otherwise the file there must read as that key, so an
    // empty, damaged or unreadable file, or one holding other text, is not one.
    let valid_key =
        |field: &str, label: &str, path: &std::path::Path, reads: fn(&std::path::Path) -> bool| {
            !probe.phone.refused.iter().any(|e| e.path == field)
                && (secrets.iter().any(|s| s.label == label) || reads(path))
        };
    let carrier_ready = match ps.carrier {
        Carrier::Twilio => valid_key(
            "phone.twilio_file",
            "Twilio key",
            &ps.twilio_path(file),
            |path| twilio::Credentials::read(path).is_ok(),
        ),
        Carrier::KoreaAiTel => valid_key(
            "phone.koreaaitel_file",
            "한국AI통신 key",
            &ps.koreaaitel_path(file),
            |path| koreaaitel::Credentials::read(path).is_ok(),
        ),
    };
    let ready = ps.to.is_some()
        && ps.from.is_some()
        && ps.hours.call.is_some()
        && carrier_ready
        && valid_key("phone.key_file", "OpenAI key", &ps.key_path(file), |path| {
            crate::relay::intake::read_secret(path).is_ok_and(|key| is_openai_key(&key))
        });
    let on = parsed.explicit_enabled.unwrap_or(ready || ps.enabled);
    if on != ps.enabled || parsed.explicit_enabled.is_some() {
        reported_keys.push("enabled");
        let next = crate::config::file::set_phone_setting(
            &text,
            "enabled",
            if on { "true" } else { "false" },
        )?;
        if next != text {
            changed_keys.push("enabled");
            text = next;
        }
        parse_candidate(&text)?;
    }
    let config_changed = text != current;
    if config_changed {
        config_before.check_size(file, text.as_bytes())?;
    }
    Ok(SetupPlan {
        secrets,
        reported_keys,
        changed_keys,
        config_before,
        config_text: text,
        config_changed,
    })
}

fn with_changed(changed: &[&str], unconfirmed: &[&str], error: &str) -> String {
    let mut out = String::new();
    if !changed.is_empty() {
        let _ = write!(out, "saved before failure: {}; ", changed.join(", "));
    }
    if !unconfirmed.is_empty() {
        let _ = write!(out, "unconfirmed: {}; ", unconfirmed.join(", "));
    }
    out + &crate::sys::secrets::mask_all(error)
}

/// Publishes one planned file. Once its write began, a failure names it by what the file now
/// holds: the bytes it had (not named), the planned bytes (saved) or anything else (unconfirmed),
/// so another writer's edit or an unreadable file is never reported as this save.
fn publish_planned(
    publish: &impl Fn(&std::path::Path, &Snapshot, &[u8]) -> Result<(), PublishError>,
    path: &std::path::Path,
    before: &Snapshot,
    bytes: &[u8],
    labels: &[&'static str],
    changed: &mut Vec<&'static str>,
) -> Result<(), String> {
    let error = match publish(path, before, bytes) {
        Ok(()) => {
            changed.extend_from_slice(labels);
            return Ok(());
        }
        Err(PublishError::Refused(error)) => return Err(with_changed(changed, &[], &error)),
        Err(PublishError::Unconfirmed(error)) => error,
    };
    match before.reread(path) {
        Ok(now) if now == *before => Err(with_changed(changed, &[], &error)),
        Ok(now) if now.bytes.as_deref() == Some(bytes) => {
            changed.extend_from_slice(labels);
            Err(with_changed(changed, &[], &error))
        }
        _ => Err(with_changed(changed, labels, &error)),
    }
}

/// Publishes the planned files atomically, stopping on the first failure and naming what changed.
fn apply_setup(
    file: &std::path::Path,
    plan: &SetupPlan,
    publish: impl Fn(&std::path::Path, &Snapshot, &[u8]) -> Result<(), PublishError>,
    changed: &mut Vec<&'static str>,
) -> Result<(), String> {
    for secret in &plan.secrets {
        if secret.before.bytes.as_deref() == Some(secret.bytes.as_slice()) {
            crate::config::file::check_unchanged(&secret.path, &secret.before)
                .map_err(|e| with_changed(changed, &[], &e))?;
        } else {
            // Learned before the write so any error naming the value is masked too.
            if !secret.secret.is_empty() {
                crate::sys::secrets::learn(&secret.secret);
            }
            publish_planned(
                &publish,
                &secret.path,
                &secret.before,
                &secret.bytes,
                &[secret.label],
                changed,
            )?;
        }
    }
    if plan.config_changed {
        publish_planned(
            &publish,
            file,
            &plan.config_before,
            plan.config_text.as_bytes(),
            &plan.changed_keys,
            changed,
        )?;
    } else {
        crate::config::file::check_unchanged(file, &plan.config_before)
            .map_err(|e| with_changed(changed, &[], &e))?;
    }
    Ok(())
}

async fn commit_setup<F, Fut>(
    file: &std::path::Path,
    plan: &SetupPlan,
    reload: F,
) -> Result<(), String>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<usize, String>>,
{
    let mut changed = Vec::new();
    apply_setup(
        file,
        plan,
        crate::config::file::publish_reporting,
        &mut changed,
    )?;
    if let Err(e) = reload().await {
        let e = crate::sys::secrets::mask_all(&e);
        return Err(if plan.config_changed {
            format!("saved: {}; reload failed: {e}", changed.join(", "))
        } else if changed.is_empty() {
            format!("reload failed: {e}")
        } else {
            format!(
                "saved: {} (config unchanged); reload failed: {e}",
                changed.join(", ")
            )
        });
    }
    Ok(())
}

/// Plans and commits one setup in `turn`, so a concurrent setup that gives the other key plans
/// only after this one's files and reload, and turns phone on once both keys are there.
async fn save_setup<F, Fut>(
    turn: &tokio::sync::Mutex<()>,
    file: &std::path::Path,
    input: &Value,
    reload: F,
) -> Result<SetupPlan, String>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<usize, String>>,
{
    let _turn = turn.lock().await;
    let plan = plan_setup(file, input).map_err(|e| crate::sys::secrets::mask_all(&e))?;
    commit_setup(file, &plan, reload).await?;
    Ok(plan)
}

/// `phone.setup`: on the owner's word, saves what he gave and reports what is still missing.
async fn setup(hub: &Hub, input: &Value) -> Result<String, String> {
    let word = super::owner::word(&hub.store, input).await?;
    let file = hub.paths.config_file.clone();
    let plan = save_setup(&hub.phone.setup_turn, &file, input, || hub.jobs.reload()).await?;
    let saved: Vec<&str> = plan.secrets.iter().map(|s| s.label).collect();
    let mut out = format!(
        "saved on {}: {}{}",
        word.tag(),
        if saved.is_empty() {
            String::new()
        } else {
            format!("{} (owner-only files); ", saved.join(", "))
        },
        if plan.reported_keys.is_empty() {
            "no settings".to_string()
        } else {
            plan.reported_keys.join(", ")
        }
    );
    if !saved.is_empty() {
        out.push_str(
            "\nKeys were in a chat message: ask the owner to delete that message now (replies are \
             masked, but his message stays in the channel).",
        );
    }
    out.push('\n');
    out.push_str(&status(hub).await?);
    Ok(out)
}

fn carrier_provider(provider: &str) -> Result<&'static str, String> {
    match provider.trim().to_ascii_lowercase().as_str() {
        "twilio" => Ok("twilio"),
        "koreaaitel" => Ok("koreaaitel"),
        _ => Err("provider: twilio or koreaaitel".into()),
    }
}

/// The owner's room as `<relay>:<room>`, from `discord:<room>` or a message reference.
fn room_of(text: &str) -> Option<String> {
    if let Some((relay, room, _)) = super::owner::cited(text) {
        return Some(format!("{relay}:{room}"));
    }
    let (relay, room) = text.trim().split_once(':')?;
    let relay = relay.trim().to_ascii_lowercase();
    let room = room.trim();
    (matches!(relay.as_str(), "discord" | "telegram" | "slack")
        && !room.is_empty()
        && !room.contains(|c: char| c.is_whitespace() || c == '/'))
    .then(|| format!("{relay}:{room}"))
}

/// `phone.call`.
async fn call(hub: &Arc<Hub>, input: &Value) -> Result<String, String> {
    let config = hub.config();
    let settings = config.phone.on().ok_or_else(|| {
        "phone is not set up: run the setup with the owner (phone.status shows what is missing)"
            .to_string()
    })?;
    if p::NUMBER.raw(input).is_some() {
        let number = p::NUMBER.some(input)?;
        return call_other(hub, &config, settings, input, number).await;
    }
    let ask = Ask {
        question: p::QUESTION.need(input, 2000, false)?.to_string(),
        options: p::OPTIONS.list(input),
        callee: None,
        incoming: None,
    };
    if ask.options.len() > 9 {
        return Err("options: at most 9".into());
    }
    let urgent = p::URGENT
        .flag(input)
        .then(|| p::REASON.text(input).unwrap_or_default().to_string());
    if urgent
        .as_deref()
        .is_some_and(|r| r.trim().chars().count() < 10)
    {
        return Err(
            "urgent: give the reason (what is lost by waiting), at least 10 characters".into(),
        );
    }
    let at = jiff::Zoned::now().with_time_zone(zone(settings));
    let id = new_id();
    // The owner's own request for a call now (a test call, "call me") passes the hours.
    if p::MESSAGE.text(input).is_some() {
        let word = super::owner::word(&hub.store, input).await?;
        return start(
            hub,
            &config,
            settings,
            &id,
            &ask,
            &format!("requested by {}", word.tag()),
            at.date(),
        );
    }
    if settings.escalate_after.is_zero() {
        return match decide(settings, &at, urgent.as_deref()) {
            Decision::Call => {
                let why =
                    urgent.map_or_else(|| "blocking question".into(), |r| format!("urgent: {r}"));
                start(hub, &config, settings, &id, &ask, &why, at.date())
            }
            Decision::Wait(why, next) => Err(format!(
                "no call: {why}. Next call time: {}. Ask in the channel and set a timer for then",
                when(next.as_ref())
            )),
        };
    }
    let room = p::ROOM.text(input).and_then(room_of).ok_or(
        "room: the room where you asked the owner this question (discord:<room>); a call follows \
         only after escalate_after without his answer there. Ask in the channel first",
    )?;
    let due = now_ms() + i64::try_from(settings.escalate_after.as_millis()).unwrap_or(i64::MAX / 2);
    let pending = Pending {
        id: id.clone(),
        ask,
        room: room.clone(),
        asked_ms: now_ms(),
        due_ms: due,
        urgent,
    };
    let list = {
        let mut s = hub.phone.state();
        if s.pending.len() >= PENDING_MAX {
            return Err(format!(
                "{PENDING_MAX} escalations are already waiting; cancel some first"
            ));
        }
        s.pending.push(pending);
        s.pending.clone()
    };
    hub.phone.save(&list);
    let due_at = jiff::Timestamp::from_millisecond(due)
        .ok()
        .map(|t| t.to_zoned(zone(settings)));
    Ok(format!(
        "escalation {id} set: if the owner does not answer in {room}, Cataly calls him at {} \
         (escalate_after {}), within his call hours. Any owner message in that room drops it; \
         phone.cancel drops it too",
        when(due_at.as_ref()),
        span(settings.escalate_after)
    ))
}

/// `phone.cancel`.
fn cancel(hub: &Hub, input: &Value) -> Result<String, String> {
    let id = p::ID.text(input);
    let (dropped, list) = {
        let mut s = hub.phone.state();
        let before = s.pending.len();
        s.pending.retain(|p| id.is_some_and(|id| p.id != id));
        (before - s.pending.len(), s.pending.clone())
    };
    hub.phone.save(&list);
    match (dropped, id) {
        (0, Some(id)) => Err(format!("no escalation {id} is waiting")),
        (0, None) => Ok("no escalation was waiting".into()),
        (n, _) => Ok(format!(
            "{n} escalation(s) dropped; a call already running is not ended"
        )),
    }
}

/// Runs one `phone.*` op.
pub(crate) async fn op(hub: &Arc<Hub>, op: &str, input: &Value) -> Result<String, String> {
    match op {
        "phone.status" => status(hub).await,
        "phone.setup" => setup(hub, input).await,
        "phone.call" => call(hub, input).await,
        "phone.cancel" => cancel(hub, input),
        other => Err(format!("unknown op {other}; see the tool description")),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const FAKE_SID: &str = concat!("AC", "0123456789abcdef", "0123456789abcdef");
    const FAKE_TOKEN: &str = "fedcba9876543210fedcba9876543210";
    const FAKE_KAT_ID: &str = "acc_fake_0000";
    const FAKE_KAT_KEY: &str = "kat-fake-secret-0000";
    const FAKE_OPENAI: &str = "sk-fake-openai-phone-key-00000000";

    fn settings(call: &[&str], avoid: &[&str], never: &[&str]) -> PhoneSettings {
        let all = |l: &[&str]| l.iter().map(|w| Window::parse(w).unwrap()).collect();
        let mut s = PhoneSettings::default();
        s.hours.call = Some(all(call));
        s.hours.avoid = all(avoid);
        s.hours.never = all(never);
        s
    }

    fn at(text: &str) -> jiff::Zoned {
        text.parse().unwrap()
    }

    #[test]
    fn only_a_matching_caller_id_can_leave_a_message_and_one_call_at_a_time() {
        let mut s = PhoneSettings {
            carrier: Carrier::KoreaAiTel,
            inbound: true,
            to: Some("+821000000100".into()),
            ..PhoneSettings::default()
        };
        assert_eq!(answer_for(&s, "01000000100", false), Answer::Take);
        assert_eq!(answer_for(&s, "+82 10-0000-0100", false), Answer::Take);
        assert_eq!(answer_for(&s, "01000000100", true), Answer::Refuse);
        assert_eq!(answer_for(&s, "01000000199", false), Answer::Refuse);
        assert_eq!(answer_for(&s, "", false), Answer::Refuse);
        s.to = None;
        assert_eq!(answer_for(&s, "01000000100", false), Answer::Refuse);
    }

    #[test]
    fn owner_reload_changes_intake_without_reconnecting_the_number() {
        use crate::relay::http::Base;

        let mut opened = Config::default();
        opened.phone.settings = PhoneSettings {
            enabled: true,
            carrier: Carrier::KoreaAiTel,
            inbound: true,
            from: Some("+827000000111".into()),
            to: Some("+821000000100".into()),
            koreaaitel_base: Base::parse("https://example.com/one").unwrap(),
            ..PhoneSettings::default()
        };
        let mut now = opened.clone();
        now.phone.settings.to = Some("+821000000199".into());
        let key = line_key(&opened).unwrap();
        assert_eq!(line_key(&now), Some(key));
        let current = wants_line(&now).unwrap();
        assert_eq!(answer_for(current, "01000000100", false), Answer::Refuse);
        assert_eq!(answer_for(current, "01000000199", false), Answer::Take);

        now.phone.settings.koreaaitel_file = Some("other.key".into());
        assert_ne!(line_key(&now), Some(key));
        now.phone.settings.koreaaitel_file = None;
        now.phone.settings.koreaaitel_base = Base::parse("https://example.com/two").unwrap();
        assert_ne!(line_key(&now), Some(key));
        now.phone
            .settings
            .koreaaitel_base
            .clone_from(&opened.phone.settings.koreaaitel_base);
        now.phone.settings.from = Some("+827000000112".into());
        assert_ne!(line_key(&now), Some(key));
        now.phone.settings.inbound = false;
        assert!(wants_line(&now).is_none());
        assert!(line_key(&now).is_none());
    }

    #[test]
    fn approval_uses_a_whole_message_not_a_clipped_prefix_or_quoted_line() {
        let number = "+15555550199";
        let prefix = format!("APPROVE PHONE {number}: ");
        let purpose = "a".repeat(498 - prefix.len());
        assert!(approves_call(
            &format!("{prefix}{purpose}"),
            number,
            &purpose
        ));
        let clipped = format!("{purpose}a");
        assert!(!approves_call(
            &format!("{prefix}{clipped}"),
            number,
            &clipped
        ));
        assert!(!approves_call(
            &format!("{prefix}{purpose}\nDo not call yet."),
            number,
            &purpose
        ));
        assert!(!approves_call(
            &format!("> {prefix}{purpose}"),
            number,
            &purpose
        ));
    }

    #[test]
    fn calls_to_other_people_keep_their_quiet_hours_and_refuse_bad_targets() {
        let mut s = PhoneSettings {
            to: Some("+821000000100".into()),
            from: Some("+827000000111".into()),
            zone: Some("Asia/Seoul".into()),
            ..PhoneSettings::default()
        };
        // Quiet hours, by default 21:00-09:00 where the person is.
        for (time, quiet) in [
            ("22:30", true),
            ("08:59", true),
            ("09:00", false),
            ("20:59", false),
        ] {
            let t = at(&format!("2026-12-10T{time}:00+09:00[Asia/Seoul]"));
            assert_eq!(quiet_for_callee(&s, &t).is_err(), quiet, "{time}");
        }
        let next = quiet_for_callee(&s, &at("2026-12-10T22:30:00+09:00[Asia/Seoul]"))
            .unwrap_err()
            .unwrap();
        assert_eq!(next.strftime("%d %H:%M").to_string(), "11 09:00");
        // Their zone: the owner's in his own country; abroad it must be given.
        assert_eq!(
            callee_zone(&s, "+821000000199", None).unwrap().iana_name(),
            Some("Asia/Seoul")
        );
        assert!(callee_zone(&s, "+442079460199", None).is_err());
        assert_eq!(
            (calling_code("+15555550100"), calling_code("+447700900123")),
            ("1", "44")
        );
        assert_eq!(calling_code("+85255550199"), "852");
        assert!(callee_zone(&s, "+442079460199", Some("Europe/London")).is_ok());
        // Targets and instructions.
        let purpose = "Ask whether the 7 pm table for two is free.";
        assert!(check_callee(&s, "+821000000199", purpose).is_ok());
        assert!(
            check_callee(&s, "+821000000100", purpose).is_err(),
            "the owner's own phone"
        );
        assert!(
            check_callee(&s, "+827000000111", purpose).is_err(),
            "Cataly's own number"
        );
        assert!(
            check_callee(&s, "01000000199", purpose).is_err(),
            "not E.164"
        );
        assert!(
            check_callee(&s, "+821000000199", "hi").is_err(),
            "no real instructions"
        );
        s.others_daily_calls = 0;
        assert!(
            check_callee(&s, "+821000000199", purpose).is_err(),
            "turned off"
        );
    }

    #[test]
    fn calls_to_other_people_have_their_own_daily_cap() {
        let dir = crate::sys::fs::tests::scratch("phone-cap");
        let phone = Phone::new(&dir);
        let s = PhoneSettings {
            daily_calls: 1,
            others_daily_calls: 2,
            ..PhoneSettings::default()
        };
        let day = jiff::civil::date(2026, 12, 10);
        assert!(phone.count(&s, day, false));
        assert!(!phone.count(&s, day, false));
        assert!(phone.count(&s, day, true) && phone.count(&s, day, true));
        assert!(!phone.count(&s, day, true));
        assert!(phone.count(&s, day.tomorrow().unwrap(), true));
    }

    #[test]
    fn never_hours_refuse_and_name_the_next_call_time() {
        let s = settings(
            &["daily 09:00-21:00"],
            &["daily 21:00-23:00"],
            &["daily 23:00-09:00"],
        );
        // Thursday 2026-12-10 02:00 in Seoul.
        let night = at("2026-12-10T02:00:00+09:00[Asia/Seoul]");
        match decide(&s, &night, Some("the release window closes in ten minutes")) {
            Decision::Wait(why, Some(next)) => {
                assert!(why.contains("never"), "{why}");
                assert_eq!(next.to_string(), "2026-12-10T09:00:00+09:00[Asia/Seoul]");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn avoid_hours_need_an_urgent_reason() {
        let s = settings(&["daily 09:00-21:00"], &["daily 21:00-23:00"], &[]);
        let evening = at("2026-12-10T22:00:00+09:00[Asia/Seoul]");
        assert!(matches!(decide(&s, &evening, None), Decision::Wait(..)));
        assert!(
            matches!(decide(&s, &evening, Some("soon")), Decision::Wait(..)),
            "a reason, not a word"
        );
        assert_eq!(
            decide(&s, &evening, Some("the payment link expires at 23:00")),
            Decision::Call
        );
        assert_eq!(
            decide(&s, &at("2026-12-10T10:00:00+09:00[Asia/Seoul]"), None),
            Decision::Call
        );
    }

    #[test]
    fn rooms_are_read_from_a_room_or_a_message_reference() {
        assert_eq!(room_of("discord:123").as_deref(), Some("discord:123"));
        assert_eq!(room_of("discord:123/456").as_deref(), Some("discord:123"));
        assert_eq!(room_of("[discord 123/456]").as_deref(), Some("discord:123"));
        assert_eq!(room_of("irc:1"), None);
        assert_eq!(room_of("discord:"), None);
    }

    #[test]
    fn escalations_survive_a_restart() {
        let dir = crate::sys::fs::tests::scratch("phone-pending");
        let phone = Phone::new(&dir);
        let p = Pending {
            id: "e1".into(),
            ask: Ask {
                question: "Ship it?".into(),
                options: vec!["1 yes".into()],
                callee: None,
                incoming: None,
            },
            room: "discord:1".into(),
            asked_ms: 1,
            due_ms: 2,
            urgent: None,
        };
        phone.save(std::slice::from_ref(&p));
        let again = Phone::new(&dir);
        assert_eq!(again.state().pending, vec![p]);
    }

    #[test]
    fn phone_inputs_normalize_numbers_zones_windows_providers_and_rooms() {
        assert_eq!(
            normalized_number("\u{202a}+82\u{00a0}(10).0000-0199\u{202c}"),
            "+821000000199"
        );

        let s = PhoneSettings {
            others_daily_calls: 5,
            to: Some("+1-555-555-0100".into()),
            from: Some("+1-555-555-0101".into()),
            ..PhoneSettings::default()
        };

        assert_eq!(
            callee_zone(&s, "+15555550199", Some(" Europe/London ")).unwrap(),
            jiff::tz::TimeZone::get("Europe/London").unwrap()
        );
        assert!(callee_zone(&s, "+1 (555) 555-0199", Some("   ")).is_err());
        assert_eq!(
            callee_zone(&s, "+1 (555) 555-0199", None).unwrap(),
            zone(&s)
        );

        assert!(check_callee(&s, "+1 (555) 555-0100", "confirm appointment").is_err());
        assert!(check_callee(&s, "+1 (555) 555-0101", "confirm appointment").is_err());
        assert!(check_callee(&s, "+1 (555) 555-0199", "confirm appointment").is_ok());

        let dial = check_callee(&s, "+82 10-0000-0199", "confirm delivery").unwrap();
        assert_eq!(dial, "+821000000199");
        assert!(approves_call(
            "APPROVE PHONE \u{202a}+82\u{00a0}10.0000.0199\u{202c}: confirm delivery",
            &dial,
            "confirm delivery"
        ));

        assert_eq!(
            windows("call_hours", &[" mon-fri 09:00-18:00 ".into()]).unwrap(),
            crate::config::file::string_list(&["mon,tue,wed,thu,fri 09:00-18:00"])
        );
        assert!(windows("call_hours", &["   ".into()]).is_err());
        assert_eq!(carrier_provider(" Twilio ").as_deref(), Ok("twilio"));
        assert_eq!(
            carrier_provider(" KoreaAITel ").as_deref(),
            Ok("koreaaitel")
        );
        assert_eq!(room_of(" Discord : 12345 "), Some("discord:12345".into()));
    }

    fn assert_no_secret_leak(text: &str) {
        for secret in [
            FAKE_SID,
            FAKE_TOKEN,
            FAKE_KAT_ID,
            FAKE_KAT_KEY,
            FAKE_OPENAI,
            "bad-openai-secret",
        ] {
            assert!(!text.contains(secret), "leaked {secret} in: {text}");
        }
    }

    fn ordered<T>(items: &[T], reverse: bool) -> Vec<&T> {
        if reverse {
            items.iter().rev().collect()
        } else {
            items.iter().collect()
        }
    }

    fn write_case_config(root: &std::path::Path, name: &str, initial: Option<&str>) -> PathBuf {
        let case_dir = root.join(name);
        crate::sys::fs::ensure_private_dir(&case_dir).unwrap();
        let file = case_dir.join("config.toml");
        if let Some(text) = initial {
            crate::sys::fs::create_atomic(&file, text.as_bytes()).unwrap();
        }
        file
    }

    async fn assert_setup_preserves_spellings(dir: &std::path::Path) {
        let valid_forms = [
            (
                Some("[phone] # head\nzone = \"UTC\" # tail\n"),
                "[phone] # head",
                Some("# tail"),
                true,
            ),
            (
                Some("[ phone ] # head\nzone = \"UTC\" # tail\n"),
                "[ phone ] # head",
                Some("# tail"),
                false,
            ),
            (
                Some("[\"phone\"] # head\r\n\"zone\" = 'UTC' # tail\r\n"),
                "[\"phone\"] # head",
                Some("# tail"),
                false,
            ),
            (
                Some("phone.zone = \"UTC\" # tail\n"),
                "phone.",
                Some("# tail"),
                false,
            ),
            (
                Some("phone = { zone = \"UTC\" } # tail\n"),
                "phone = {",
                Some("# tail"),
                false,
            ),
            (None, "[phone]", None, true),
        ];
        let req = json!({
            "zone": "Asia/Seoul",
            "to": "+1 (555) 555-0100",
            "openai_key": FAKE_OPENAI,
        });
        for reverse in [false, true] {
            for (step, form) in ordered(&valid_forms, reverse).into_iter().enumerate() {
                let &(initial, marker, comment, canonical_header) = form;
                let name = format!("valid-{reverse}-{step}");
                let file = write_case_config(dir, &name, initial);
                let plan = plan_setup(&file, &req).unwrap();
                commit_setup(&file, &plan, || async { Ok(0) })
                    .await
                    .unwrap();

                let saved = std::fs::read_to_string(&file).unwrap();
                let loaded = crate::config::load(&file).unwrap();
                assert_eq!(loaded.phone.settings.zone.as_deref(), Some("Asia/Seoul"));
                assert_eq!(loaded.phone.settings.to.as_deref(), Some("+15555550100"));
                assert!(!loaded.phone.settings.enabled);
                assert!(saved.contains(marker), "{saved}");
                if let Some(comment) = comment {
                    assert!(saved.contains(comment), "{saved}");
                }
                if !canonical_header {
                    assert!(!saved.contains("[phone]"), "duplicate table in {saved}");
                }
                let key_path = file.parent().unwrap().join("secrets/phone-key");
                let key_bytes = crate::sys::fs::read_private(&key_path, SECRET_MAX)
                    .unwrap()
                    .unwrap();
                assert_eq!(key_bytes, format!("{FAKE_OPENAI}\n").into_bytes());

                let retry = plan_setup(&file, &req).unwrap();
                assert!(!retry.config_changed);
                assert_eq!(retry.changed_keys.len(), 0, "{:?}", retry.changed_keys);
                commit_setup(&file, &retry, || async { Ok(0) })
                    .await
                    .unwrap();
                assert_eq!(std::fs::read_to_string(&file).unwrap(), saved);
            }
        }
    }

    fn assert_setup_rejected(dir: &std::path::Path, cases: &[(Option<&str>, Value)]) {
        for reverse in [false, true] {
            for (step, (initial, req)) in ordered(cases, reverse).into_iter().enumerate() {
                let name = format!("invalid-{reverse}-{step}");
                let file = write_case_config(dir, &name, *initial);
                let before = crate::config::file::snapshot(&file).unwrap();
                let err = plan_setup(&file, req).err().unwrap();
                assert_no_secret_leak(&err);
                assert_eq!(crate::config::file::snapshot(&file).unwrap(), before);
                assert!(
                    !file.parent().unwrap().join("secrets").exists(),
                    "case {step} wrote secrets"
                );
            }
        }
    }

    fn assert_invalid_setup_writes_nothing(dir: &std::path::Path) {
        const CONFIG_MAX: usize = 1024 * 1024;
        let base = Some("[phone]\nzone = \"UTC\"\n");
        let mut almost_full = String::from("[phone]\nzone = \"UTC\"\n#");
        almost_full.extend(std::iter::repeat_n('x', CONFIG_MAX - almost_full.len() - 2));
        let big_secret = format!("sk-{}", "a".repeat(65_536));
        let with_zone = |extra: Value| {
            let mut req = json!({"zone": "Asia/Seoul"});
            for (k, v) in extra.as_object().unwrap() {
                req[k] = v.clone();
            }
            req
        };
        let cases = [
            (
                Some("[phone\nzone = \"UTC\"\n"),
                with_zone(json!({"account_sid": FAKE_SID, "auth_token": FAKE_TOKEN})),
            ),
            (
                Some("[phone]\nunknown_key = 1\nzone = \"UTC\"\n"),
                with_zone(json!({"openai_key": FAKE_OPENAI})),
            ),
            (
                Some("phone = \"not-a-table\"\n"),
                json!({"openai_key": FAKE_OPENAI}),
            ),
            (
                Some("[phone]\ntwilio_file = \"relative/twilio\"\n"),
                json!({"account_sid": FAKE_SID, "auth_token": FAKE_TOKEN}),
            ),
            (
                Some("[ phone ]\nzone = \"UTC\"\n"),
                json!({
                    "account_sid": FAKE_SID,
                    "auth_token": FAKE_TOKEN,
                    "openai_key": FAKE_OPENAI,
                    "zone": "Mars/Base",
                }),
            ),
            (
                Some("phone.zone = \"UTC\"\n"),
                json!({"account_id": FAKE_KAT_ID, "api_key": FAKE_KAT_KEY, "to": "12345"}),
            ),
            (
                Some("phone = { zone = \"UTC\" }\n"),
                json!({"openai_key": FAKE_OPENAI, "call_hours": ["not a window"]}),
            ),
            (
                base,
                with_zone(json!({
                    "account_sid": FAKE_SID,
                    "auth_token": FAKE_TOKEN,
                    "openai_key": "bad-openai-secret",
                })),
            ),
            (
                base,
                with_zone(json!({
                    "account_id": FAKE_KAT_ID,
                    "api_key": FAKE_KAT_KEY,
                    "openai_key": "sk-bad key",
                })),
            ),
            (
                base,
                with_zone(json!({"account_sid": FAKE_SID, "openai_key": FAKE_OPENAI})),
            ),
            (
                base,
                with_zone(json!({"account_id": FAKE_KAT_ID, "openai_key": FAKE_OPENAI})),
            ),
            (
                base,
                with_zone(json!({
                    "account_sid": FAKE_SID,
                    "auth_token": FAKE_TOKEN,
                    "openai_key": big_secret,
                })),
            ),
            (
                Some(almost_full.as_str()),
                json!({"openai_key": FAKE_OPENAI, "to": "+15555550100"}),
            ),
        ];
        assert_setup_rejected(dir, &cases);
    }

    #[tokio::test]
    async fn phone_setup_preserves_toml_spellings_and_writes_nothing_when_validation_fails() {
        let dir = crate::sys::fs::tests::scratch("phone-setup-spellings");
        assert_setup_preserves_spellings(&dir).await;
        assert_invalid_setup_writes_nothing(&dir);
    }

    /// A value the config only refuses (not a load error) fails the setup that gave it, before
    /// any file is written; refusals of fields the setup left alone do not block the rest.
    #[tokio::test]
    async fn phone_setup_refuses_the_fields_it_made_invalid_and_nothing_else() {
        let dir = crate::sys::fs::tests::scratch("phone-setup-refused");
        let twilio_inbound = Some("[phone]\ninbound = true\n");
        let kat_inbound = Some("[phone]\nprovider = \"koreaaitel\"\ninbound = true\n");
        let long = format!("{FAKE_OPENAI}{}", "x".repeat(301));
        let many: Vec<String> = (0..21).map(|i| format!("line {i}")).collect();
        let rejected = [
            (
                None,
                json!({"zone": "Asia/Seoul", "call_for": [long], "openai_key": FAKE_OPENAI}),
                "phone.call_for",
            ),
            (
                None,
                json!({"skip_for": many, "openai_key": FAKE_OPENAI}),
                "phone.skip_for",
            ),
            (
                None,
                json!({
                    "skip_for": ["bell\u{7}"],
                    "account_sid": FAKE_SID,
                    "auth_token": FAKE_TOKEN,
                }),
                "phone.skip_for",
            ),
            (
                None,
                json!({"inbound": true, "openai_key": FAKE_OPENAI}),
                "phone.inbound",
            ),
            (
                twilio_inbound,
                json!({"inbound": true, "openai_key": FAKE_OPENAI}),
                "phone.inbound",
            ),
            (
                kat_inbound,
                json!({"provider": "twilio", "openai_key": FAKE_OPENAI}),
                "phone.inbound",
            ),
        ];
        let cases: Vec<(Option<&str>, Value)> =
            rejected.iter().map(|(i, r, _)| (*i, r.clone())).collect();
        assert_setup_rejected(&dir, &cases);
        for (step, (initial, req, field)) in rejected.iter().enumerate() {
            let file = write_case_config(&dir, &format!("named-{step}"), *initial);
            let err = plan_setup(&file, req).err().unwrap();
            assert!(err.starts_with(&format!("{field}: ")), "{err}");
        }

        let accepted: [(Option<&str>, Value, &[&str]); 2] = [
            (
                Some("[phone]\nenabled = true\nlanguage = \"fr\"\n"),
                json!({
                    "call_for": ["finished builds"],
                    "skip_for": ["chit-chat"],
                    "openai_key": FAKE_OPENAI,
                }),
                &["phone.language", "phone.to"],
            ),
            (
                twilio_inbound,
                json!({"zone": "Asia/Seoul", "openai_key": FAKE_OPENAI}),
                &["phone.inbound"],
            ),
        ];
        for (step, (initial, req, kept)) in accepted.iter().enumerate() {
            let file = write_case_config(&dir, &format!("partial-{step}"), *initial);
            let plan = plan_setup(&file, req).unwrap();
            commit_setup(&file, &plan, || async { Ok(0) })
                .await
                .unwrap();
            let loaded = crate::config::load(&file).unwrap();
            for path in *kept {
                assert!(
                    loaded.phone.refused.iter().any(|e| e.path == *path),
                    "{path} not kept: {:?}",
                    loaded.phone.refused
                );
            }
            let key_path = file.parent().unwrap().join("secrets/phone-key");
            assert!(key_path.is_file(), "case {step} skipped the key");
        }
        let first = dir.join("partial-0").join("config.toml");
        let s = crate::config::load(&first).unwrap().phone.settings;
        assert_eq!(s.call_for, ["finished builds"]);
        assert_eq!(s.skip_for, ["chit-chat"]);
    }

    #[derive(Clone, Copy, Debug)]
    enum CarrierKey {
        Missing,
        ExistingCurrent,
        NewCurrent,
        ExistingOther,
        NewOther,
    }

    #[derive(Clone, Copy, Debug)]
    enum KeyPresence {
        Missing,
        Existing,
        New,
    }

    #[derive(Clone, Copy, Debug)]
    struct AutoEnabledCase {
        provider: Carrier,
        carrier_key: CarrierKey,
        openai_key: KeyPresence,
        complete: bool,
        explicit: Option<bool>,
        initial_on: bool,
    }

    fn seed_auto_enabled_fixtures(root: &std::path::Path) {
        let twilio_creds = twilio::Credentials::new(FAKE_SID, Some(FAKE_TOKEN), None)
            .unwrap()
            .file_text();
        let kat_creds = koreaaitel::Credentials::new(FAKE_KAT_ID, FAKE_KAT_KEY)
            .unwrap()
            .file_text();
        let openai_creds = format!("{FAKE_OPENAI}\n");
        for mask in 0_u8..8 {
            let folder = root.join(format!("layout-{mask}"));
            let secrets_dir = folder.join("secrets");
            crate::sys::fs::ensure_private_dir(&secrets_dir).unwrap();
            for (bit, name, text) in [
                (1_u8, "twilio", twilio_creds.as_str()),
                (2_u8, "koreaaitel", kat_creds.as_str()),
                (4_u8, "phone-key", openai_creds.as_str()),
            ] {
                if mask & bit != 0 {
                    let path = secrets_dir.join(name);
                    crate::sys::fs::create_atomic(&path, text.as_bytes()).unwrap();
                }
            }
            for provider in [Carrier::Twilio, Carrier::KoreaAiTel] {
                for complete in [false, true] {
                    for initial_on in [false, true] {
                        let name = format!(
                            "cfg-{}-{}-{}.toml",
                            provider.name(),
                            u8::from(complete),
                            u8::from(initial_on)
                        );
                        let mut text = format!(
                            "[\"phone\"]\nenabled = {initial_on}\nprovider = \"{}\"\n\
                             to = \"+15555550100\"\n",
                            provider.name()
                        );
                        if complete {
                            text.push_str(
                                "from = \"+15555550111\"\ncall_hours = [\"daily 09:00-18:00\"]\n",
                            );
                        }
                        let cfg_path = folder.join(name);
                        crate::sys::fs::create_atomic(&cfg_path, text.as_bytes()).unwrap();
                    }
                }
            }
        }
    }

    fn check_auto_enabled_case(root: &std::path::Path, c: AutoEnabledCase) {
        let existing_twilio = matches!(
            (c.provider, c.carrier_key),
            (Carrier::Twilio, CarrierKey::ExistingCurrent)
                | (Carrier::KoreaAiTel, CarrierKey::ExistingOther)
        );
        let existing_kat = matches!(
            (c.provider, c.carrier_key),
            (Carrier::KoreaAiTel, CarrierKey::ExistingCurrent)
                | (Carrier::Twilio, CarrierKey::ExistingOther)
        );
        let existing_openai = matches!(c.openai_key, KeyPresence::Existing);
        let mask = u8::from(existing_twilio)
            | (u8::from(existing_kat) << 1)
            | (u8::from(existing_openai) << 2);
        let cfg_name = format!(
            "cfg-{}-{}-{}.toml",
            c.provider.name(),
            u8::from(c.complete),
            u8::from(c.initial_on)
        );
        let file = root.join(format!("layout-{mask}")).join(cfg_name);

        let mut req = json!({"zone": "Asia/Seoul"});
        let new_twilio = matches!(
            (c.provider, c.carrier_key),
            (Carrier::Twilio, CarrierKey::NewCurrent) | (Carrier::KoreaAiTel, CarrierKey::NewOther)
        );
        let new_kat = matches!(
            (c.provider, c.carrier_key),
            (Carrier::KoreaAiTel, CarrierKey::NewCurrent) | (Carrier::Twilio, CarrierKey::NewOther)
        );
        if new_twilio {
            req["account_sid"] = json!(FAKE_SID);
            req["auth_token"] = json!(FAKE_TOKEN);
        }
        if new_kat {
            req["account_id"] = json!(FAKE_KAT_ID);
            req["api_key"] = json!(FAKE_KAT_KEY);
        }
        if matches!(c.openai_key, KeyPresence::New) {
            req["openai_key"] = json!(FAKE_OPENAI);
        }
        if let Some(flag) = c.explicit {
            req["enabled"] = json!(flag);
        }

        let plan = plan_setup(&file, &req).unwrap();
        let parsed = crate::config::parse(&plan.config_text).unwrap();
        let has_carrier = matches!(
            c.carrier_key,
            CarrierKey::ExistingCurrent | CarrierKey::NewCurrent
        );
        let has_openai = matches!(c.openai_key, KeyPresence::Existing | KeyPresence::New);
        let ready = c.complete && has_carrier && has_openai;
        let expected = c.explicit.unwrap_or(c.initial_on || ready);
        assert_eq!(parsed.phone.settings.enabled, expected, "{c:?}");
    }

    #[test]
    fn phone_setup_auto_enabled_covers_all_key_provider_and_explicit_combinations() {
        let root = crate::sys::fs::tests::scratch("phone-setup-matrix");
        seed_auto_enabled_fixtures(&root);
        let carrier_keys = [
            CarrierKey::Missing,
            CarrierKey::ExistingCurrent,
            CarrierKey::NewCurrent,
            CarrierKey::ExistingOther,
            CarrierKey::NewOther,
        ];
        let openai_keys = [
            KeyPresence::Missing,
            KeyPresence::Existing,
            KeyPresence::New,
        ];
        let mut cases = Vec::with_capacity(360);
        for provider in [Carrier::Twilio, Carrier::KoreaAiTel] {
            for carrier_key in carrier_keys {
                for openai_key in openai_keys {
                    for complete in [false, true] {
                        for explicit in [None, Some(false), Some(true)] {
                            for initial_on in [false, true] {
                                cases.push(AutoEnabledCase {
                                    provider,
                                    carrier_key,
                                    openai_key,
                                    complete,
                                    explicit,
                                    initial_on,
                                });
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(cases.len(), 360);
        for reverse in [false, true] {
            for &case in ordered(&cases, reverse) {
                check_auto_enabled_case(&root, case);
            }
        }
    }

    /// Each key's `[phone]` path setting and default file name, in the order setup writes them.
    const KEY_FILES: [(&str, &str); 3] = [
        ("twilio_file", "twilio"),
        ("koreaaitel_file", "koreaaitel"),
        ("key_file", "phone-key"),
    ];
    /// The `OpenAI` key's place in `KEY_FILES`.
    const OPENAI: usize = 2;

    /// The chosen carrier's place in `KEY_FILES`.
    fn carrier_key(provider: Carrier) -> usize {
        match provider {
            Carrier::Twilio => 0,
            Carrier::KoreaAiTel => 1,
        }
    }

    /// The text setup saves for one key.
    fn key_text(key: usize) -> String {
        match key {
            0 => twilio::Credentials::new(FAKE_SID, Some(FAKE_TOKEN), None)
                .unwrap()
                .file_text(),
            1 => koreaaitel::Credentials::new(FAKE_KAT_ID, FAKE_KAT_KEY)
                .unwrap()
                .file_text(),
            _ => format!("{FAKE_OPENAI}\n"),
        }
    }

    /// A setup that gives these keys.
    fn key_request(keys: &[usize]) -> Value {
        let mut req = json!({});
        for key in keys {
            match key {
                0 => {
                    req["account_sid"] = json!(FAKE_SID);
                    req["auth_token"] = json!(FAKE_TOKEN);
                }
                1 => {
                    req["account_id"] = json!(FAKE_KAT_ID);
                    req["api_key"] = json!(FAKE_KAT_KEY);
                }
                _ => req["openai_key"] = json!(FAKE_OPENAI),
            }
        }
        req
    }

    /// A config that lacks only the keys.
    fn phone_text(provider: Carrier, on: bool) -> String {
        format!(
            "[phone]\nenabled = {on}\nprovider = \"{}\"\nto = \"+15555550100\"\n\
             from = \"+15555550111\"\ncall_hours = [\"daily 09:00-18:00\"]\n",
            provider.name()
        )
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum OnDisk {
        Valid,
        Empty,
        /// Not text.
        Damaged,
        /// Text that is no key.
        WrongText,
        /// Text that only starts like an `OpenAI` key.
        SpacedKey,
    }

    const ON_DISK: [OnDisk; 5] = [
        OnDisk::Valid,
        OnDisk::Empty,
        OnDisk::Damaged,
        OnDisk::WrongText,
        OnDisk::SpacedKey,
    ];

    impl OnDisk {
        fn bytes(self, key: usize) -> Vec<u8> {
            match self {
                Self::Valid => key_text(key).into_bytes(),
                Self::Empty => Vec::new(),
                Self::Damaged => b"\xff\xfe\n".to_vec(),
                Self::WrongText => b"not a key\n".to_vec(),
                Self::SpacedKey => b"sk-bad key\n".to_vec(),
            }
        }
    }

    #[derive(Clone, Copy, Debug)]
    struct KeyFileCase {
        provider: Carrier,
        carrier: OnDisk,
        openai: OnDisk,
        new_carrier: bool,
        new_openai: bool,
        explicit: Option<bool>,
        initial_on: bool,
    }

    impl KeyFileCase {
        /// Cases that differ only in what the setup gives share a folder: planning writes nothing.
        fn config(self, root: &std::path::Path) -> PathBuf {
            root.join(format!(
                "{}-{:?}-{:?}",
                self.provider.name(),
                self.carrier,
                self.openai
            ))
            .join(format!("on-{}.toml", self.initial_on))
        }
    }

    fn key_file_cases() -> Vec<KeyFileCase> {
        let mut cases = Vec::new();
        for provider in [Carrier::Twilio, Carrier::KoreaAiTel] {
            for carrier in ON_DISK {
                for openai in ON_DISK {
                    for (new_carrier, new_openai) in
                        [(false, false), (true, false), (false, true), (true, true)]
                    {
                        for explicit in [None, Some(false), Some(true)] {
                            for initial_on in [false, true] {
                                cases.push(KeyFileCase {
                                    provider,
                                    carrier,
                                    openai,
                                    new_carrier,
                                    new_openai,
                                    explicit,
                                    initial_on,
                                });
                            }
                        }
                    }
                }
            }
        }
        cases
    }

    fn seed_key_file_cases(root: &std::path::Path, cases: &[KeyFileCase]) {
        for c in cases {
            if c.new_carrier || c.new_openai || c.explicit.is_some() {
                continue;
            }
            let file = c.config(root);
            let secrets_dir = file.parent().unwrap().join("secrets");
            crate::sys::fs::ensure_private_dir(&secrets_dir).unwrap();
            let text = phone_text(c.provider, c.initial_on);
            crate::sys::fs::create_atomic(&file, text.as_bytes()).unwrap();
            if c.initial_on {
                continue;
            }
            for (key, state) in [(carrier_key(c.provider), c.carrier), (OPENAI, c.openai)] {
                let path = secrets_dir.join(KEY_FILES[key].1);
                crate::sys::fs::create_atomic(&path, &state.bytes(key)).unwrap();
            }
        }
    }

    fn check_key_file_case(root: &std::path::Path, c: KeyFileCase) {
        let file = c.config(root);
        let mut given = Vec::new();
        if c.new_carrier {
            given.push(carrier_key(c.provider));
        }
        if c.new_openai {
            given.push(OPENAI);
        }
        let mut req = key_request(&given);
        if let Some(on) = c.explicit {
            req["enabled"] = json!(on);
        }
        let plan = plan_setup(&file, &req).unwrap();
        let planned: Vec<(PathBuf, Vec<u8>)> = plan
            .secrets
            .iter()
            .map(|s| (s.path.clone(), s.bytes.clone()))
            .collect();
        let secrets_dir = file.parent().unwrap().join("secrets");
        let wanted: Vec<(PathBuf, Vec<u8>)> = given
            .iter()
            .map(|&key| {
                (
                    secrets_dir.join(KEY_FILES[key].1),
                    key_text(key).into_bytes(),
                )
            })
            .collect();
        assert_eq!(planned, wanted, "{c:?}");
        let parsed = crate::config::parse(&plan.config_text).unwrap();
        let ready = (c.new_carrier || c.carrier == OnDisk::Valid)
            && (c.new_openai || c.openai == OnDisk::Valid);
        let expected = c.explicit.unwrap_or(c.initial_on || ready);
        assert_eq!(parsed.phone.settings.enabled, expected, "{c:?}");
        if c.new_carrier && c.carrier == OnDisk::Valid {
            // Giving the saved key again plans the bytes the file already holds.
            assert!(
                plan.secrets
                    .iter()
                    .any(|s| s.before.bytes.as_deref() == Some(s.bytes.as_slice())),
                "{c:?}"
            );
        }
    }

    #[test]
    fn phone_setup_turns_on_only_for_keys_that_read_or_are_planned_at_their_own_path() {
        let root = crate::sys::fs::tests::scratch("phone-setup-key-files");
        let cases = key_file_cases();
        assert_eq!(cases.len(), 1200);
        seed_key_file_cases(&root, &cases);
        for reverse in [false, true] {
            for &case in ordered(&cases, reverse) {
                check_key_file_case(&root, case);
            }
        }
    }

    /// Saves `req` and tells whether the hub was reloaded.
    async fn save_once(file: &std::path::Path, req: &Value) -> (Result<(), String>, bool) {
        let turn = tokio::sync::Mutex::new(());
        let mut reloaded = false;
        let saved = save_setup(&turn, file, req, || {
            reloaded = true;
            async { Ok(0) }
        })
        .await
        .map(drop);
        (saved, reloaded)
    }

    /// One key at a time, in both orders, over every pair of states the two files can be in: a
    /// file that is no key stays as it is and keeps phone off until its own key replaces it.
    #[tokio::test]
    async fn phone_setup_saves_each_key_alone_and_turns_on_only_once_both_files_are_keys() {
        let dir = crate::sys::fs::tests::scratch("phone-setup-one-key");
        for provider in [Carrier::Twilio, Carrier::KoreaAiTel] {
            for first_state in ON_DISK {
                for second_state in ON_DISK {
                    for reverse in [false, true] {
                        let mut keys =
                            [(carrier_key(provider), first_state), (OPENAI, second_state)];
                        if reverse {
                            keys.reverse();
                        }
                        let case =
                            format!("{provider:?}-{first_state:?}-{second_state:?}-{reverse}");
                        let text = phone_text(provider, false);
                        let file = write_case_config(&dir, &case, Some(&text));
                        let secrets_dir = file.parent().unwrap().join("secrets");
                        crate::sys::fs::ensure_private_dir(&secrets_dir).unwrap();
                        let paths = keys.map(|(key, _)| secrets_dir.join(KEY_FILES[key].1));
                        for (path, (key, state)) in paths.iter().zip(keys) {
                            crate::sys::fs::create_atomic(path, &state.bytes(key)).unwrap();
                        }
                        let [(first, _), (second, kept)] = keys;
                        for (given, other, on) in [
                            (first, kept.bytes(second), kept == OnDisk::Valid),
                            (second, key_text(second).into_bytes(), true),
                        ] {
                            let (saved, reloaded) = save_once(&file, &key_request(&[given])).await;
                            saved.unwrap();
                            assert!(reloaded, "{case}");
                            let now = paths.clone().map(|path| std::fs::read(path).unwrap());
                            assert_eq!(now, [key_text(first).into_bytes(), other], "{case}");
                            let loaded = crate::config::load(&file).unwrap();
                            assert_eq!(loaded.phone.settings.enabled, on, "{case}");
                        }
                    }
                }
            }
        }
    }

    /// Two key paths that name one file: `field`'s setting names `other`'s default file.
    #[derive(Clone, Copy, Debug)]
    struct SharedFileCase {
        provider: Carrier,
        field: usize,
        other: usize,
        /// The setting reaches the file through a `..`.
        dotted: bool,
        /// What the file holds, and for which key; `None` when it is not there yet.
        holds: Option<(OnDisk, usize)>,
    }

    /// Windows refuses every private path with a `..` before it compares them.
    const SPELLINGS: &[bool] = if cfg!(windows) {
        &[false]
    } else {
        &[false, true]
    };

    fn shared_file_cases() -> Vec<SharedFileCase> {
        let mut cases = Vec::new();
        for provider in [Carrier::Twilio, Carrier::KoreaAiTel] {
            for (field, other) in [(0, 1), (0, 2), (1, 0), (1, 2), (2, 0), (2, 1)] {
                for &dotted in SPELLINGS {
                    for holds in [
                        None,
                        Some((OnDisk::Valid, field)),
                        Some((OnDisk::Valid, other)),
                        Some((OnDisk::Empty, field)),
                        Some((OnDisk::Damaged, field)),
                        Some((OnDisk::WrongText, field)),
                        Some((OnDisk::SpacedKey, field)),
                    ] {
                        cases.push(SharedFileCase {
                            provider,
                            field,
                            other,
                            dotted,
                            holds,
                        });
                    }
                }
            }
        }
        cases
    }

    /// The case's config file and the file both keys name.
    fn seed_shared_file_case(
        root: &std::path::Path,
        index: usize,
        c: SharedFileCase,
    ) -> (PathBuf, PathBuf) {
        let folder = root.join(format!("case-{index}"));
        let secrets_dir = folder.join("secrets");
        let name = KEY_FILES[c.other].1;
        let shared = secrets_dir.join(name);
        let named = if c.dotted {
            secrets_dir.join("..").join("secrets").join(name)
        } else {
            shared.clone()
        };
        let text = format!(
            "{}{} = {}\n",
            phone_text(c.provider, false),
            KEY_FILES[c.field].0,
            crate::config::file::toml_string(&named.to_string_lossy())
        );
        let file = write_case_config(root, &format!("case-{index}"), Some(&text));
        if let Some((state, key)) = c.holds {
            crate::sys::fs::ensure_private_dir(&secrets_dir).unwrap();
            crate::sys::fs::create_atomic(&shared, &state.bytes(key)).unwrap();
        }
        (file, shared)
    }

    async fn assert_shared_save_refused(
        file: &std::path::Path,
        shared: &std::path::Path,
        req: &Value,
    ) {
        let bytes = || [file, shared].map(|path| std::fs::read(path).ok());
        let secrets_dir = file.parent().unwrap().join("secrets");
        let before = (bytes(), secrets_dir.exists());
        let (saved, reloaded) = save_once(file, req).await;
        let err = saved.unwrap_err();
        assert!(err.contains("more than one phone file"), "{err}");
        assert_no_secret_leak(&err);
        assert!(!reloaded, "reload must not run after a refused save");
        assert_eq!((bytes(), secrets_dir.exists()), before);
    }

    /// The key whose file nobody shares still saves, beside the shared file as it was.
    async fn check_unshared_key_saves(
        file: &std::path::Path,
        shared: &std::path::Path,
        c: SharedFileCase,
    ) {
        let kept = std::fs::read(shared).ok();
        let third = 3 - c.field - c.other;
        let (saved, reloaded) = save_once(file, &key_request(&[third])).await;
        saved.unwrap();
        assert!(reloaded, "{c:?}");
        assert_eq!(std::fs::read(shared).ok(), kept, "{c:?}");
        let third_path = file.parent().unwrap().join("secrets");
        let third_path = third_path.join(KEY_FILES[third].1);
        assert_eq!(
            std::fs::read_to_string(third_path).unwrap(),
            key_text(third)
        );
        let valid = |key: usize| key == third || c.holds == Some((OnDisk::Valid, key));
        let loaded = crate::config::load(file).unwrap();
        assert_eq!(
            loaded.phone.settings.enabled,
            valid(carrier_key(c.provider)) && valid(OPENAI),
            "{c:?}"
        );
    }

    /// Whichever of the two keys comes, alone or with the other, chosen carrier or not, nothing is
    /// written to a file another key's path names, nor to the config.
    #[tokio::test]
    async fn phone_setup_never_writes_a_key_over_another_keys_file_or_the_config() {
        let root = crate::sys::fs::tests::scratch("phone-setup-shared-file");
        let cases: Vec<(SharedFileCase, PathBuf, PathBuf)> = shared_file_cases()
            .into_iter()
            .enumerate()
            .map(|(i, c)| {
                let (file, shared) = seed_shared_file_case(&root, i, c);
                (c, file, shared)
            })
            .collect();
        assert_eq!(cases.len(), 84 * SPELLINGS.len());
        for reverse in [false, true] {
            for (c, file, shared) in ordered(&cases, reverse) {
                let requests = [vec![c.field], vec![c.other], vec![c.field, c.other]];
                for keys in ordered(&requests, reverse) {
                    assert_shared_save_refused(file, shared, &key_request(keys)).await;
                }
                // A setup that gives no key changes nothing and does not take one file for both.
                let before = [file, shared].map(|path| std::fs::read(path).ok());
                let (saved, reloaded) = save_once(file, &json!({})).await;
                saved.unwrap();
                assert!(reloaded, "{c:?}");
                let after = [file, shared].map(|path| std::fs::read(path).ok());
                assert_eq!(after, before, "{c:?}");
            }
        }
        for (c, file, shared) in &cases {
            check_unshared_key_saves(file, shared, *c).await;
        }

        for (key, (field, _)) in KEY_FILES.iter().enumerate() {
            for &dotted in SPELLINGS {
                let file = write_case_config(&root, &format!("config-{key}-{dotted}"), None);
                let named = if dotted {
                    file.parent().unwrap().join("secrets/../config.toml")
                } else {
                    file.clone()
                };
                let named = crate::config::file::toml_string(&named.to_string_lossy());
                let text = format!("[phone]\n{field} = {named}\n");
                crate::sys::fs::create_atomic(&file, text.as_bytes()).unwrap();
                assert_shared_save_refused(&file, &file, &key_request(&[key])).await;
            }
        }
    }

    async fn assert_partial_secret_failures(dir: &std::path::Path) {
        let req = json!({
            "account_sid": FAKE_SID,
            "auth_token": FAKE_TOKEN,
            "account_id": FAKE_KAT_ID,
            "api_key": FAKE_KAT_KEY,
            "openai_key": FAKE_OPENAI,
            "zone": "Asia/Seoul",
        });
        let initial = "phone = { zone = 'UTC' }\n";
        let twilio_text = twilio::Credentials::new(FAKE_SID, Some(FAKE_TOKEN), None)
            .unwrap()
            .file_text();
        for (tag, same_first, fail_first, expected_prefix) in [
            ("fail-first", false, true, None),
            (
                "fail-second",
                false,
                false,
                Some("saved before failure: Twilio key;"),
            ),
            ("unchanged-first", true, false, None),
        ] {
            let file = write_case_config(dir, tag, Some(initial));
            let secrets_dir = file.parent().unwrap().join("secrets");
            crate::sys::fs::ensure_private_dir(&secrets_dir).unwrap();
            if same_first {
                let path = secrets_dir.join("twilio");
                crate::sys::fs::create_atomic(&path, twilio_text.as_bytes()).unwrap();
            }
            let plan = plan_setup(&file, &req).unwrap();
            let target = if fail_first { "twilio" } else { "koreaaitel" };
            let raced = secrets_dir.join(target);
            crate::sys::fs::write_atomic(&raced, b"other-edit\n").unwrap();

            let mut reloaded = false;
            let err = commit_setup(&file, &plan, || {
                reloaded = true;
                async { Ok(0) }
            })
            .await
            .unwrap_err();
            assert!(!reloaded, "reload must not run after a write failure");
            assert_no_secret_leak(&err);
            assert!(err.contains("changed meanwhile"), "{err}");
            assert!(!err.contains("reload failed"), "{err}");
            if let Some(prefix) = expected_prefix {
                assert!(err.starts_with(prefix), "{err}");
                assert!(!err.contains("한국AI통신 key"), "{err}");
                assert!(!err.contains("OpenAI key"), "{err}");
                assert!(!err.contains("zone"), "{err}");
            } else {
                assert!(!err.contains("saved before failure"), "{err}");
            }
            assert!(!secrets_dir.join("phone-key").exists());
            assert_eq!(std::fs::read_to_string(&file).unwrap(), initial);
        }
    }

    async fn assert_config_race_and_reload_failures(dir: &std::path::Path) {
        let race_file = write_case_config(dir, "config-race", Some("[ phone ]\nzone = \"UTC\"\n"));
        let race_req = json!({"openai_key": FAKE_OPENAI, "zone": "Asia/Seoul"});
        let race_plan = plan_setup(&race_file, &race_req).unwrap();
        let theirs = "[ phone ]\nzone = \"Europe/London\"\n";
        crate::sys::fs::write_atomic(&race_file, theirs.as_bytes()).unwrap();
        let mut reloaded = false;
        let race_err = commit_setup(&race_file, &race_plan, || {
            reloaded = true;
            async { Ok(0) }
        })
        .await
        .unwrap_err();
        assert!(!reloaded);
        assert_no_secret_leak(&race_err);
        assert!(
            race_err.starts_with("saved before failure: OpenAI key;")
                && race_err.contains("changed meanwhile")
                && !race_err.contains("reload failed"),
            "{race_err}"
        );
        assert_eq!(std::fs::read_to_string(&race_file).unwrap(), theirs);

        let reload_cases = [
            (
                "config-and-key",
                json!({"openai_key": FAKE_OPENAI, "zone": "Asia/Seoul"}),
                "saved: OpenAI key, zone; reload failed:",
                FAKE_OPENAI,
            ),
            (
                "key-only",
                json!({"account_id": FAKE_KAT_ID, "api_key": FAKE_KAT_KEY}),
                "saved: 한국AI통신 key (config unchanged); reload failed:",
                FAKE_KAT_KEY,
            ),
        ];
        for reverse in [false, true] {
            for (name, req, prefix, secret_in_err) in ordered(&reload_cases, reverse) {
                let (name, prefix, secret_in_err) = (*name, *prefix, *secret_in_err);
                let tag = format!("reload-{reverse}-{name}");
                let file = write_case_config(dir, &tag, Some("phone.zone = \"UTC\"\n"));
                let plan = plan_setup(&file, req).unwrap();
                let err = commit_setup(&file, &plan, || async move {
                    Err(format!("migration broken near {secret_in_err}"))
                })
                .await
                .unwrap_err();
                assert_no_secret_leak(&err);
                assert!(err.starts_with(prefix), "got {err}, expected {prefix}");
                assert!(!err.contains("saved before failure"), "{err}");

                let retry_plan = plan_setup(&file, req).unwrap();
                let retry_err =
                    commit_setup(&file, &retry_plan, || async { Err("still broken".into()) })
                        .await
                        .unwrap_err();
                assert_eq!(retry_err, "reload failed: still broken");

                let pass_plan = plan_setup(&file, req).unwrap();
                commit_setup(&file, &pass_plan, || async { Ok(0) })
                    .await
                    .unwrap();
                let final_text = std::fs::read_to_string(&file).unwrap();
                assert_eq!(final_text.matches("zone").count(), 1, "{final_text}");
            }
        }
    }

    #[tokio::test]
    async fn phone_setup_reports_partial_writes_and_reload_failures_safely() {
        let dir = crate::sys::fs::tests::scratch("phone-setup-partial");
        assert_partial_secret_failures(&dir).await;
        assert_config_race_and_reload_failures(&dir).await;
    }

    const TURN_CONFIG: &str = "[phone]\nprovider = \"twilio\"\nto = \"+15555550100\"\n\
                               from = \"+15555550111\"\ncall_hours = [\"daily 09:00-18:00\"]\n";

    /// The config, Twilio key file and `OpenAI` key file a setup case left.
    fn turn_files(file: &std::path::Path) -> [Option<String>; 3] {
        let secrets = file.parent().unwrap().join("secrets");
        [
            file.to_path_buf(),
            secrets.join("twilio"),
            secrets.join("phone-key"),
        ]
        .map(|path| std::fs::read_to_string(path).ok())
    }

    /// Runs `first` until it waits in its reload, then polls `second`, which must neither finish
    /// nor change a file before `first`'s reload returns `reload`.
    async fn setup_turns(
        file: &std::path::Path,
        first: &Value,
        reload: Result<usize, String>,
        second: &Value,
    ) -> [Result<(), String>; 2] {
        use futures_util::FutureExt as _;

        let turn = tokio::sync::Mutex::new(());
        let (release, held) = tokio::sync::oneshot::channel::<()>();
        let holding = save_setup(&turn, file, first, || async move {
            held.await.unwrap();
            reload
        });
        let waiting = save_setup(&turn, file, second, || async { Ok(0) });
        tokio::pin!(holding, waiting);
        assert!(holding.as_mut().now_or_never().is_none());
        let during = turn_files(file);
        assert!(
            waiting.as_mut().now_or_never().is_none(),
            "a second setup ran inside the first one's turn"
        );
        assert_eq!(turn_files(file), during);
        release.send(()).unwrap();
        let (first, second) = tokio::join!(holding, waiting);
        [first.map(drop), second.map(drop)]
    }

    #[tokio::test]
    async fn concurrent_setups_of_each_key_take_turns_and_turn_phone_on() {
        let dir = crate::sys::fs::tests::scratch("phone-setup-turns");
        let key_texts = [
            twilio::Credentials::new(FAKE_SID, Some(FAKE_TOKEN), None)
                .unwrap()
                .file_text(),
            format!("{FAKE_OPENAI}\n"),
        ];
        let keys = [
            json!({"account_sid": FAKE_SID, "auth_token": FAKE_TOKEN}),
            json!({"openai_key": FAKE_OPENAI}),
        ];
        let check = |file: &std::path::Path, saved: [bool; 2], on: bool| {
            let [config, twilio_file, openai_file] = turn_files(file);
            let config = config.unwrap();
            assert_eq!(
                twilio_file.as_ref() == Some(&key_texts[0]),
                saved[0],
                "{config}"
            );
            assert_eq!(
                openai_file.as_ref() == Some(&key_texts[1]),
                saved[1],
                "{config}"
            );
            let parsed = crate::config::parse(&config).unwrap();
            assert_eq!(parsed.phone.settings.enabled, on, "{config}");
        };
        let retry = |file: PathBuf, input: Value| async move {
            let turn = tokio::sync::Mutex::new(());
            save_setup(&turn, &file, &input, || async { Ok(0) })
                .await
                .map(drop)
        };
        for reverse in [false, true] {
            let (a, b) = if reverse { (1, 0) } else { (0, 1) };
            let mut only_a = [false; 2];
            only_a[a] = true;

            let file = write_case_config(&dir, &format!("both-{reverse}"), Some(TURN_CONFIG));
            let [first, second] = setup_turns(&file, &keys[a], Ok(0), &keys[b]).await;
            first.unwrap();
            second.unwrap();
            check(&file, [true; 2], true);

            // An explicit off in the later setup still wins once both keys are there.
            let file = write_case_config(&dir, &format!("off-{reverse}"), Some(TURN_CONFIG));
            let mut off = keys[b].clone();
            off["enabled"] = json!(false);
            let [first, second] = setup_turns(&file, &keys[a], Ok(0), &off).await;
            first.unwrap();
            second.unwrap();
            check(&file, [true; 2], false);

            // A refused later setup writes nothing; its retry completes the pair.
            let file = write_case_config(&dir, &format!("refused-{reverse}"), Some(TURN_CONFIG));
            let mut bad = keys[b].clone();
            bad["zone"] = json!("Mars/Olympus");
            let [first, second] = setup_turns(&file, &keys[a], Ok(0), &bad).await;
            first.unwrap();
            assert_no_secret_leak(&second.unwrap_err());
            check(&file, only_a, false);
            retry(file.clone(), keys[b].clone()).await.unwrap();
            check(&file, [true; 2], true);

            // A failed reload ends the first turn; the next setup still sees its saved key.
            let file = write_case_config(&dir, &format!("reload-{reverse}"), Some(TURN_CONFIG));
            let [first, second] =
                setup_turns(&file, &keys[a], Err("reload broken".into()), &keys[b]).await;
            let err = first.unwrap_err();
            assert!(err.ends_with("reload failed: reload broken"), "{err}");
            second.unwrap();
            check(&file, [true; 2], true);
            retry(file.clone(), keys[a].clone()).await.unwrap();
            check(&file, [true; 2], true);
        }
    }

    /// Where an injected publish failure leaves the file it was writing.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum WriteFault {
        /// A check refused the write.
        Refused,
        /// The write failed before its rename or link.
        BeforeReplace,
        /// The rename or link landed, then the directory sync or read-back failed.
        AfterReplace,
        /// Another writer's edit is in the file.
        OtherEdit,
        /// The file no longer reads under its bound.
        Unreadable,
    }

    const OTHER_EDIT: &str = "phone = { zone = 'Europe/London' }\n";

    /// Setup's files in write order: file name, reported label and a secret the error names.
    const SETUP_FILES: [(&str, &str, &str); 4] = [
        ("twilio", "Twilio key", FAKE_TOKEN),
        ("koreaaitel", "한국AI통신 key", FAKE_KAT_KEY),
        ("phone-key", "OpenAI key", FAKE_OPENAI),
        ("config.toml", "zone", FAKE_TOKEN),
    ];

    fn inject_fault(
        fault: WriteFault,
        path: &std::path::Path,
        bytes: &[u8],
        secret: &str,
    ) -> Result<(), PublishError> {
        let error = format!("{}: injected failure near {secret}", path.display());
        let left = match fault {
            WriteFault::Refused => return Err(PublishError::Refused(error)),
            WriteFault::BeforeReplace => None,
            WriteFault::AfterReplace => Some(bytes.to_vec()),
            WriteFault::OtherEdit => Some(OTHER_EDIT.as_bytes().to_vec()),
            WriteFault::Unreadable => Some(vec![b'#'; 1024 * 1024 + 1]),
        };
        if let Some(left) = left {
            if path.exists() {
                crate::sys::fs::write_atomic(path, &left).unwrap();
            } else {
                crate::sys::fs::create_atomic(path, &left).unwrap();
            }
        }
        Err(PublishError::Unconfirmed(error))
    }

    async fn check_write_fault(dir: &std::path::Path, case: &str, fault: WriteFault, at: usize) {
        let req = json!({
            "account_sid": FAKE_SID,
            "auth_token": FAKE_TOKEN,
            "account_id": FAKE_KAT_ID,
            "api_key": FAKE_KAT_KEY,
            "openai_key": FAKE_OPENAI,
            "zone": "Asia/Seoul",
        });
        let initial = "phone = { zone = 'UTC' }\n";
        let file = write_case_config(dir, case, Some(initial));
        let secrets_dir = file.parent().unwrap().join("secrets");
        crate::sys::fs::ensure_private_dir(&secrets_dir).unwrap();
        let path_of = |name: &str| {
            if name == "config.toml" {
                file.clone()
            } else {
                secrets_dir.join(name)
            }
        };
        let (name, label, secret) = SETUP_FILES[at];
        let target = path_of(name);
        let plan = plan_setup(&file, &req).unwrap();
        let mut changed = Vec::new();
        let publish = |path: &std::path::Path, before: &Snapshot, bytes: &[u8]| {
            if path == target {
                inject_fault(fault, path, bytes, secret)
            } else {
                crate::config::file::publish_reporting(path, before, bytes)
            }
        };
        let err = apply_setup(&file, &plan, publish, &mut changed).unwrap_err();
        assert_no_secret_leak(&err);

        let mut saved: Vec<&str> = SETUP_FILES[..at].iter().map(|f| f.1).collect();
        if fault == WriteFault::AfterReplace {
            saved.push(label);
        }
        assert_eq!(changed, saved, "{case}: {err}");
        let mut expected = String::new();
        if !saved.is_empty() {
            expected = format!("saved before failure: {}; ", saved.join(", "));
        }
        if matches!(fault, WriteFault::OtherEdit | WriteFault::Unreadable) {
            expected = format!("{expected}unconfirmed: {label}; ");
        }
        let rest = err
            .strip_prefix(&expected)
            .unwrap_or_else(|| panic!("{case}: {err}"));
        assert!(rest.contains("injected failure near"), "{case}: {err}");
        assert!(!rest.contains("saved before failure"), "{case}: {err}");
        assert!(!rest.contains("unconfirmed"), "{case}: {err}");
        let target_kept = matches!(fault, WriteFault::Refused | WriteFault::BeforeReplace);
        for &(later, ..) in &SETUP_FILES[at..] {
            if later == name && !target_kept {
                continue;
            }
            if later == "config.toml" {
                assert_eq!(std::fs::read_to_string(&file).unwrap(), initial, "{case}");
            } else {
                assert!(!path_of(later).exists(), "{case}: {later}");
            }
        }

        // Once the owner repairs an unreadable file, the same request converges.
        if fault == WriteFault::Unreadable {
            crate::sys::fs::write_atomic(&target, OTHER_EDIT.as_bytes()).unwrap();
        }
        for _ in 0..2 {
            let retry = plan_setup(&file, &req).unwrap();
            commit_setup(&file, &retry, || async { Ok(0) })
                .await
                .unwrap();
        }
        let twilio = twilio::Credentials::new(FAKE_SID, Some(FAKE_TOKEN), None).unwrap();
        let kat = koreaaitel::Credentials::new(FAKE_KAT_ID, FAKE_KAT_KEY).unwrap();
        let read = |name: &str| std::fs::read_to_string(path_of(name)).unwrap();
        assert_eq!(read("twilio"), twilio.file_text(), "{case}");
        assert_eq!(read("koreaaitel"), kat.file_text(), "{case}");
        assert_eq!(read("phone-key"), format!("{FAKE_OPENAI}\n"), "{case}");
        let text = read("config.toml");
        let parsed = crate::config::parse(&text).unwrap();
        assert_eq!(
            parsed.phone.settings.zone.as_deref(),
            Some("Asia/Seoul"),
            "{text}"
        );
        assert_eq!(text.matches("zone").count(), 1, "{text}");
    }

    #[tokio::test]
    async fn phone_setup_names_what_a_failed_write_left_in_each_file() {
        let dir = crate::sys::fs::tests::scratch("phone-setup-fault");
        let faults = [
            WriteFault::Refused,
            WriteFault::BeforeReplace,
            WriteFault::AfterReplace,
            WriteFault::OtherEdit,
            WriteFault::Unreadable,
        ];
        for reverse in [false, true] {
            for (step, &fault) in ordered(&faults, reverse).into_iter().enumerate() {
                for at in 0..SETUP_FILES.len() {
                    let case = format!("fault-{reverse}-{step}-{at}");
                    check_write_fault(&dir, &case, fault, at).await;
                }
            }
        }
    }
}
