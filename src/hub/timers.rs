//! Cataly's timers: a note Cataly leaves for itself, handed back at a set time as an urgent
//! `timer.fired` event, so a sleeping Cataly wakes for it. A timer fires once (`at`: an instant or a
//! delay from now) or on a cron schedule in a named time zone. Timers are kept in the store as
//! coordination documents of kind [`TIMER`], so they outlive Cataly's OMP process and the hub.
//! Only Cataly's tool sets, lists and cancels them.
//!
//! A timer may name the owner's message it answers: while the timer lasts, that hand-off is kept
//! past its usual retention, so Cataly can still post a follow-up to it when the timer fires.
//!
//! The event is recorded before the timer is consumed or moved on, so a stop in between fires it
//! again after the restart rather than losing it. A timer due while the hub was down fires once on
//! start, saying how late it is; a cron timer then continues from its next occurrence after now.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{Mutex, Notify, watch};

use crate::host::inbox;
use crate::jobs::Jobs;
use crate::jobs::cron::{self, Cron};
use crate::jobs::event::{Emit, EventKind, Severity, one_line};
use crate::log;
use crate::params as p;
use crate::store::Store;
use crate::store::coord::{CoordDone, CoordWrite, TIMER};
use crate::store::relay::{RelayDone, RelayWrite};
use crate::sys::now_ms;

/// Timers kept at once.
const TIMERS_MAX: usize = 64;
/// The longest timer text, in characters.
const TEXT_MAX: usize = 2000;
/// How much of each note `timers` shows, in characters, so the list of 64 stays near 100 KiB at
/// most; the whole note comes with its `timer.fired` event.
const NOTE_SHOWN: usize = 500;
/// How far ahead a one-shot timer may be set, at the least and at the most.
const AHEAD_MIN_MS: i64 = 1000;
const AHEAD_MAX_MS: i64 = 366 * 86_400_000;
/// The longest cron expression, in characters.
const CRON_MAX: usize = 100;
/// Longest single sleep, so a wall-clock jump (a laptop waking up) is noticed within a minute.
const SLEEP_MAX: Duration = Duration::from_secs(60);
/// Lateness worth telling.
const LATE_MS: i64 = 60_000;
/// How long a failed fire waits before it is tried again.
const RETRY_MS: i64 = 60_000;

/// One timer as stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Timer {
    name: String,
    text: String,
    /// The owner's message it answers, as `<relay>:<room>/<message>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message: Option<String>,
    /// Five-field cron expression of a repeating timer, with its zone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cron: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    zone: Option<String>,
    /// When it fires next, epoch milliseconds.
    due_ms: i64,
    set_ms: i64,
    /// Confirmed relay posts through this point predate the timer. Older records have no mark.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    post_mark: Option<i64>,
    /// Times it fired.
    #[serde(default)]
    fired: u32,
}

/// A kept timer with its parsed schedule and the stored version it was read or written at.
struct Entry {
    timer: Timer,
    schedule: Option<(Cron, TimeZone)>,
    version: i64,
    /// A fire, or the removal of a fired one-shot timer, that failed is not tried again before
    /// this.
    retry_ms: i64,
    /// A one-shot timer that fired but whose record could not be removed yet: it fires no more,
    /// its removal is tried again, and it stays listed and cancellable meanwhile.
    spent: bool,
}

#[derive(Default)]
struct State {
    loaded: bool,
    timers: BTreeMap<String, Entry>,
}

/// The kept timers and the task that fires them.
pub(crate) struct Timers {
    jobs: Jobs,
    store: Store,
    /// Every operation and every fire holds it, so a cancel never races a fire.
    state: Mutex<State>,
    wake: Notify,
}

fn schedule_of(expr: &str, zone: &str) -> Result<(Cron, TimeZone), String> {
    let cron = cron::parse(expr).map_err(|e| format!("cron: {e}"))?;
    let tz = TimeZone::get(zone).map_err(|_| format!("zone: unknown IANA time zone '{zone}'"))?;
    Ok((cron, tz))
}

fn next_of(schedule: &(Cron, TimeZone), after_ms: i64) -> Option<i64> {
    let after = Timestamp::from_millisecond(after_ms).ok()?;
    schedule
        .0
        .next_after(&schedule.1, after)
        .map(Timestamp::as_millisecond)
}

/// A span such as `2d3h`, `1h30m` or `45s`, the config's duration format.
fn span(ms: i64) -> String {
    let mut secs = ms.max(0) / 1000;
    let mut out = String::new();
    for (unit, size) in [('d', 86_400), ('h', 3600), ('m', 60)] {
        if secs >= size {
            let _ = write!(out, "{}{unit}", secs / size);
            secs %= size;
        }
    }
    if secs > 0 || out.is_empty() {
        let _ = write!(out, "{secs}s");
    }
    out
}

/// Sleeps `wait`, or forever without one.
async fn sleep_for(wait: Option<Duration>) {
    match wait {
        Some(wait) => tokio::time::sleep(wait).await,
        None => std::future::pending().await,
    }
}

/// An instant in this machine's zone, to the second.
fn when(ms: i64) -> String {
    Timestamp::from_millisecond(ms).map_or_else(
        |_| ms.to_string(),
        |t| {
            t.to_zoned(TimeZone::system())
                .strftime("%Y-%m-%dT%H:%M:%S%:z")
                .to_string()
        },
    )
}

/// Checks the `id` of Cataly's `answer` on the owner message `reference`
/// (`<relay>:<room>/<message>`): taken only as an occurrence a due event named for that
/// message, so no answer can post repeated follow-ups by varying it. Returns the room a
/// `promise.due` event recorded: that follow-up goes only there.
pub(crate) async fn answer_id(
    store: &Store,
    id: &str,
    reference: &str,
) -> Result<Option<String>, String> {
    let refused = || {
        format!(
            "id: only the id a timer.fired event names for {reference}, or a promise.due event names for it; nothing posted"
        )
    };
    let (kind, since_ms, subject) = if let Some(promise) = id.strip_prefix("promise:") {
        let since_ms = promise
            .split_once(':')
            .and_then(|(at, _)| at.parse::<i64>().ok())
            .ok_or_else(refused)?;
        (EventKind::PromiseDue, since_ms, None)
    } else {
        let (name, set_ms) = id
            .rsplit_once('#')
            .filter(|(_, n)| n.parse::<u32>().is_ok_and(|n| n > 0))
            .and_then(|(head, _)| head.rsplit_once('-'))
            .and_then(|(name, set)| Some((name, set.parse::<i64>().ok()?)))
            .ok_or_else(refused)?;
        (EventKind::TimerFired, set_ms, Some(name.to_string()))
    };
    let (id, reference) = (id.to_string(), reference.to_string());
    let named = store
        .read(move |r| r.answer_occurrence(kind, since_ms, subject.as_deref(), &id, &reference))
        .await
        .map_err(|e| format!("id: the due events could not be read now ({e}); nothing posted"))?;
    let room = named.ok_or_else(refused)?;
    Ok((!room.is_empty()).then_some(room))
}

/// The timer `timer.set` asks for, checked against `now`.
fn timer_of(input: &Value, now: i64) -> Result<(Timer, Option<(Cron, TimeZone)>), String> {
    let name = p::NAME.text(input).unwrap_or_default();
    let valid = !name.is_empty()
        && name.len() <= 64
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c));
    if !valid {
        return Err("name: 1 to 64 letters, digits, '-', '_' or '.'".into());
    }
    let text = p::TEXT.need(input, TEXT_MAX, false)?;
    let (due_ms, schedule, cron, zone) = match (p::AT.text(input), p::CRON.text(input)) {
        (Some(_), Some(_)) => return Err("give at or cron, not both".into()),
        (None, None) => {
            return Err(
                "give at (an instant with its offset, or a delay such as 20m) or cron with zone"
                    .into(),
            );
        }
        (Some(at), None) => {
            if p::ZONE.text(input).is_some() {
                return Err("zone goes with cron; at carries its own offset".into());
            }
            let due = match crate::config::parse_duration(at) {
                Some(delay) if !delay.is_zero() => {
                    now.saturating_add(crate::jobs::duration_ms(delay))
                }
                Some(_) => return Err("at: a delay of at least 1s".into()),
                None => at
                    .parse::<Timestamp>()
                    .map_err(|_| {
                        "at: an instant with its offset, such as 2026-12-06T09:00:00+09:00, or a \
                         delay such as 20m or 1h30m"
                            .to_string()
                    })?
                    .as_millisecond(),
            };
            if due < now.saturating_add(AHEAD_MIN_MS) {
                return Err(format!("at: {} is not at least 1s from now", when(due)));
            }
            if due - now > AHEAD_MAX_MS {
                return Err("at: at most 366 days ahead".into());
            }
            (due, None, None, None)
        }
        (None, Some(expr)) => {
            if expr.chars().count() > CRON_MAX {
                return Err(format!("cron: at most {CRON_MAX} characters"));
            }
            let zone = p::ZONE.need(input, 64, true)?;
            let schedule = schedule_of(expr, zone)?;
            let due = next_of(&schedule, now).ok_or("cron: never fires")?;
            (
                due,
                Some(schedule),
                Some(expr.to_string()),
                Some(zone.to_string()),
            )
        }
    };
    Ok((
        Timer {
            name: name.to_string(),
            text: text.to_string(),
            message: None,
            cron,
            zone,
            due_ms,
            set_ms: now,
            post_mark: None,
            fired: 0,
        },
        schedule,
    ))
}

impl Timers {
    pub(crate) fn new(jobs: Jobs, store: Store) -> Arc<Self> {
        Arc::new(Self {
            jobs,
            store,
            state: Mutex::new(State::default()),
            wake: Notify::new(),
        })
    }

    /// Reads the kept timers once. A document that no longer parses stays in the store, unused.
    async fn loaded(&self) -> Result<tokio::sync::MutexGuard<'_, State>, String> {
        let mut state = self.state.lock().await;
        if state.loaded {
            return Ok(state);
        }
        let docs = self
            .store
            .read(|r| r.coord_all(TIMER))
            .await
            .map_err(|e| format!("timers not read: {e}"))?;
        for doc in docs {
            let parsed = serde_json::from_str::<Timer>(&doc.body)
                .map_err(|e| e.to_string())
                .and_then(|timer| {
                    let schedule = match (&timer.cron, &timer.zone) {
                        (Some(expr), Some(zone)) => Some(schedule_of(expr, zone)?),
                        _ => None,
                    };
                    Ok((timer, schedule))
                });
            match parsed {
                Ok((timer, schedule)) => {
                    state.timers.insert(
                        timer.name.clone(),
                        Entry {
                            timer,
                            schedule,
                            version: doc.version,
                            retry_ms: 0,
                            spent: false,
                        },
                    );
                }
                Err(e) => log::warn("timer not restored", &[("timer", &doc.id), ("error", &e)]),
            }
        }
        state.loaded = true;
        Ok(state)
    }

    /// `timer.set`.
    pub(crate) async fn set(&self, input: &Value) -> Result<String, String> {
        let now = now_ms();
        let (mut timer, schedule) = timer_of(input, now)?;
        if let Some(cited) = p::MESSAGE.text(input) {
            let (relay, room, message) = super::owner::cited(cited)
                .ok_or("message: the owner's message as <relay>:<room>/<message>")?;
            let (r, m, msg) = (relay.to_string(), room.to_string(), message.to_string());
            // The hand-offs Cataly's `answer` takes: one it may still answer.
            let handed = self
                .store
                .read(move |q| q.handoff(&r, &m, &msg))
                .await
                .map_err(|e| e.to_string())?
                .is_some_and(|h| {
                    h.target == inbox::LEAD
                        && matches!(h.state.as_str(), "handed" | "delivered" | "in_doubt")
                        && h.answer != "dropped"
                });
            if !handed {
                return Err(format!(
                    "message: {relay}:{room}/{message} is not an owner message handed to Cataly"
                ));
            }
            timer.message = Some(format!("{relay}:{room}/{message}"));
        }
        let mut state = self.loaded().await?;
        if state.timers.contains_key(&timer.name) {
            return Err(format!(
                "a timer named {} exists; cancel it first",
                timer.name
            ));
        }
        if state.timers.len() >= TIMERS_MAX {
            return Err(format!(
                "at most {TIMERS_MAX} timers; cancel one with timer.cancel"
            ));
        }
        if timer.message.is_some() {
            timer.post_mark = Some(
                self.store
                    .read(crate::store::Reads::last_post_id)
                    .await
                    .map_err(|e| format!("timer not set: {e}"))?,
            );
        }
        let doc = serde_json::to_string(&timer).map_err(|e| e.to_string())?;
        let saved = self
            .store
            .coord(CoordWrite::Put {
                kind: TIMER.into(),
                id: timer.name.clone(),
                doc,
                expect: Some(0),
            })
            .await
            .map_err(|e| format!("timer not set: {e}"))?;
        let CoordDone::Saved(version) = saved else {
            return Err(format!(
                "a timer named {} exists; cancel it first",
                timer.name
            ));
        };
        let mut reply = format!(
            "timer {} set: it fires {}{} as [event timer.fired]",
            timer.name,
            when(timer.due_ms),
            match &timer.cron {
                Some(expr) => format!(
                    ", then on \"{expr}\" ({})",
                    timer.zone.as_deref().unwrap_or("")
                ),
                None => String::new(),
            },
        );
        if let Some(message) = &timer.message {
            let _ = write!(reply, "; answer the owner then with op answer on {message}");
        }
        state.timers.insert(
            timer.name.clone(),
            Entry {
                timer,
                schedule,
                version,
                retry_ms: 0,
                spent: false,
            },
        );
        drop(state);
        self.wake.notify_one();
        Ok(reply)
    }

    /// `timer.cancel`. A timer that answers an owner message goes only once something was posted
    /// where the owner reads that message after the timer was set (and after the answer to it that
    /// promised a follow-up, if one is watched), or with a `reason`: cancelling a promised check
    /// with nothing said leaves the owner waiting.
    pub(crate) async fn cancel(&self, name: &str, reason: Option<&str>) -> Result<String, String> {
        let mut state = self.loaded().await?;
        if let Some(entry) = state.timers.get(name)
            && !entry.spent
            && let Some(reference) = entry.timer.message.clone()
            && let Some((relay, room, message)) = super::owner::cited(&reference)
        {
            let posted = if let (None, Some(mark)) = (reason, entry.timer.post_mark) {
                crate::relay::promise::timer_followed(
                    &self.store,
                    relay.into(),
                    room.into(),
                    message.into(),
                    mark,
                )
                .await
                .map_err(|e| format!("timer {name} not cancelled: {e}"))?
            } else {
                false
            };
            match (posted, reason) {
                (true, _) => {}
                (false, Some(reason)) => log::info(
                    "timer cancelled with a reason",
                    &[
                        ("timer", &name),
                        ("message", &reference),
                        ("reason", &crate::sys::secrets::mask_all(reason)),
                    ],
                ),
                (false, None) => {
                    return Err(format!(
                        "timer {name} not cancelled: it answers {reference}, but no verified \
                         follow-up was found since it was set ({}). If you just posted there, \
                         let Cataly check the reply before retrying. Otherwise post what you found \
                         with op answer on {reference}, or give reason to cancel it anyway \
                         (a follow-up the answer promised is still watched)",
                        when(entry.timer.set_ms)
                    ));
                }
            }
        }
        if !state.timers.contains_key(name) {
            // A damaged timer is not restored into memory, but may still be cancelled by name.
            let id = name.to_string();
            let doc = self
                .store
                .read(move |r| r.coord(TIMER, &id))
                .await
                .map_err(|e| format!("timer {name} not cancelled: {e}"))?;
            if doc.is_none() {
                return Err(format!("no timer named {name}"));
            }
        }
        self.store
            .coord(CoordWrite::Delete {
                kind: TIMER.into(),
                id: name.into(),
            })
            .await
            .map_err(|e| format!("timer {name} not cancelled: {e}"))?;
        state.timers.remove(name);
        Ok(format!("timer {name} cancelled"))
    }

    /// `timers`: one line per timer, the next due first.
    pub(crate) async fn list(&self) -> Result<String, String> {
        let state = self.loaded().await?;
        if state.timers.is_empty() {
            return Ok("no timers".into());
        }
        let now = now_ms();
        let mut entries: Vec<&Entry> = state.timers.values().collect();
        entries.sort_by_key(|e| (e.timer.due_ms, e.timer.name.as_str()));
        let mut out = String::new();
        for e in entries {
            let t = &e.timer;
            let _ = write!(out, "- {}: ", t.name);
            match (&t.cron, &t.zone) {
                (Some(expr), Some(zone)) => {
                    let _ = write!(out, "cron \"{expr}\" ({zone})");
                }
                _ => out.push_str("once"),
            }
            if e.spent {
                out.push_str(", fired; its record is being removed");
            } else {
                let _ = write!(out, ", next {}", when(t.due_ms));
                if t.due_ms > now {
                    let _ = write!(out, " (in {})", span(t.due_ms - now));
                }
            }
            let _ = write!(out, ", fired {} time(s)", t.fired);
            if let Some(message) = &t.message {
                let _ = write!(out, ", answers {message}");
            }
            // Up to a few hundred characters, so the whole list stays small; the timer.fired event
            // carries the whole note.
            let _ = write!(out, ": {}", one_line(&t.text, NOTE_SHOWN));
            let chars = t.text.chars().count();
            if chars > NOTE_SHOWN {
                let _ = write!(out, " ({chars} characters in all)");
            }
            out.push('\n');
        }
        Ok(out.trim_end().to_string())
    }

    /// Fires every timer due at `now` and retries the removal of spent ones; returns how long to
    /// sleep until the next is due, at most [`SLEEP_MAX`], or `None` when no timer is kept.
    async fn fire_due(&self, now: i64) -> Option<Duration> {
        let started = now_ms();
        let mut state = match self.loaded().await {
            Ok(state) => state,
            Err(e) => {
                log::warn("timers not fired", &[("error", &e)]);
                return Some(SLEEP_MAX);
            }
        };
        let due: Vec<String> = state
            .timers
            .iter()
            .filter(|(_, e)| e.timer.due_ms <= now && e.retry_ms <= now)
            .map(|(name, _)| name.clone())
            .collect();
        for name in due {
            if let Some(entry) = state.timers.get_mut(&name)
                && !self.fire(entry, now).await
            {
                state.timers.remove(&name);
            }
        }
        // The fires above took time: the next wait counts from their end.
        let now = now.saturating_add(now_ms() - started);
        state
            .timers
            .values()
            .map(|e| e.timer.due_ms.max(e.retry_ms))
            .min()
            .map(|next| {
                Duration::from_millis(u64::try_from(next - now).unwrap_or(0)).min(SLEEP_MAX)
            })
    }

    /// Removes a fired one-shot timer's record: `false` once it is gone, `true` (kept, spent, tried
    /// again a minute later) when the removal failed.
    async fn remove_spent(&self, entry: &mut Entry, now: i64) -> bool {
        let removed = self
            .store
            .coord(CoordWrite::Delete {
                kind: TIMER.into(),
                id: entry.timer.name.clone(),
            })
            .await;
        match removed {
            Ok(_) => false,
            Err(e) => {
                log::warn(
                    "fired timer not removed; tried again in a minute",
                    &[("timer", &entry.timer.name), ("error", &e)],
                );
                entry.spent = true;
                entry.retry_ms = now + RETRY_MS;
                true
            }
        }
    }

    /// Restarts the retention of the message `timer` answers: `true` while that message can still
    /// be answered, `false` when it names none or the message is gone, `Err` when the store failed.
    async fn keep_message(&self, timer: &Timer) -> Result<bool, String> {
        let Some((relay, room, message)) = timer.message.as_deref().and_then(super::owner::cited)
        else {
            return Ok(false);
        };
        let keep = RelayWrite::Keep {
            relay: relay.into(),
            room: room.into(),
            message: message.into(),
        };
        match self.store.relay(keep).await {
            Ok(RelayDone::Kept(kept)) => Ok(kept),
            Ok(_) => Ok(true),
            Err(e) => Err(e.to_string()),
        }
    }

    /// Fires one due timer: the event first, then the timer moves on to its next occurrence (kept,
    /// `true`) or is removed (`false`). A failed event is tried again a minute later; a spent timer
    /// only has its removal tried again.
    async fn fire(&self, entry: &mut Entry, now: i64) -> bool {
        if entry.spent {
            return self.remove_spent(entry, now).await;
        }
        let timer = &entry.timer;
        // The message it answers is kept answerable from now, as it was while the timer waited:
        // before the event, so a timer whose message could not be kept fires a minute later
        // instead of firing with a message that may go before Cataly answers it. A message gone
        // meanwhile (the relay's state was reset) is told, not offered.
        let answerable = match self.keep_message(timer).await {
            Ok(true) => timer.message.as_deref(),
            Ok(false) => None,
            Err(e) => {
                log::warn(
                    "timer not fired: its message was not kept; tried again in a minute",
                    &[("timer", &timer.name), ("error", &e)],
                );
                entry.retry_ms = now + RETRY_MS;
                return true;
            }
        };
        let late = now - timer.due_ms;
        let next = entry.schedule.as_ref().and_then(|s| next_of(s, now));
        // Each occurrence has its own ID, so the same answer text posts again for the next one; the
        // time the timer was set tells apart a timer set again under the same name.
        let occurrence = format!(
            "{}-{}#{}",
            timer.name,
            timer.set_ms,
            timer.fired.saturating_add(1)
        );
        let mut emit = Emit::new(EventKind::TimerFired, Severity::Info, true, &timer.name)
            .with("name", &timer.name)
            .with("due", when(timer.due_ms))
            .with("set", when(timer.set_ms))
            // The message this occurrence may answer and the ID it names, read back by
            // `answer_id`: an answer's ID is taken only when such an event named it.
            .with("answers", answerable.unwrap_or_default())
            .with("id", answerable.map_or("", |_| occurrence.as_str()))
            .with(
                "late",
                if late >= LATE_MS {
                    format!(", {} late", span(late))
                } else {
                    String::new()
                },
            )
            .with(
                "next",
                next.map_or_else(String::new, |n| format!("; next {}", when(n))),
            )
            .with(
                "message",
                match (timer.message.as_deref(), answerable) {
                    // How to answer it reaches Cataly on a line of its own (`to_lead`).
                    (_, Some(m)) => format!("; it answers {m}"),
                    (Some(m), None) => format!("; the owner message it answers, {m}, is gone"),
                    (None, None) => String::new(),
                },
            );
        emit.body = Some(timer.text.clone());
        if let Err(e) = self.jobs.hub_event(emit).await {
            log::warn(
                "timer not fired; tried again in a minute",
                &[("timer", &timer.name), ("error", &e)],
            );
            entry.retry_ms = now + RETRY_MS;
            return true;
        }
        let name = timer.name.clone();
        entry.timer.fired = entry.timer.fired.saturating_add(1);
        entry.retry_ms = 0;
        let Some(next) = next else {
            return self.remove_spent(entry, now).await;
        };
        entry.timer.due_ms = next;
        let doc = match serde_json::to_string(&entry.timer) {
            Ok(doc) => doc,
            Err(e) => {
                log::warn("timer not kept", &[("timer", &name), ("error", &e)]);
                return true;
            }
        };
        match self
            .store
            .coord(CoordWrite::Put {
                kind: TIMER.into(),
                id: name.clone(),
                doc,
                expect: Some(entry.version),
            })
            .await
        {
            Ok(CoordDone::Saved(version)) => entry.version = version,
            Ok(_) => log::warn(
                "timer changed in the store meanwhile; this run keeps its own",
                &[("timer", &name)],
            ),
            Err(e) => log::warn(
                "timer's next time not kept; it fires again after a restart",
                &[("timer", &name), ("error", &e)],
            ),
        }
        true
    }

    /// Fires timers as they come due until the hub stops.
    pub(crate) async fn run(
        self: Arc<Self>,
        mut stop: watch::Receiver<bool>,
    ) -> Result<(), String> {
        loop {
            if *stop.borrow() {
                return Ok(());
            }
            // With no timer kept, nothing wakes the task but a new timer or the stop.
            let wait = self.fire_due(now_ms()).await;
            tokio::select! {
                () = sleep_for(wait) => {}
                () = self.wake.notified() => {}
                _ = stop.changed() => return Ok(()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::relay::RelayWrite;
    use serde_json::json;

    const NOW: i64 = 1_800_000_000_000;

    type Kept = (watch::Sender<bool>, crate::sys::fs::tests::Scratch);

    fn timers(tag: &str) -> (Arc<Timers>, Store, Kept) {
        let (ctx, stop, dir) = crate::jobs::tests::ctx_with("", tag);
        let store = ctx.store.clone();
        (
            Timers::new(crate::jobs::tests::jobs_of(&ctx), store.clone()),
            store,
            (stop, dir),
        )
    }

    async fn fired(store: &Store) -> Vec<crate::store::EventRecord> {
        store
            .read(|r| r.events_after(0, 100))
            .await
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == EventKind::TimerFired.name())
            .collect()
    }

    async fn kept(store: &Store) -> Vec<Timer> {
        store
            .read(|r| r.coord_all(TIMER))
            .await
            .unwrap()
            .iter()
            .map(|d| serde_json::from_str(&d.body).unwrap())
            .collect()
    }

    #[test]
    fn requests_are_checked() {
        let ok = |v: Value| timer_of(&v, NOW).map(|(t, _)| t);
        let t = ok(json!({"name": "a", "text": "check CI", "at": "20m"})).unwrap();
        assert_eq!(t.due_ms, NOW + 20 * 60_000);
        assert!(t.cron.is_none());
        let at = Timestamp::from_millisecond(NOW + 3_600_000).unwrap();
        let t = ok(json!({"name": "a", "text": "x", "at": at.to_string()})).unwrap();
        assert_eq!(t.due_ms, NOW + 3_600_000);
        let t = ok(json!({"name": "d", "text": "x", "cron": "0 9 * * 1-5", "zone": "Asia/Seoul"}))
            .unwrap();
        assert!(t.due_ms > NOW);
        assert_eq!(t.zone.as_deref(), Some("Asia/Seoul"));
        for bad in [
            json!({"name": "bad name", "text": "x", "at": "1m"}),
            json!({"name": "a", "at": "1m"}),
            json!({"name": "a", "text": "x"}),
            json!({"name": "a", "text": "x", "at": "1m", "cron": "* * * * *", "zone": "UTC"}),
            json!({"name": "a", "text": "x", "at": "0s"}),
            json!({"name": "a", "text": "x", "at": "2000-01-01T00:00:00Z"}),
            json!({"name": "a", "text": "x", "at": "400d"}),
            json!({"name": "a", "text": "x", "at": "tomorrow"}),
            json!({"name": "a", "text": "x", "at": "1m", "zone": "UTC"}),
            json!({"name": "a", "text": "x", "cron": "0 9 * * *"}),
            json!({"name": "a", "text": "x", "cron": "0 9 * * *", "zone": "Mars/Base"}),
            json!({"name": "a", "text": "x", "cron": "0 9 31 2 *", "zone": "UTC"}),
            json!({"name": "a", "text": "x".repeat(TEXT_MAX + 1), "at": "1m"}),
            // Under a second ahead, however it is written.
            json!({"name": "a", "text": "x",
                "at": Timestamp::from_millisecond(NOW + 500).unwrap().to_string()}),
            json!({"name": "a", "text": "x", "cron": format!("0 9 * * {}", "1,".repeat(50)),
                "zone": "UTC"}),
        ] {
            assert!(ok(bad.clone()).is_err(), "{bad}");
        }
    }

    #[test]
    fn spans_read_like_config_durations() {
        assert_eq!(span(0), "0s");
        assert_eq!(span(45_000), "45s");
        assert_eq!(span(5_400_000), "1h30m");
        assert_eq!(span(2 * 86_400_000 + 3_600_000 + 5_000), "2d1h5s");
    }

    #[tokio::test]
    async fn a_one_shot_timer_fires_once_and_is_gone() {
        let (timers, store, _dir) = timers("timers-once");
        let set = timers
            .set(&json!({"name": "ci", "text": "check the CI of #12", "at": "1m"}))
            .await
            .unwrap();
        assert!(set.contains("timer ci set"), "{set}");
        let err = timers
            .set(&json!({"name": "ci", "text": "again", "at": "1m"}))
            .await
            .unwrap_err();
        assert!(err.contains("exists"), "{err}");
        assert_eq!(kept(&store).await.len(), 1);
        let (due, set_ms) = (kept(&store).await[0].due_ms, kept(&store).await[0].set_ms);
        // Not yet due: nothing fires, and the sleep ends by the due time.
        let wait = timers.fire_due(due - 5_000).await.unwrap();
        assert!(wait <= Duration::from_secs(5), "{wait:?}");
        assert_eq!(fired(&store).await.len(), 0);
        timers.fire_due(due).await;
        let events = fired(&store).await;
        assert_eq!(events.len(), 1);
        assert!(events[0].urgent);
        assert_eq!(events[0].body.as_deref(), Some("check the CI of #12"));
        assert!(
            events[0].text.starts_with("timer ci is due"),
            "{}",
            events[0].text
        );
        assert!(!events[0].text.contains("late"), "{}", events[0].text);
        // The note is told apart from the owner's word, with when it was set.
        assert!(
            events[0].text.contains("not the owner's word")
                && events[0].text.contains(&format!("({})", when(set_ms))),
            "{}",
            events[0].text
        );
        assert_eq!(kept(&store).await.len(), 0);
        // With no timer left the task waits for a new one, not for a clock.
        assert_eq!(timers.fire_due(due + 120_000).await, None);
        assert_eq!(fired(&store).await.len(), 1, "fires only once");
        assert_eq!(timers.list().await.unwrap(), "no timers");
    }

    #[tokio::test]
    async fn a_cron_timer_moves_on_and_a_late_one_says_so() {
        let (timers, store, _dir) = timers("timers-cron");
        timers
            .set(&json!({"name": "daily", "text": "status", "cron": "0 9 * * *", "zone": "UTC"}))
            .await
            .unwrap();
        let first = kept(&store).await[0].due_ms;
        // Two hours late, as after a hub that was down: it fires once and continues after now.
        let now = first + 2 * 3_600_000;
        timers.fire_due(now).await;
        let events = fired(&store).await;
        assert_eq!(events.len(), 1);
        assert!(events[0].text.contains("2h late"), "{}", events[0].text);
        assert!(events[0].text.contains("; next "), "{}", events[0].text);
        let kept = kept(&store).await;
        assert_eq!(kept[0].fired, 1);
        assert_eq!(kept[0].due_ms, first + 86_400_000);
        let list = timers.list().await.unwrap();
        assert!(list.contains("cron \"0 9 * * *\" (UTC)"), "{list}");
        assert!(list.contains("fired 1 time(s)"), "{list}");
    }

    #[tokio::test]
    async fn timers_outlive_the_hub_and_cancel_removes_them() {
        let (timers, store, _dir) = timers("timers-restore");
        timers
            .set(&json!({"name": "a", "text": "one", "at": "1h"}))
            .await
            .unwrap();
        timers
            .set(&json!({"name": "b", "text": "two", "at": "2h"}))
            .await
            .unwrap();
        let again = Timers::new(timers.jobs.clone(), store.clone());
        let list = again.list().await.unwrap();
        assert!(list.starts_with("- a: once"), "{list}");
        assert!(list.contains("- b: once"), "{list}");
        assert_eq!(again.cancel("a", None).await.unwrap(), "timer a cancelled");
        assert!(
            again
                .cancel("a", None)
                .await
                .unwrap_err()
                .contains("no timer")
        );
        assert_eq!(kept(&store).await.len(), 1);
        // A restored timer due while the hub was down fires on the first pass.
        let due = kept(&store).await[0].due_ms;
        let third = Timers::new(timers.jobs.clone(), store.clone());
        third.fire_due(due + 600_000).await;
        let events = fired(&store).await;
        assert_eq!(events.len(), 1);
        assert!(events[0].text.contains("10m late"), "{}", events[0].text);
    }

    #[tokio::test]
    async fn a_damaged_timer_can_be_cancelled_after_restart() {
        use crate::lanes::docs::BOARD;

        let (timers, store, _dir) = timers("timers-damaged");
        let input = json!({"name": "a", "text": "one", "at": "1h"});
        timers.set(&input).await.unwrap();
        // The saved timer no longer parses, but a document of another kind shares its name.
        for (kind, expect) in [(TIMER, Some(1)), (BOARD, Some(0))] {
            store
                .coord(CoordWrite::Put {
                    kind: kind.into(),
                    id: "a".into(),
                    doc: "{}".into(),
                    expect,
                })
                .await
                .unwrap();
        }
        let again = Timers::new(timers.jobs.clone(), store.clone());
        assert_eq!(again.list().await.unwrap(), "no timers");
        assert_eq!(
            again.set(&input).await.unwrap_err(),
            "a timer named a exists; cancel it first"
        );
        let damaged = store.read(|r| r.coord(TIMER, "a")).await.unwrap().unwrap();
        assert_eq!(damaged.body, "{}");
        let board = store.read(|r| r.coord(BOARD, "a")).await.unwrap().unwrap();

        assert_eq!(again.cancel("a", None).await.unwrap(), "timer a cancelled");
        assert!(store.read(|r| r.coord(TIMER, "a")).await.unwrap().is_none());
        assert_eq!(
            again.cancel("a", None).await.unwrap_err(),
            "no timer named a"
        );
        again.set(&input).await.unwrap();
        assert_eq!(kept(&store).await[0].text, "one");
        assert_eq!(
            store.read(|r| r.coord(BOARD, "a")).await.unwrap(),
            Some(board)
        );
    }

    #[tokio::test]
    async fn a_timer_names_only_a_message_handed_to_cataly() {
        let (timers, store, dir) = timers("timers-message");
        let err = timers
            .set(&json!({"name": "a", "text": "x", "at": "1m", "message": "discord:c/13"}))
            .await
            .unwrap_err();
        assert!(
            err.contains("not an owner message handed to Cataly"),
            "{err}"
        );
        store
            .relay(RelayWrite::Handed {
                relay: "discord".into(),
                room: "c".into(),
                message: "13".into(),
                seq: 13,
                target: inbox::LEAD.into(),
                request_id: "discord:c:13".into(),
                digest: "d".into(),
                owed: None,
            })
            .await
            .unwrap();
        let set = timers
            .set(&json!({"name": "a", "text": "x", "at": "1m", "message": "[discord c/13]"}))
            .await
            .unwrap();
        assert!(set.contains("op answer on discord:c/13"), "{set}");
        let kept_before = kept(&store).await;
        let due = kept_before[0].due_ms;
        assert_eq!(
            kept(&store).await[0].message.as_deref(),
            Some("discord:c/13")
        );
        // The hand-off is old by the time the timer fires: firing keeps it answerable from then.
        let db = rusqlite::Connection::open(dir.1.join("cataly.db")).unwrap();
        let updated = || -> i64 {
            db.query_row(
                "SELECT updated_ms FROM handoffs WHERE message = '13'",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };
        db.execute(
            "UPDATE handoffs SET updated_ms = 1 WHERE message = '13'",
            [],
        )
        .unwrap();
        timers.fire_due(due).await;
        let events = fired(&store).await;
        let id = format!("a-{}#1", kept_before[0].set_ms);
        assert!(
            events[0].text.contains("; it answers discord:c/13"),
            "{}",
            events[0].text
        );
        let fields = events[0].fields.as_deref();
        assert_eq!(
            crate::jobs::event::field(fields, "answers").as_deref(),
            Some("discord:c/13")
        );
        assert_eq!(crate::jobs::event::field(fields, "id"), Some(id.clone()));
        assert!(updated() > 1, "the fired timer's message is kept from now");
        // Only the ID the event named, for its message, is taken as an answer's.
        assert_eq!(answer_id(&store, &id, "discord:c/13").await, Ok(None));
        for (id, reference) in [
            (id.as_str(), "discord:c/14"),
            (&format!("a-{}#2", kept_before[0].set_ms), "discord:c/13"),
            ("a-1#1", "discord:c/13"),
            ("a#1", "discord:c/13"),
        ] {
            let err = answer_id(&store, id, reference).await.unwrap_err();
            assert!(
                err.contains("only the id a timer.fired event names"),
                "{err}"
            );
        }
        // A hand-off that failed is no message Cataly can answer.
        store
            .relay(RelayWrite::Handed {
                relay: "discord".into(),
                room: "c".into(),
                message: "14".into(),
                seq: 14,
                target: inbox::LEAD.into(),
                request_id: "discord:c:14".into(),
                digest: "d".into(),
                owed: None,
            })
            .await
            .unwrap();
        db.execute(
            "UPDATE handoffs SET state = 'failed' WHERE message = '14'",
            [],
        )
        .unwrap();
        let err = timers
            .set(&json!({"name": "b", "text": "x", "at": "1m", "message": "discord:c/14"}))
            .await
            .unwrap_err();
        assert!(err.contains("not an owner message"), "{err}");
    }

    /// A timer that answers an owner message goes once something was posted there after it was set,
    /// or with a reason; never silently with nothing said.
    #[tokio::test]
    async fn a_timer_for_a_message_goes_only_after_an_answer_or_with_a_reason() {
        let (timers, store, _dir) = timers("timers-cancel-owed");
        store
            .relay(RelayWrite::Handed {
                relay: "discord".into(),
                room: "c".into(),
                message: "13".into(),
                seq: 13,
                target: inbox::LEAD.into(),
                request_id: "discord:c:13".into(),
                digest: "d".into(),
                owed: None,
            })
            .await
            .unwrap();
        let set = json!({"name": "a", "text": "x", "at": "1h", "message": "discord:c/13"});
        timers.set(&set).await.unwrap();
        let err = timers.cancel("a", None).await.unwrap_err();
        assert!(
            err.contains("no verified follow-up") && err.contains("op answer on discord:c/13"),
            "{err}"
        );
        assert_eq!(kept(&store).await.len(), 1);
        assert_eq!(
            timers.cancel("a", Some("the owner called it off")).await,
            Ok("timer a cancelled".into())
        );

        timers.set(&set).await.unwrap();
        for (source, text) in [("13", "I'll check in an hour."), ("13~f", "Found it.")] {
            store
                .relay(RelayWrite::Outbox {
                    recall: None,
                    relay: "discord".into(),
                    room: "c".into(),
                    source: source.into(),
                    parts: vec![(source.into(), text.into(), false)],
                    to: Some("c".into()),
                    files: None,
                })
                .await
                .unwrap();
            // Storage alone is not a post. Even after posting, this result needs classification.
            assert!(timers.cancel("a", None).await.is_err());
            store
                .relay(RelayWrite::PartDone {
                    relay: "discord".into(),
                    room: "c".into(),
                    source: source.into(),
                    idx: 0,
                    remote: source.into(),
                    linked: true,
                })
                .await
                .unwrap();
            assert!(timers.cancel("a", None).await.is_err());
            let id = store.read(crate::store::Reads::last_post_id).await.unwrap();
            store.relay(RelayWrite::PostRead { id }).await.unwrap();
        }
        assert_eq!(
            timers.cancel("a", None).await,
            Ok("timer a cancelled".into())
        );
        // A timer that answers no message goes as before.
        timers
            .set(&json!({"name": "b", "text": "x", "at": "1h"}))
            .await
            .unwrap();
        assert_eq!(
            timers.cancel("b", None).await,
            Ok("timer b cancelled".into())
        );
    }

    #[tokio::test]
    async fn the_cap_holds() {
        let (timers, _store, _dir) = timers("timers-cap");
        for n in 0..TIMERS_MAX {
            timers
                .set(&json!({"name": format!("t{n}"), "text": "x", "at": "1h"}))
                .await
                .unwrap();
        }
        let err = timers
            .set(&json!({"name": "over", "text": "x", "at": "1h"}))
            .await
            .unwrap_err();
        assert!(err.contains("at most 64 timers"), "{err}");
    }
}
