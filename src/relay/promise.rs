//! Watch follow-ups from confirmed lead posts, never from pending deliveries. The durable receipt
//! identifies the room the owner actually read, and orders follow-ups even at the same timestamp.

mod judge;
mod parse;

use std::collections::HashSet;
use std::time::Duration;

use jiff::{Timestamp, tz::TimeZone};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, watch};
use tokio::task::JoinSet;

use self::judge::{Disclosed, Judge};
use self::parse::{Kind, Promise};
use crate::config::Language;
use crate::jobs::Jobs;
use crate::jobs::event::{Emit, EventKind, Severity, one_line};
use crate::log;
use crate::store::coord::{CoordDone, CoordWrite, Doc, PROMISE};
use crate::store::promise::PostedPart;
use crate::store::relay::{RelayDone, RelayWrite};
use crate::store::{Reads, Store};
use crate::sys::now_ms;

const GRACE_MS: i64 = 10 * 60_000;
const WATCH_MS: i64 = 24 * 3_600_000;
const UNKNOWN_WAIT_MS: i64 = 3_600_000;
const MISSED_MAX: u8 = 2;
const CHECK: Duration = Duration::from_secs(5);
const PAGE: u32 = 128;
const END: &str = "promise-end";

// Serialize state changes, including ending a watch while a model is still reading. Do not hold
// this across the model call or any relay post. The confirmed-post ledger has its own writer.
static WATCH: Mutex<()> = Mutex::const_new(());

#[derive(Debug, Serialize, Deserialize)]
struct Kept {
    #[serde(flatten)]
    anchor: PostedPart,
    said: String,
    watch: Schedule,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Schedule {
    By {
        at: i64,
    },
    Every {
        period: i64,
        due: i64,
        cursor: i64,
        missed: u8,
        key: Option<String>,
    },
    When {
        key: Option<String>,
        told: bool,
    },
}

impl Kept {
    fn id(&self) -> String {
        let p = &self.anchor;
        match self.watch {
            Schedule::By { at } => {
                format!(
                    "by:{}:{}/{}/{}@{at}",
                    p.relay, p.destination, p.room, p.message
                )
            }
            Schedule::Every { .. } => repeat_id(&p.relay, &p.destination),
            Schedule::When { .. } => format!(
                "when:{}:{}/{}/{}",
                p.relay, p.destination, p.room, p.message
            ),
        }
    }

    fn from(anchor: &PostedPart, promise: Promise, key: Option<String>) -> Self {
        let watch = match promise.kind {
            Kind::By(at) => Schedule::By { at },
            Kind::Every(period) => Schedule::Every {
                period,
                due: anchor.at_ms.saturating_add(period),
                cursor: anchor.id,
                missed: 0,
                key,
            },
            Kind::When => Schedule::When { key, told: false },
        };
        let mut anchor = anchor.clone();
        anchor.text = None;
        Self {
            anchor,
            said: promise.said,
            watch,
        }
    }
}

fn repeat_id(relay: &str, room: &str) -> String {
    format!("every:{relay}:{room}")
}

fn origin_id(relay: &str, room: &str, message: &str) -> String {
    format!("{relay}:{room}/{message}")
}

async fn barrier(store: &Store, id: String, mark: i64) -> Result<(), String> {
    let read_id = id.clone();
    let stored = store
        .read(move |r| r.coord(END, &read_id))
        .await
        .map_err(|e| e.to_string())?;
    if stored
        .and_then(|d| d.body.parse::<i64>().ok())
        .is_some_and(|end| end >= mark)
    {
        return Ok(());
    }
    store
        .coord(CoordWrite::Put {
            kind: END.into(),
            id,
            doc: mark.to_string(),
            expect: None,
        })
        .await
        .map(drop)
        .map_err(|e| e.to_string())
}

/// Prepares a new watch under WATCH; the writer commits it with the answer receipt and notice.
async fn put(store: &Store, kept: &Kept) -> Result<Option<(String, String)>, String> {
    let p = &kept.anchor;
    let id = kept.id();
    let read_id = id.clone();
    let end_id = origin_id(&p.relay, &p.room, &p.message);
    let repeating = matches!(kept.watch, Schedule::Every { .. });
    let mark = p.id;
    let save = store
        .read(move |r| {
            let ended = |id: &str| -> rusqlite::Result<bool> {
                Ok(r.coord(END, id)?
                    .and_then(|d| d.body.parse::<i64>().ok())
                    .is_some_and(|end| end >= mark))
            };
            if ended(&end_id)? || (repeating && ended(&read_id)?) {
                return Ok(false);
            }
            Ok(r.coord(PROMISE, &read_id)?
                .and_then(|d| serde_json::from_str::<Kept>(&d.body).ok())
                .is_none_or(|old| old.anchor.id < mark))
        })
        .await
        .map_err(|e| e.to_string())?;
    save.then(|| serde_json::to_string(kept).map(|doc| (id, doc)))
        .transpose()
        .map_err(|e| e.to_string())
}

async fn replace(store: &Store, kind: &str, doc: Doc, next: Option<&Kept>) -> Result<bool, String> {
    let body = next
        .map(serde_json::to_string)
        .transpose()
        .map_err(|e| e.to_string())?;
    let result = store
        .coord(CoordWrite::Swap {
            kind: kind.into(),
            id: doc.id,
            old: doc.body,
            doc: body,
        })
        .await
        .map_err(|e| e.to_string())?;
    Ok(result == CoordDone::Done)
}

/// Ends the watches tied to this owner request and the repeating updates in its room.
pub(crate) async fn end(store: &Store, reference: &str) -> Result<String, String> {
    let Some((relay, room, message)) = crate::hub::owner::cited(reference) else {
        return Err("message: the owner message as <relay>:<room>/<message>".into());
    };
    let _guard = WATCH.lock().await;
    let mark = store
        .read(Reads::last_post_id)
        .await
        .map_err(|e| e.to_string())?;
    barrier(store, origin_id(relay, room, message), mark).await?;
    barrier(store, repeat_id(relay, room), mark).await?;
    let docs = store
        .read(|r| r.coord_all(PROMISE))
        .await
        .map_err(|e| e.to_string())?;
    let mut count = 0;
    for doc in docs {
        let Ok(p) = serde_json::from_str::<Kept>(&doc.body) else {
            continue;
        };
        let anchor = &p.anchor;
        if anchor.relay == relay
            && anchor.id <= mark
            && ((anchor.room == room && anchor.message == message)
                || (matches!(p.watch, Schedule::Every { .. }) && anchor.destination == room))
            && replace(store, PROMISE, doc, None).await?
        {
            count += 1;
        }
    }
    Ok(format!("{count} watched follow-up(s) to {reference} ended"))
}

/// A cancellation needs a confirmed follow-up newer than the timer and the last promise on the
/// request. A latest post still being classified cannot be the proof that a promise was kept.
pub(crate) async fn timer_followed(
    store: &Store,
    relay: String,
    room: String,
    message: String,
    mark: i64,
) -> Result<bool, String> {
    let _guard = WATCH.lock().await;
    store
        .read(move |r| {
            if r.timer_latest_pending(&relay, &room, &message)? {
                return Ok(false);
            }
            r.timer_follow_up(&relay, &room, &message, mark)
        })
        .await
        .map_err(|e| e.to_string())
}

fn named(text: &str, key: &str) -> bool {
    let part = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-');
    text.match_indices(key).any(|(at, _)| {
        let before = text.get(..at).and_then(|t| t.chars().next_back());
        let after = text.get(at + key.len()..).unwrap_or_default();
        before.is_none_or(|c| !part(c))
            && (after.chars().next().is_none_or(|c| !part(c))
                || after
                    .strip_prefix('.')
                    .is_some_and(|rest| rest.chars().next().is_none_or(|c| !part(c))))
    })
}

async fn named_key(store: &Store, text: &str) -> Result<Option<String>, String> {
    let keys = store
        .read(Reads::open_lane_keys)
        .await
        .map_err(|e| e.to_string())?;
    Ok(keys
        .into_iter()
        .filter(|k| named(text, k))
        .max_by_key(String::len))
}

struct Candidates {
    post: PostedPart,
    text: String,
    sentences: Disclosed,
    zone: TimeZone,
}

fn note(mut post: PostedPart, model: bool) -> Candidates {
    let raw = post.text.take().unwrap_or_default();
    let text = crate::sys::secrets::mask_all(&raw);
    let sentences = if model {
        Disclosed::of(&raw)
    } else {
        Disclosed::none()
    };
    Candidates {
        post,
        text,
        sentences,
        zone: TimeZone::system(),
    }
}

async fn register(
    store: &Store,
    candidate: Candidates,
    promises: Vec<Promise>,
    language: Language,
) -> Result<(), String> {
    let Candidates { post, text, .. } = candidate;
    let needs_follow_up = !promises.is_empty();
    let key = if promises.iter().any(|p| !matches!(p.kind, Kind::By(_))) {
        named_key(store, &text).await?
    } else {
        None
    };
    let _guard = WATCH.lock().await;
    if parse::stops(&text) {
        let id = repeat_id(&post.relay, &post.destination);
        let read_id = id.clone();
        if let Some(doc) = store
            .read(move |r| r.coord(PROMISE, &read_id))
            .await
            .map_err(|e| e.to_string())?
            && serde_json::from_str::<Kept>(&doc.body).is_ok_and(|p| p.anchor.id <= post.id)
        {
            replace(store, PROMISE, doc, None).await?;
        }
        barrier(store, id, post.id).await?;
    }
    let mut watches = Vec::new();
    let mut labels = Vec::new();
    for promise in promises {
        let kind = promise.kind;
        let kept = Kept::from(&post, promise, key.clone());
        if let Some(watch) = put(store, &kept).await? {
            watches.push(watch);
            labels.push(notice_label(kind, language));
        }
    }
    let heading = match language {
        Language::Korean => "약속이 등록되었습니다",
        Language::English => "Follow-up registered",
    };
    let notice = (!labels.is_empty()).then(|| format!("{heading} · {}", labels.join(" / ")));
    store
        .relay(RelayWrite::PromiseRead {
            anchor: post,
            watches,
            notice,
            promised: needs_follow_up,
        })
        .await
        .map(drop)
        .map_err(|e| e.to_string())
}

fn notice_label(kind: Kind, language: Language) -> String {
    match (kind, language) {
        (Kind::By(at), _) => when(at),
        (Kind::Every(period), Language::Korean) if period % 3_600_000 == 0 => {
            format!("{}시간마다", period / 3_600_000)
        }
        (Kind::Every(period), language) => {
            let minutes = period / 60_000;
            let seconds = (period % 60_000) / 1000;
            match (language, seconds) {
                (Language::Korean, 0) => format!("{minutes}분마다"),
                (Language::Korean, _) => format!("{minutes}분 {seconds}초마다"),
                (Language::English, 0) => format!("every {minutes} min"),
                (Language::English, _) => format!("every {minutes} min {seconds} s"),
            }
        }
        (Kind::When, Language::Korean) => "작업 보고 또는 종료 시".into(),
        (Kind::When, Language::English) => "when work reports or ends".into(),
    }
}

async fn classify(
    store: &Store,
    candidate: Candidates,
    judge: Option<Judge>,
    language: Language,
) -> Result<(), String> {
    let decide = || parse::read(&candidate.text, candidate.post.at_ms, &candidate.zone);
    let promises = if let Some(judge) = judge {
        match judge
            .read(&candidate.sentences, candidate.post.at_ms, &candidate.zone)
            .await
        {
            Ok(Some(promises)) => promises,
            Ok(None) => decide(),
            Err(e) => {
                log::warn("promise judge unavailable; using rules", &[("error", &e)]);
                decide()
            }
        }
    } else {
        decide()
    };
    register(store, candidate, promises, language).await
}

/// Drain the durable confirmed-post receipts before examining deadlines. Rules run in receipt
/// order; optional model work may finish later, but cannot overwrite a newer watch or stop mark.
pub(crate) async fn run(
    store: Store,
    jobs: Jobs,
    mut stop: watch::Receiver<bool>,
) -> Result<(), String> {
    let mut tasks = JoinSet::new();
    let mut running = HashSet::new();
    loop {
        if *stop.borrow() {
            return Ok(());
        }
        let (judge, language) = {
            let config = jobs.ctx().config.borrow();
            (Judge::of(&config), config.hub.language)
        };
        let pending = store
            .read(|r| r.pending_answers(PAGE))
            .await
            .map_err(|e| e.to_string())?;
        for post in pending {
            let id = post.id;
            if running.contains(&id) {
                continue;
            }
            let candidate = note(post, judge.is_some());
            if let Some(judge) = judge
                .clone()
                .filter(|_| !candidate.sentences.sentences().is_empty())
            {
                let Ok(permit) = Judge::try_acquire() else {
                    continue;
                };
                running.insert(id);
                let store = store.clone();
                tasks.spawn(async move {
                    let _permit = permit;
                    (id, classify(&store, candidate, Some(judge), language).await)
                });
            } else {
                classify(&store, candidate, None, language).await?;
            }
        }
        check(&store, &jobs, now_ms()).await?;
        tokio::select! {
            () = tokio::time::sleep(CHECK) => {}
            result = tasks.join_next(), if !tasks.is_empty() => {
                if let Some(result) = result {
                    let (id, result) = result.map_err(|e| e.to_string())?;
                    running.remove(&id);
                    result?;
                }
            }
            _ = stop.changed() => return Ok(()),
        }
    }
}

enum Step {
    Wait,
    Done,
    Save,
    Wake {
        why: String,
        again: bool,
        slot: String,
    },
}

async fn check(store: &Store, jobs: &Jobs, now: i64) -> Result<(), String> {
    let _guard = WATCH.lock().await;
    let docs = store
        .read(|r| r.coord_all(PROMISE))
        .await
        .map_err(|e| e.to_string())?;
    for doc in docs {
        let Ok(mut kept) = serde_json::from_str::<Kept>(&doc.body) else {
            replace(store, PROMISE, doc, None).await?;
            continue;
        };
        match step(store, &mut kept, now).await? {
            Step::Wait => {}
            Step::Done => {
                replace(store, PROMISE, doc, None).await?;
            }
            Step::Save => {
                replace(store, PROMISE, doc, Some(&kept)).await?;
            }
            Step::Wake { why, again, slot } => {
                let a = &kept.anchor;
                // As with a timer, renew retention before dropping the watch's protection.
                // A receipt can outlive a request that is no longer answerable.
                let keep = RelayWrite::Keep {
                    relay: a.relay.clone(),
                    room: a.room.clone(),
                    message: a.message.clone(),
                };
                if store.relay(keep).await.map_err(|e| e.to_string())? != RelayDone::Kept(true) {
                    replace(store, PROMISE, doc, None).await?;
                    continue;
                }
                // Use the same ID if the event is stored but saving the watch's next state
                // fails. Each repeat period gets its own outbox identity.
                let id = format!("promise:{}:{}:{slot}", a.at_ms, a.id);
                let event = Emit::new(EventKind::PromiseDue, Severity::Attention, true, &doc.id)
                    .with("answers", origin_id(&a.relay, &a.room, &a.message))
                    .with("room", &a.destination)
                    .with("id", id)
                    .with("set", when(a.at_ms))
                    .with("said", one_line(&kept.said, 160))
                    .with("why", &why);
                jobs.hub_event(event).await.map_err(|e| e.to_string())?;
                replace(store, PROMISE, doc, again.then_some(&kept)).await?;
            }
        }
    }
    for doc in store
        .read(|r| r.coord_all(END))
        .await
        .map_err(|e| e.to_string())?
    {
        if now.saturating_sub(doc.at_ms) > WATCH_MS * 2 {
            replace(store, END, doc, None).await?;
        }
    }
    Ok(())
}

async fn followed(
    store: &Store,
    a: &PostedPart,
    after: i64,
    since: Option<i64>,
) -> Result<Option<(i64, i64)>, String> {
    let a = a.clone();
    store
        .read(move |r| r.followed_post(&a, after, since))
        .await
        .map_err(|e| e.to_string())
}

async fn linked(store: &Store, a: &PostedPart, key: &mut Option<String>) -> Result<bool, String> {
    if key.is_some() {
        return Ok(false);
    }
    let a = a.clone();
    *key = store
        .read(move |r| r.lane_for(&a.relay, &a.destination, &a.room, &a.message, a.at_ms))
        .await
        .map_err(|e| e.to_string())?;
    Ok(key.is_some())
}

async fn step(store: &Store, kept: &mut Kept, now: i64) -> Result<Step, String> {
    let a = &kept.anchor;
    let id = a.id;
    if !store
        .read(move |r| r.post_exists(id))
        .await
        .map_err(|e| e.to_string())?
    {
        return Ok(Step::Done);
    }
    match &mut kept.watch {
        Schedule::By { at } if now >= at.saturating_add(GRACE_MS) => {
            Ok(if followed(store, a, id, None).await?.is_some() {
                Step::Done
            } else {
                Step::Wake {
                    why: format!("no follow-up in the same room by {}", when(*at)),
                    again: false,
                    slot: format!("by:{at}"),
                }
            })
        }
        Schedule::By { .. } => Ok(Step::Wait),
        Schedule::Every {
            period,
            due,
            cursor,
            missed,
            key,
        } => {
            if !(parse::EVERY_MIN_MS..=parse::EVERY_MAX_MS).contains(period) {
                return Ok(Step::Done);
            }
            let found = linked(store, a, key).await?;
            if now.saturating_sub(a.at_ms) >= WATCH_MS || closed(store, key.clone()).await? {
                return Ok(Step::Done);
            }
            if now < due.saturating_add(GRACE_MS) {
                return Ok(if found { Step::Save } else { Step::Wait });
            }
            if let Some((row, at)) = followed(store, a, *cursor, None).await? {
                *cursor = row;
                *missed = 0;
                *due = at.saturating_add(*period);
                return Ok(Step::Save);
            }
            // Count every elapsed deadline, but emit only one wake after downtime.
            let slot = format!("every:{due}");
            let wait = due.saturating_add(GRACE_MS);
            let spans = now
                .saturating_sub(wait)
                .div_euclid(*period)
                .saturating_add(1);
            *due = due.saturating_add(period.saturating_mul(spans));
            *missed = missed.saturating_add(u8::try_from(spans).unwrap_or(MISSED_MAX));
            let again = *missed < MISSED_MAX;
            let why = if again {
                "a promised update period passed with nothing posted"
            } else {
                "a second update period passed with nothing posted; this repeat is no longer watched"
            };
            Ok(Step::Wake {
                why: why.into(),
                again,
                slot,
            })
        }
        Schedule::When { key, told } => when_step(store, a, key, told, now).await,
    }
}

async fn closed(store: &Store, key: Option<String>) -> Result<bool, String> {
    let Some(key) = key else {
        return Ok(false);
    };
    store
        .read(move |r| r.lane_closed(&key))
        .await
        .map(|v| v.is_some())
        .map_err(|e| e.to_string())
}

async fn when_step(
    store: &Store,
    a: &PostedPart,
    key: &mut Option<String>,
    told: &mut bool,
    now: i64,
) -> Result<Step, String> {
    let moved = linked(store, a, key).await?;
    let Some(k) = key.clone() else {
        if now.saturating_sub(a.at_ms) >= WATCH_MS {
            return Ok(Step::Done);
        }
        if *told || now.saturating_sub(a.at_ms) < UNKNOWN_WAIT_MS {
            return Ok(Step::Wait);
        }
        *told = true;
        return Ok(if followed(store, a, a.id, None).await?.is_some() {
            Step::Save
        } else {
            Step::Wake {
                why: "no work session linked yet and the room has had no follow-up for an hour"
                    .into(),
                again: true,
                slot: "when:check".into(),
            }
        });
    };
    let since = a.at_ms;
    let trigger = store
        .read(move |r| {
            if let Some(event) = r.work_end_after(&k, since)? {
                return Ok(Some(event));
            }
            Ok(r.lane_closed(&k)?
                .filter(|at| *at >= since)
                .map(|at| (at, "work.closed".into())))
        })
        .await
        .map_err(|e| e.to_string())?;
    if let Some((at, how)) = trigger.filter(|(at, _)| at.saturating_sub(a.at_ms) < WATCH_MS) {
        if now < at.saturating_add(GRACE_MS) {
            return Ok(if moved { Step::Save } else { Step::Wait });
        }
        return Ok(if followed(store, a, a.id, Some(at)).await?.is_some() {
            Step::Done
        } else {
            Step::Wake {
                why: format!(
                    "work session {} reported or ended ({how}) at {}, with no follow-up",
                    key.as_deref().unwrap_or_default(),
                    when(at)
                ),
                again: false,
                slot: "when:report".into(),
            }
        });
    }
    Ok(if now.saturating_sub(a.at_ms) >= WATCH_MS {
        Step::Done
    } else if moved {
        Step::Save
    } else {
        Step::Wait
    })
}

fn when(ms: i64) -> String {
    Timestamp::from_millisecond(ms).map_or_else(
        |_| ms.to_string(),
        |t| {
            t.to_zoned(TimeZone::system())
                .strftime("%Y-%m-%d %H:%M %:z")
                .to_string()
        },
    )
}

#[cfg(test)]
#[path = "promise_tests.rs"]
mod tests;
