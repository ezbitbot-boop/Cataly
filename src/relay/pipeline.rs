//! The shared relay pipeline (DESIGN 5.1): after a relay's owner gate has queued a message durably,
//! this hands it to the lead through the lead's inbox (owner messages, `owner: true`, the relay
//! message ID as request ID), adds the seen mark in parallel (DESIGN 12.2 C9), records the owed
//! reply, finishes the queue item in one transaction once the session file confirms the hand-off
//! (DISC-IN req. 49), gives up a hand-off still in doubt after the inbox's one resend while the room
//! goes on (the lead hears of it once), holds the room when the hand-off failed and tells the owner
//! (DESIGN 9.3), and posts the lead's final answer as a linked reply in parts from a durable outbox
//! (DISC-OUT req. 20-29, DESIGN 12.2 A16). Answers and later turns have credential-shaped strings
//! masked before splitting and storage, so retries use the same safe parts (OPC req. 66).

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, RwLock, watch};

use super::context::{self, Context};
use super::intake::{AnswerLatency, LeadAnswer, Shared};
use super::stop::{self, Aim, Refusal};
use super::superkit::Command;
use super::{Inbound, PartOutcome, Relay};
use crate::config::{Config, Language};
use crate::host::inbox::{self, Message, Receipt, ReceiptState};
use crate::host::lead::{Events, Lead};
use crate::host::{Runtime, Status};
use crate::jobs::event::{Emit, EventKind, Severity};
use crate::lanes::MadeThread;
use crate::log;
use crate::omp::transcript::{self, Reply};
use crate::store::Store;
use crate::store::lead::SuperkitSource;
use crate::store::relay::{
    Arrived, FINAL_SUFFIX, HandoffRow, OWED_WINDOW_MS, OwnerWords, PROGRESS_SUFFIX, PartRow,
    QueueKey, QueueRow, RESTART_RESULT_SUFFIX, Recall, RelayDone, RelayWrite, STOP_TARGET,
    SUPERKIT_TARGET, done_mark,
};
use crate::sys::latency::Latency;
use crate::sys::{now_ms, secrets};

/// Delivered text over this size goes to a private file (DISC-IN req. 45).
const SPILL_BYTES: usize = 64 * 1024;
/// The owed reply keeps this much of the request (DISC-OUT req. 32).
const OWED_UNITS: usize = 500;
/// A work session has a day to take a category message into its journal.
const DESK_WAIT_MS: i64 = 24 * 60 * 60 * 1000;
/// Lookups of an answer room that may fail per request before its answer stays in the request's
/// room (DISC-OUT req. 25).
const LOOKUP_TRIES: usize = 3;
/// Outbox suffix prefix for follow-ups pinned to their audience. The platform message ID
/// doesn't contain `~`, and `p` is outside the hex digest alphabet.
const PROMISE_OUTBOX: &str = "~p";

pub(super) fn superkit_notice(command: Command, language: Language) -> &'static str {
    let english = language == Language::English;
    match command {
        Command::Set(enabled) => crate::omp::superkit::setting_reply(language, enabled),
        Command::Help if english => "Usage: /superkit on|off",
        Command::Help => "사용법: /superkit on|off",
        Command::OwnerOnly if english => "Only the owner can change Superkit.",
        Command::OwnerOnly => "소유자만 Superkit 설정을 변경할 수 있습니다.",
        Command::OutsideWatch if english => "Use /superkit in a watched Discord room.",
        Command::OutsideWatch => "감시 중인 Discord 채널에서 /superkit을 사용하세요.",
    }
}

/// Where a hand-off stands after a step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Step {
    /// Finished: confirmed in the session file, or still in doubt after its one resend and given up.
    Done,
    /// In the lead's inbox or written; not confirmed yet.
    Waiting,
    /// Failed or conflicting: the room is held.
    Held(String),
    /// Not handed yet and to be tried again next round; later messages of its room wait behind it.
    Deferred,
}

pub(crate) enum HandoffSource<'a> {
    Room,
    /// A new message in a Discord thread verified by the intake.
    Thread,
    Retry(&'a HandoffRow),
}

enum LaneRoute {
    Lead,
    /// A new hand-off in the work session's own thread, never a category assignment or retry.
    Thread(String, String),
    Work(String),
    Hold(String),
    Deferred,
}

fn bounded_words(text: &str) -> String {
    let mut units = 0;
    text.chars()
        .take_while(|c| {
            units += c.len_utf16();
            units <= OWED_UNITS
        })
        .collect()
}

impl LaneRoute {
    fn thread_words(&self, inbound: &Inbound, source: &HandoffSource<'_>) -> Option<String> {
        (matches!(self, Self::Thread(..))
            && matches!(source, HandoffSource::Thread)
            && inbound.authenticated_owner
            && !inbound.edited)
            .then(|| bounded_words(&inbound.text))
    }
}

/// An owner message for the arrival queue, live or found by a catch-up read.
pub(crate) struct Arrival {
    pub(crate) room: String,
    pub(crate) message: String,
    pub(crate) seq: i64,
    pub(crate) parent: Option<String>,
    pub(crate) raw: String,
}

/// A message by room and message ID.
type Key = (String, String);

/// A live message not handed off yet.
enum Live {
    /// Its arrival commit runs and may not queue it: a round that finds the message queued
    /// meanwhile waits for the commit instead of handing it off as not read live.
    Committing(Instant),
    /// Its queue item, which goes to the round while its arrival commits (decision 15).
    Early(Instant, QueueRow),
    /// Queued by its arrival: its hand-off takes the read time.
    Queued(Instant),
}

/// A message whose live arrival still commits: its hand-off waits for the commit.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Committing;

/// Live messages not handed off yet, with the time each frame or poll response was read, for the
/// wake latency. No entry outlives its message: its hand-off takes it, an arrival that did not
/// queue the message or was cancelled before its commit told drops it, and a round drops a queued
/// one whose queue item left without a hand-off.
#[derive(Default)]
struct LiveMessages(HashMap<Key, Live>);

impl LiveMessages {
    /// A live read starts its arrival. `false` when the message has an entry already (an earlier
    /// read of it), which stays as it is.
    fn begin(&mut self, key: Key, at: Instant) -> bool {
        match self.0.entry(key) {
            Entry::Occupied(_) => false,
            Entry::Vacant(v) => {
                v.insert(Live::Committing(at));
                true
            }
        }
    }

    /// Decision 15: the arrival's queue item goes to the round before its commit.
    fn early(&mut self, key: &Key, row: QueueRow) {
        if let Some(live) = self.0.get_mut(key)
            && let Live::Committing(at) = *live
        {
            *live = Live::Early(at, row);
        }
    }

    /// The arrival committed: queued by it, the hand-off takes the read time; otherwise (or when
    /// the store failed) the entry goes. A round that took its early item already left none.
    fn settle(&mut self, key: &Key, queued: bool) {
        let at = match self.0.get(key) {
            Some(Live::Committing(at) | Live::Early(at, _)) if queued => *at,
            Some(Live::Committing(_) | Live::Early(..)) => {
                self.0.remove(key);
                return;
            }
            Some(Live::Queued(_)) | None => return,
        };
        self.0.insert(key.clone(), Live::Queued(at));
    }

    /// The arrival was cancelled before its commit told: its entry goes, unless the round still
    /// takes its early item.
    fn abandon(&mut self, key: &Key) {
        if matches!(self.0.get(key), Some(Live::Committing(_))) {
            self.0.remove(key);
        }
    }

    /// The hand-off takes the read time: `None` when the message was not read live in this run.
    fn take(&mut self, key: &Key) -> Result<Option<Instant>, Committing> {
        match self.0.get(key) {
            None => Ok(None),
            Some(Live::Committing(_)) => Err(Committing),
            Some(Live::Early(..) | Live::Queued(_)) => {
                Ok(self.0.remove(key).map(|live| match live {
                    Live::Committing(at) | Live::Early(at, _) | Live::Queued(at) => at,
                }))
            }
        }
    }

    /// Snapshot both sets before reading the queue. A later early arrival could otherwise
    /// overtake a message that committed just after the queue read and is no longer early.
    fn round_keys(&self) -> (Vec<Key>, Vec<Key>) {
        let mut queued = Vec::new();
        let mut early = Vec::new();
        for (key, live) in &self.0 {
            match live {
                Live::Queued(_) => queued.push(key.clone()),
                Live::Early(..) => early.push(key.clone()),
                Live::Committing(_) => {}
            }
        }
        (queued, early)
    }

    /// Drops the entries of `queued` (taken before `queue` was read) whose message is not in
    /// `queue`: it left without a hand-off (dropped out of scope, a reset).
    fn prune(&mut self, queued: &[Key], queue: &[QueueKey]) {
        for key in queued {
            if !queue.iter().any(|q| q.room == key.0 && q.message == key.1) {
                self.0.remove(key);
            }
        }
    }

    /// Only items still early and not in `queue` yet (decision 15). Each new arrival
    /// and each settlement wakes another round.
    fn early_rows(&self, early: &[Key], queue: &[QueueKey]) -> Vec<QueueRow> {
        early
            .iter()
            .filter_map(|key| match self.0.get(key) {
                Some(Live::Early(_, row)) => Some(row),
                _ => None,
            })
            .filter(|row| {
                !queue
                    .iter()
                    .any(|q| q.room == row.room && q.message == row.message)
            })
            .cloned()
            .collect()
    }
}

/// One message of a round: its place in the stored queue, or an early queue item (decision 15).
enum RoundItem {
    Stored(QueueKey),
    Early(QueueRow),
}

impl RoundItem {
    fn room(&self) -> &str {
        match self {
            Self::Stored(key) => &key.room,
            Self::Early(row) => &row.room,
        }
    }

    fn seq(&self) -> i64 {
        match self {
            Self::Stored(key) => key.seq,
            Self::Early(row) => row.seq,
        }
    }
}

/// Drops a live read's entry when its arrival is cancelled before its commit told.
struct Arriving<'a> {
    live: &'a Mutex<LiveMessages>,
    key: Option<Key>,
}

impl Drop for Arriving<'_> {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            self.live
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .abandon(&key);
        }
    }
}

/// Where one answer goes (DISC-OUT req. 25).
#[derive(Debug, Clone, Default)]
struct Target {
    /// The room bound to the request that takes the whole answer ([`Relay::answer_room`]); `None`
    /// for the linked reply in the request's room.
    room: Option<String>,
    /// The rest moved to the request's room from this room after a part was out there: the next
    /// part posted in the request's room is the reply to the request, after a note pointing back
    /// here ([`Relay::moved_note`]).
    moved_from: Option<String>,
    /// The note for `moved_from` was tried (once per delivery, whatever came of it).
    noted: bool,
}

/// Transient state of one outbox delivery. Its identity is the same (room, source) as
/// the stored parts; Telegram can issue the same message ID in unrelated chats.
#[derive(Default)]
struct Delivery {
    target: Option<Target>,
    stuck: bool,
    stored: Option<Instant>,
}

/// What changed during this posting pass. The destination pin is overwritten on the next
/// attempt, and tells us neither why it moved nor whether the new post was a linked reply.
struct RoomMove {
    reason: String,
    first: i64,
    linked: Option<bool>,
}

impl RoomMove {
    fn new(room: &str, what: &str, why: &str, first: i64) -> Self {
        // Keep Telegram's API description in diagnostics, not in the lead's tool result.
        let why = match why.split_once(": ") {
            Some((status, _)) if status.starts_with("HTTP ") => status,
            _ => why,
        };
        // Telegram accepts leading zeros. Even a very long spelling must leave room for why.
        let display = if room.len() > 64 {
            super::telegram::room_of(room).map(|(chat, topic)| match topic {
                Some(topic) => format!("{chat}:{topic}"),
                None => chat.to_string(),
            })
        } else {
            None
        };
        let room = display.as_deref().unwrap_or(room);
        let reason = format!("answer room {room} {what} ({why})");
        Self {
            reason: super::text::one_line(&secrets::mask_all(&reason), 400),
            first,
            linked: None,
        }
    }

    fn report(
        moved: Option<Self>,
        room: &str,
        mut result: Result<String, String>,
    ) -> Result<String, String> {
        let Some(change) = moved else {
            return result;
        };
        let (Ok(text) | Err(text)) = &mut result;
        let n = change.first + 1;
        let _ = write!(text, "; {} from part {n}; ", change.reason);
        if let Some(linked) = change.linked {
            let how = if linked { " as a reply" } else { "" };
            let _ = write!(text, "part {n} posted{how} in the request's room {room}");
        } else {
            let _ = write!(text, "switched to the request's room {room}");
        }
        result
    }
}

/// The answer room of one request, shared by typing and posting: a found room (or none) is kept,
/// a failed one is tried again, [`LOOKUP_TRIES`] lookups in all.
type Lookup = Arc<tokio::sync::Mutex<LookupState>>;

#[derive(Debug, Default)]
struct LookupState {
    /// A lookup answered (or the lookups ran out): `room` is kept for the request.
    settled: bool,
    /// The answer room found; `None` keeps the answer in the request's room.
    room: Option<String>,
    /// Lookups that failed so far.
    failed: usize,
    /// The last call found the work session that makes the answer's thread still being opened
    /// ([`Core::made_room`]).
    waiting: bool,
}

/// Following the later turns of the newest answered request (DISC-OUT req. 21): the transcript is
/// read again only when it or the request changed.
#[derive(Debug, Default)]
struct LaterTurns {
    /// The request ID, session file, its length and whether the session was idle at the last read.
    read: Option<(String, PathBuf, u64, bool)>,
    /// The request whose turns ended (an input followed), so it is not read for them again.
    ended: Option<String>,
    /// The later turn last refused by the outgoing checks, logged once.
    refused: Option<(String, usize)>,
}

/// Who answers handed-off requests with the final messages of its turns: Cataly, or a work session
/// a category hands its messages to (`answer_work`). Its answers are read from its session file
/// and posted as Cataly's are.
struct Answerer {
    /// Its inbox target: [`inbox::LEAD`] or the work session's key.
    target: String,
    file: Option<PathBuf>,
    /// Idle: a final message at the end of its file ended its turn.
    settled: bool,
    /// A turn runs or waits on a dialog.
    in_turn: bool,
    /// This runtime's end events identify the assistant message in the journal.
    tracked_ends: bool,
}

/// One relay's concrete intake and shared processing and answer pipeline.
pub(crate) struct Pipeline<R: Relay, T: Runtime> {
    pub(crate) relay: Arc<R>,
    pub(crate) core: Arc<Core<T>>,
}

/// What the relay permits after an uncertain or refused answer post.
struct PostPolicy {
    repeatable: bool,
    refused_fallback: bool,
}

/// The part of a relay's pipeline that does not depend on the relay's type: the relay's facts are
/// values here and its calls go through [`super::AnyRelay`], so this is built once for every relay.
pub(crate) struct Core<T: Runtime> {
    relay: Arc<dyn super::AnyRelay>,
    /// [`Relay::NAME`].
    name: &'static str,
    post: PostPolicy,
    /// [`Relay::LIVE_ONCE`].
    live_once: bool,
    /// [`Relay::POSITION_DEDUPE`].
    position_dedupe: bool,
    store: Store,
    lead: Arc<Lead<T>>,
    /// The owning lane of a thread takes its owner messages (DISC-IN-14).
    lanes: Arc<crate::lanes::Lanes<T>>,
    spill_dir: PathBuf,
    events: Events,
    /// `[context]` is read from here at each hand-off.
    config: watch::Receiver<Arc<Config>>,
    context: Context,
    /// Transient state of the deliveries still being posted, by request room and source.
    deliveries: Mutex<HashMap<Key, Delivery>>,
    /// The answer room looked up per open request, shared by typing and posting.
    lookups: Mutex<HashMap<Key, Lookup>>,
    /// Only the lead's later turns post as continuations of a relay answer.
    later: Mutex<LaterTurns>,
    /// Request positions retained only while their answer or later turns are being read, by
    /// answerer.
    reply_offsets: Mutex<HashMap<String, Arc<Mutex<transcript::ReplyOffsets>>>>,
    /// A failed seen mark is logged once per run (MSG-04).
    seen_failed: AtomicBool,
    /// A failed done mark is logged once per run (MSG-04).
    done_failed: AtomicBool,
    /// Requests whose done mark is being added, so it is added once.
    marking: Mutex<HashSet<Key>>,
    /// The done marks owed from before this run were looked for.
    swept: AtomicBool,
    /// Live messages not handed off yet.
    live: Mutex<LiveMessages>,
    /// The hub's stop: once raised, no new try of a part starts.
    stop: watch::Receiver<bool>,
    /// Held by a part's try until its outcome is stored; the stop waits for it ([`Shared::tries`]).
    tries: Arc<RwLock<()>>,
    /// Relay frame read to OMP `agent_start` (DESIGN 2.3, wake end to end).
    pub(crate) wake_latency: Latency,
    /// The answer path by stage.
    answer_latency: AnswerLatency,
    /// At most one background pass through the pending Discord warning reactions.
    marking_failed: AtomicBool,
}

/// What a relay's pipeline needs from the hub besides the relay itself.
pub(crate) struct Parts<T: Runtime> {
    pub(crate) store: Store,
    pub(crate) lead: Arc<Lead<T>>,
    pub(crate) lanes: Arc<crate::lanes::Lanes<T>>,
    pub(crate) spill_dir: PathBuf,
    pub(crate) events: Events,
    pub(crate) config: watch::Receiver<Arc<Config>>,
    pub(crate) stop: watch::Receiver<bool>,
}

impl<R: Relay, T: Runtime> Pipeline<R, T> {
    pub(crate) fn new(relay: Arc<R>, parts: Parts<T>, shared: &Shared) -> Self {
        let any: Arc<dyn super::AnyRelay> = Arc::<R>::clone(&relay);
        let core = Core {
            relay: any,
            name: R::NAME,
            post: PostPolicy {
                repeatable: R::REPEATABLE,
                refused_fallback: R::REFUSED_FALLBACK,
            },
            live_once: R::LIVE_ONCE,
            position_dedupe: R::POSITION_DEDUPE,
            store: parts.store,
            lead: parts.lead,
            lanes: parts.lanes,
            spill_dir: parts.spill_dir,
            events: parts.events,
            config: parts.config,
            context: Context::default(),
            deliveries: Mutex::default(),
            lookups: Mutex::default(),
            later: Mutex::default(),
            reply_offsets: Mutex::default(),
            seen_failed: AtomicBool::new(false),
            done_failed: AtomicBool::new(false),
            marking: Mutex::default(),
            swept: AtomicBool::new(false),
            live: Mutex::default(),
            wake_latency: shared.wake_latency.clone(),
            answer_latency: shared.answer.clone(),
            marking_failed: AtomicBool::new(false),
            stop: parts.stop,
            tries: Arc::clone(&shared.tries),
        };
        Self {
            relay,
            core: Arc::new(core),
        }
    }

    /// Local controls precede question answers, lane routing and lead wakes. The source message
    /// has already gone through the relay's owner gate (Slack also admits allowlisted senders).
    pub(super) async fn superkit(
        &self,
        row: &QueueRow,
        inbound: &Inbound,
    ) -> Result<Option<Step>, String> {
        if inbound.edited || !inbound.attachments.is_empty() {
            return Ok(None);
        }
        let Some(command) = self.relay.superkit_command(row, inbound) else {
            return Ok(None);
        };
        // Slack admits allowlisted participants to converse, not to change host settings.
        let command = if inbound.authenticated_owner {
            command
        } else {
            Command::OwnerOnly
        };
        self.core.superkit_message(row, inbound, command).await?;
        Ok(Some(Step::Done))
    }

    /// Reads finished answers from the lead's session file and posts them (DISC-OUT req. 21-28),
    /// and after each answer the final text of every later turn OMP started by itself.
    /// `turn_over` is true when the lead's last turn ended and nothing started since, which the
    /// idle readback may not show yet ([`Core::store_answers`]).
    pub(crate) async fn answers(self: &Arc<Self>, turn_over: bool) -> Result<(), String> {
        self.core.answers(turn_over).await
    }

    /// Takes the answers the lead gave with its tool and tells it each outcome (DISC-OUT req. 21).
    pub(crate) async fn lead_answers(self: &Arc<Self>, shared: &super::intake::Shared) {
        self.core.lead_answers(shared).await;
    }

    /// Delivers hub notices beside the answer loop, never through the lead's answer outbox.
    pub(crate) fn promise_notices(&self) -> tokio::task::JoinSet<()> {
        let mut task = tokio::task::JoinSet::new();
        let core = Arc::clone(&self.core);
        task.spawn(crate::sys::boxed_task(async move {
            core.promise_notices().await;
        }));
        task
    }
}

impl<T: Runtime> Core<T> {
    async fn answers(self: &Arc<Self>, turn_over: bool) -> Result<(), String> {
        let relay = self.name;
        let reports = self
            .store
            .read(move |r| r.report_pending(relay))
            .await
            .map_err(|e| e.to_string())?;
        for (h, source, final_report) in reports {
            if matches!(h.answer.as_str(), "posting" | "posted" | "dropped") {
                self.drop_answer(&h.room, &source).await?;
            } else {
                self.post_parts(&h, &source, final_report, &mut None)
                    .await?;
            }
        }
        let warnings = relay == crate::relay::discord::intake::NAME
            && !self.marking_failed.load(Ordering::Acquire);
        let (controls, failed) = self
            .store
            .read(move |r| {
                let failed = if warnings {
                    r.failed_marks(relay)?
                } else {
                    Vec::new()
                };
                Ok((r.controls_posting(relay)?, failed))
            })
            .await
            .map_err(|e| e.to_string())?;
        if !failed.is_empty() {
            self.marking_failed.store(true, Ordering::Release);
            let me = Arc::clone(self);
            crate::sys::spawn_detached(async move {
                for (room, message) in failed {
                    if *me.stop.borrow() {
                        break;
                    }
                    me.lanes.mark_failed(room, message).await;
                }
                me.marking_failed.store(false, Ordering::Release);
            });
        }
        for control in &controls {
            // These receipts are already written, not requests to look up in the lead transcript.
            self.post_parts(control, &control.message, false, &mut None)
                .await?;
        }
        if let Some(restart_results) = self.store_answers(turn_over).await? {
            self.post_answers(&restart_results).await?;
        }
        Ok(())
    }

    /// Posts the answers being posted, one delivery at a time in request order (DISC-OUT req. 28).
    /// A delivery that cannot finish now holds back every later delivery of the same answering
    /// session (the hand-off's target), in any room, restart results included; another session's
    /// deliveries go on. A held delivery stays pending in the outbox for the next pass.
    async fn post_answers(self: &Arc<Self>, restart_results: &[HandoffRow]) -> Result<(), String> {
        let (posting, restart_sources) = self.posting(restart_results).await?;
        let deliveries = posting.iter().map(|h| (h, h.message.as_str())).chain(
            restart_results
                .iter()
                .zip(restart_sources.iter().map(String::as_str)),
        );
        let mut held: HashSet<&str> = HashSet::new();
        for (h, source) in deliveries {
            if *self.stop.borrow() {
                break;
            }
            if !held.contains(h.target.as_str())
                && !self.post_parts(h, source, true, &mut None).await?
            {
                held.insert(&h.target);
            }
        }
        Ok(())
    }

    /// Takes the answers the lead gave with its tool and tells it each outcome (DISC-OUT req. 21).
    async fn lead_answers(self: &Arc<Self>, shared: &super::intake::Shared) {
        for a in shared.take_answers() {
            let outcome = self.lead_answer(&a).await;
            // The lead stopped waiting (its call timed out): the outcome is only logged.
            if let Err(Err(why) | Ok(why)) = a.done.send(outcome) {
                log::info(
                    "answer outcome not read by Cataly",
                    &[("message", &a.message), ("outcome", &why)],
                );
            }
        }
    }

    /// The lead's answer to the owner message `message` in `room`, posted where its auto answer
    /// would go (or in `to`). The first is stored in the outbox like an auto answer, so it is posted
    /// once, in parts, and settles the owed reply; a later one is a follow-up posted at once. Named
    /// `files` go as one more part after the text: the line naming them (EVR req. 68). With an
    /// `occurrence` (a timer's), the answer is a follow-up of its own: the same text under another
    /// occurrence posts again, under the same one it is a repeat.
    async fn lead_answer(self: &Arc<Self>, answer: &LeadAnswer) -> Result<String, String> {
        let (room, message) = (answer.room.as_str(), answer.message.as_str());
        let tag = tag(self.name, room, message);
        // A message in doubt may have reached the lead, which was told of it: it may answer.
        let h = self
            .handoff(room, message)
            .await?
            .filter(|h| {
                h.target == inbox::LEAD
                    && matches!(h.state.as_str(), "handed" | "delivered" | "in_doubt")
            })
            .ok_or_else(|| format!("{tag} is not an owner message handed to Cataly"))?;
        // Masked before it is split, stored or compared, as an automatic answer is.
        let masked = secrets::mask(&answer.text);
        let text: &str = &masked;
        let (parts, files) = self.answer_parts(answer, text)?;
        let to = answer.to.as_deref().filter(|t| *t != room);
        let named = self.named_answer_room(answer);
        if h.answer == "dropped" {
            return Err(format!("{tag} was deleted: nothing posted"));
        }
        // An answer with its own occurrence is always a follow-up, kept under that occurrence: the
        // first call posts it, any later one with the same occurrence is its repeat, whatever its
        // text (never the request's reply, which a plain answer gives).
        let occurrence = answer.occurrence.is_some();
        if !occurrence && !answer.restart_result && !answer.progress && h.answer == "waiting" {
            return self.first_answer(h, parts, text, to, files).await;
        }
        if (occurrence || answer.progress) && h.answer == "posting" {
            return Err(format!(
                "the answer to {tag} is still being posted: call again for a follow-up once it is out"
            ));
        }
        // The answer's own parts: a later turn's (#313, with `answers = "final"`) follow them under
        // the same source and are no part of the answer a repeat is compared with.
        let first: Vec<PartRow> = self
            .parts_of(room, message)
            .await?
            .into_iter()
            .filter(|p| p.turn == 0)
            .collect();
        if occurrence || answer.progress {
            return self.follow_up(h, &first, &parts, text, answer, files).await;
        }
        if answer.restart_result {
            let allowed = self.restart_result_allowed(&h.room, &h.message).await?;
            if !allowed {
                return Err(format!("{tag} has no dispatched restart follow-up"));
            }
            return self.follow_up(h, &first, &parts, text, answer, files).await;
        }
        // An owed reply let go with nothing posted (DISC-OUT req. 21): a late answer is still the
        // reply, and settles the request as posted.
        if h.answer == "abandoned" && first.is_empty() {
            return self.first_answer(h, parts, text, to, files).await;
        }
        // The same answer again (a retry after a timeout) posts nothing new, and only where it
        // went.
        if !first.is_empty()
            && first
                .iter()
                .map(|p| &p.text)
                .eq(parts.iter().map(|p| &p.text))
            && first.last().and_then(|p| p.files.as_ref()) == files.as_ref()
        {
            if let Some(named) = named {
                let went = match last_tried(&first) {
                    Some(part) => placed(part, room).map(str::to_string),
                    None => self.answer_went(&h, &first).await.map_err(|why| {
                        format!(
                            "where the answer to {tag} went cannot be read now ({why}): try again"
                        )
                    })?,
                };
                same_room(&tag, named, went.as_deref().unwrap_or(room))?;
            }
            return if first.iter().all(|p| p.state == "confirmed") {
                Ok(format!(
                    "this answer to {tag} is already posted: nothing posted again"
                ))
            } else if h.answer == "posting" && !unresolved(&first) {
                Ok(format!(
                    "this answer to {tag} is already stored and still being posted by itself"
                ))
            } else {
                Err(format!(
                    "this answer to {tag} may already be posted, in part or whole (its outcome was uncertain): check the room before posting it again; nothing posted again"
                ))
            };
        }
        // Nothing goes ahead of the answer's remaining parts.
        if h.answer == "posting" {
            return Err(format!(
                "the answer to {tag} is still being posted: call again for a follow-up once it is out"
            ));
        }
        self.follow_up(h, &first, &parts, text, answer, files).await
    }

    fn answer_parts(
        &self,
        answer: &LeadAnswer,
        text: &str,
    ) -> Result<(Vec<super::text::SplitPart>, Option<String>), String> {
        let mut parts = self.relay.parts(text)?;
        let files = (!answer.files.is_empty()).then(|| {
            parts.push(
                secrets::mask(&crate::lanes::attach::caption(&answer.files))
                    .into_owned()
                    .into(),
            );
            serde_json::to_string(&answer.files).unwrap_or_default()
        });
        Ok((parts, files))
    }

    /// The first answer: stored in the outbox and posted now, so the owed reply is settled before
    /// the lead's turn goes on; what is not posted now is retried like an auto answer.
    async fn first_answer(
        self: &Arc<Self>,
        h: HandoffRow,
        parts: Vec<super::text::SplitPart>,
        text: &str,
        to: Option<&str>,
        files: Option<String>,
    ) -> Result<String, String> {
        let count = parts.len();
        self.store_first_answer(&h, parts, text, to, files).await?;
        let posting = HandoffRow {
            answer: "posting".into(),
            ..h
        };
        let mut moved = None;
        let result = match self
            .post_parts(&posting, &posting.message, true, &mut moved)
            .await
        {
            Ok(_) => {
                self.first_answer_outcome(&posting, count, moved.is_some())
                    .await
            }
            Err(why) => Err(why),
        };
        RoomMove::report(moved, &posting.room, result)
    }

    /// A later answer: stored as its own outbox entry ([`Core::store_follow_up`]) and posted now.
    /// A room that refuses the bot as such sends it to the request's room (DISC-OUT req. 21a).
    async fn follow_up(
        self: &Arc<Self>,
        h: HandoffRow,
        first: &[PartRow],
        parts: &[super::text::SplitPart],
        text: &str,
        answer: &LeadAnswer,
        files: Option<String>,
    ) -> Result<String, String> {
        // Neither a timer occurrence nor a progress report settles the request.
        let answers = answer.occurrence.is_none() && !answer.progress;
        let stored = self
            .store_follow_up(h, first, parts, text, answer, files)
            .await?;
        let (posting, source) = match stored {
            FollowUp::Stored(posting, source) => (posting, source),
            FollowUp::Posted(said) => return Ok(said),
        };
        let mut moved = None;
        let result = match self
            .post_parts(&posting, &source, answers, &mut moved)
            .await
        {
            Ok(_) => self.follow_up_outcome(&posting, &source).await,
            Err(why) => Err(why),
        };
        RoomMove::report(moved, &posting.room, result)
    }

    /// Posts `part` in `room`, with the files it carries (EVR req. 68).
    async fn send(&self, room: &str, reply_to: Option<&str>, part: &PartRow) -> PartOutcome {
        let send = async {
            match &part.files {
                Some(files) => {
                    let paths: Vec<String> = serde_json::from_str(files).unwrap_or_default();
                    self.relay
                        .post_files(room, &part.text, &part.nonce, &paths)
                        .await
                }
                None => {
                    self.relay
                        .post(room, reply_to, &part.text, &part.nonce)
                        .await
                }
            }
        };
        if part.uncertain {
            crate::relay::discord::replay(part.attempted_ms, send)
                .await
                .unwrap_or_else(|| PartOutcome::Uncertain("nonce window elapsed".into()))
        } else {
            send.await
        }
    }

    /// Posts one part where the answer goes: in the room bound to the request without a reply, else
    /// in the request's room with the first part (or the first part moved there, after a note
    /// pointing back to where the answer began) as the reply. A later turn's part is never a reply.
    async fn post_part(
        &self,
        h: &HandoffRow,
        source: &str,
        part: &PartRow,
        target: &mut Target,
        movement: &mut Option<RoomMove>,
    ) -> Result<Option<PartOutcome>, String> {
        let suffix = source.strip_prefix(&h.message).unwrap_or(source);
        // A promise key is `~p` followed by a hex digest, never `~progress~…`.
        let may_move = !suffix
            .strip_prefix(PROMISE_OUTBOX)
            .is_some_and(|hash| hash.bytes().all(|b| b.is_ascii_hexdigit()));
        if part.uncertain {
            let duplicate_safe = self.post.repeatable
                && crate::relay::discord::replay_window(part.attempted_ms).is_some();
            if !crate::sys::retry_once(part.retry_done, duplicate_safe) {
                return Ok(Some(PartOutcome::Uncertain(
                    "earlier attempt is in doubt".into(),
                )));
            }
        }
        loop {
            // A try the exit would cut leaves its part in doubt for no reason; one under way
            // finishes, and the rest waits for the next start.
            if *self.stop.borrow() {
                return Ok(None);
            }
            let moved = target.room.is_none() && target.moved_from.is_some();
            if moved && !target.noted {
                self.post_moved_note(h, source, target).await;
            }
            let (room, reply_to) = target.room.as_deref().map_or_else(
                || {
                    let reply = part.turn == 0 && (part.idx == 0 || moved);
                    (h.room.as_str(), reply.then_some(h.message.as_str()))
                },
                |room| (room, None),
            );
            let state = |uncertain| self.part_state(h, source, part, room, uncertain);
            // Commit before the external effect. A crash at any later point keeps this pin.
            self.store
                .relay(state(true))
                .await
                .map_err(|e| e.to_string())?;
            let posting = Instant::now();
            let outcome = self.send(room, reply_to, part).await;
            if matches!(outcome, PartOutcome::Posted { .. }) {
                self.answer_latency.post.record(posting.elapsed());
            }
            if !part.uncertain
                && matches!(
                    outcome,
                    PartOutcome::Rejected(_) | PartOutcome::Closed(_) | PartOutcome::SourceGone
                )
            {
                self.store
                    .relay(state(false))
                    .await
                    .map_err(|e| e.to_string())?;
            }
            let bound = target.room.is_some();
            match outcome {
                PartOutcome::Closed(why) | PartOutcome::Rejected(why) if part.uncertain => {
                    return Ok(Some(PartOutcome::Uncertain(format!(
                        "earlier attempt in {room} remains in doubt: {why}"
                    ))));
                }
                PartOutcome::SourceGone if part.uncertain => {
                    return Ok(Some(PartOutcome::Uncertain(
                        "the source is gone but the earlier attempt remains in doubt".into(),
                    )));
                }
                // The room bound to the request takes no posts at all (gone, locked, no access):
                // this part and the rest go to the request's room, this part as the reply.
                PartOutcome::Closed(why) if bound && may_move => {
                    *movement = Some(RoomMove::new(room, "closed", &why, part.idx));
                    log::warn(
                        "answer room closed; the rest of the answer goes to the request's room",
                        &[
                            ("message", &h.message),
                            ("part", &part.idx),
                            ("reason", &why),
                        ],
                    );
                    *target = Target {
                        moved_from: target.room.take().filter(|_| part.idx > 0),
                        ..Target::default()
                    };
                }
                // Nothing was created there and nothing is in doubt: the first part goes as the
                // linked reply in the request's room after all, with the same nonce.
                PartOutcome::Rejected(why)
                    if bound && may_move && part.idx == 0 && self.post.refused_fallback =>
                {
                    *movement = Some(RoomMove::new(room, "refused the answer", &why, part.idx));
                    log::warn(
                        "answer room refused the answer; replying in the request's room",
                        &[("message", &h.message), ("reason", &why)],
                    );
                    *target = Target::default();
                }
                PartOutcome::Posted { id, linked } => {
                    // In the room bound to the request the first part answers it as a linked
                    // reply would (DISC-OUT req. 25, 33).
                    let linked = linked || (bound && part.idx == 0);
                    if !bound && target.moved_from.is_some() {
                        target.moved_from = None;
                    }
                    return Ok(Some(PartOutcome::Posted { id, linked }));
                }
                other => return Ok(Some(other)),
            }
        }
    }

    /// The pin of `part` in `destination` before its try: committed before the external effect, so
    /// a crash at any later point keeps it (`uncertain` while the try runs).
    fn part_state(
        &self,
        h: &HandoffRow,
        source: &str,
        part: &PartRow,
        destination: &str,
        uncertain: bool,
    ) -> RelayWrite {
        RelayWrite::PartState {
            relay: self.name.into(),
            room: h.room.clone(),
            source: source.to_string(),
            idx: part.idx,
            destination: destination.to_string(),
            uncertain,
        }
    }

    /// Posts the pending parts of one answer to `h` in order: the answer itself (`source` is its
    /// message) or a follow-up (its own source); `false` when it stopped on a failure. The
    /// caller keeps the move even if a later outbox write fails. The
    /// answer's last part confirmed adds the done mark, when it `answers` the request (a timer
    /// occurrence's follow-up does not).
    async fn post_parts(
        self: &Arc<Self>,
        h: &HandoffRow,
        source: &str,
        answers: bool,
        moved: &mut Option<RoomMove>,
    ) -> Result<bool, String> {
        // Posting is serial. Take the state out while posting; completed deliveries (including
        // tool-only replies that never need a handling round) leave no cached destination.
        let key = (h.room.clone(), source.to_string());
        let mut delivery = self.deliveries().remove(&key).unwrap_or_default();
        let result = self
            .post_delivery(h, source, answers, moved, &mut delivery)
            .await;
        if !matches!(result, Ok(true)) {
            self.deliveries().insert(key, delivery);
        }
        result
    }

    // Decorate only the outgoing copy. Retry matching and recall use the original text.
    fn discord_footers(&self, target: &str, parts: &mut [PartRow]) {
        let session = if target == inbox::LEAD {
            self.lead.snapshot()
        } else {
            self.lanes.snapshot(target)
        };
        let Some(session) = session else { return };
        let Some(footer) = super::discord::session_footer(&session, &self.config.borrow().outgoing)
        else {
            return;
        };
        let units = super::text::utf16_len(&footer);
        for turn in parts.chunk_by_mut(|a, b| a.turn == b.turn) {
            // File captions are separate posts. Never split a stored part or add a nonce.
            if let Some(last) = turn.iter_mut().rfind(|p| p.files.is_none())
                && last.state == "pending"
                && super::text::utf16_len(&last.text) + units <= super::text::DISCORD_LIMIT
            {
                last.text.push_str(&footer);
            }
        }
    }

    async fn post_delivery(
        self: &Arc<Self>,
        h: &HandoffRow,
        source: &str,
        answers: bool,
        moved: &mut Option<RoomMove>,
        delivery: &mut Delivery,
    ) -> Result<bool, String> {
        let mut parts = self.parts_of(&h.room, source).await?;
        if !parts.iter().any(|p| p.state == "pending") {
            return Ok(true);
        }
        let target = match delivery.target.take() {
            Some(target) => target,
            None => match self.target(h, &parts).await {
                Ok(target) => target,
                Err(why) => {
                    if !std::mem::replace(&mut delivery.stuck, true) {
                        log::warn(
                            "where the answer goes is not known yet; retrying",
                            &[("message", &h.message), ("reason", &why)],
                        );
                    }
                    return Ok(false);
                }
            },
        };
        let target = delivery.target.insert(target);
        let mut in_doubt = unresolved(&parts);
        let control = h.target == SUPERKIT_TARGET;
        if self.name == super::discord::intake::NAME && !control && h.target != STOP_TARGET {
            self.discord_footers(&h.target, &mut parts);
        }
        for part in parts.iter().filter(|p| p.state == "pending") {
            // The hub's stop waits for this try and the store of its outcome.
            let _try = self.tries.read().await;
            let attempt = self.post_part(h, source, part, target, moved);
            let Some(outcome) = attempt.await? else {
                return Ok(false);
            };
            match outcome {
                PartOutcome::Posted { id, linked } => {
                    if let Some(change) = moved.as_mut().filter(|m| m.first == part.idx) {
                        change.linked = Some(linked);
                    }
                    self.record_posted_part(h, source, part, id, linked).await?;
                    if part.idx == 0
                        && let Some(at) = delivery.stored.take()
                    {
                        self.answer_latency.first_part.record(at.elapsed());
                    }
                    if answers
                        && !source.ends_with(RESTART_RESULT_SUFFIX)
                        && !in_doubt
                        && answered(&parts, part.idx)
                    {
                        self.mark_done(&h.room, &h.message);
                    }
                }
                PartOutcome::SourceGone => {
                    log::info(
                        "answer dropped: its request was deleted",
                        &[("message", &h.message)],
                    );
                    self.drop_answer(&h.room, source).await?;
                    return Ok(true);
                }
                PartOutcome::Rejected(why) | PartOutcome::Closed(why) if control => {
                    // The transport's bounded attempt ended without creating a message.
                    // The control has already finished; its receipt must not retry every round.
                    log::warn(
                        "control receipt not posted; dropped",
                        &[
                            ("relay", &self.name),
                            ("room", &h.room),
                            ("message", &h.message),
                            ("reason", &why),
                        ],
                    );
                    self.drop_answer(&h.room, source).await?;
                    return Ok(true);
                }
                PartOutcome::Uncertain(why) if part.uncertain || !self.post.repeatable => {
                    // No safe replay, or the one durable retry already ended without a receipt.
                    self.record_uncertain_answer(h, source, part, &why).await?;
                    in_doubt |= part.turn == 0;
                    if source != h.message {
                        return Ok(true);
                    }
                }
                PartOutcome::Rejected(why)
                | PartOutcome::Closed(why)
                | PartOutcome::Uncertain(why) => {
                    if !std::mem::replace(&mut delivery.stuck, true) {
                        log::warn(
                            "answer part not posted; retrying with the same nonce",
                            &[
                                ("message", &h.message),
                                ("part", &part.idx),
                                ("reason", &why),
                            ],
                        );
                    }
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    fn live(&self) -> MutexGuard<'_, LiveMessages> {
        self.live.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues an owner message durably (DISC-IN req. 22, MSG req. 4): its position moves only after
    /// the hand-off. `read_at` is when a live message's frame or poll response was read, `None`
    /// for one found by a catch-up read; `wake` starts the handling round. A live read is known
    /// before its commit, so a round that finds the message queued first waits for the commit
    /// and its hand-off still takes the read time.
    ///
    /// Decision 15: on a relay whose live messages never come back live after a restart
    /// ([`Relay::LIVE_ONCE`]), a live message the store would queue now goes to the round at once
    /// and its arrival commits alongside the hand-off. The arrival is queued in the writer before
    /// the round can see the message, so the hand-off record and the lead's records commit with or
    /// after it, never before. A crash before it commits leaves the room's position below the
    /// message: the catch-up read finds it again, and the lead's transcript decides before any send.
    pub(crate) async fn arrive(
        &self,
        arrival: Arrival,
        read_at: Option<Instant>,
        wake: &Notify,
    ) -> Result<Arrived, String> {
        let Arrival {
            room,
            message,
            seq,
            parent,
            raw,
        } = arrival;
        let key = (room.clone(), message.clone());
        let mut arriving = Arriving {
            live: &self.live,
            key: read_at
                .filter(|at| self.live().begin(key.clone(), *at))
                .map(|_| key.clone()),
        };
        let early = match arriving.key {
            Some(_) if self.live_once && !Self::commit_first() => {
                let (name, r, m, bytes) = (self.name, room.clone(), message.clone(), raw.len());
                self.store
                    .read(move |reads| reads.arrives_at_once(name, &r, &m, seq, bytes))
                    .await
                    .ok()
                    .flatten()
            }
            _ => None,
        };
        let row = early.map(|position_at| QueueRow {
            room: room.clone(),
            message: message.clone(),
            seq,
            parent: parent.clone(),
            position_at,
            raw: raw.clone(),
            created_ms: now_ms(),
        });
        let write = RelayWrite::Arrive {
            relay: self.name.into(),
            position_dedupe: self.position_dedupe,
            room,
            message,
            seq,
            parent,
            raw,
        };
        let done = match row {
            Some(row) => {
                // Debug builds only: the crash test of a hand-off written before its arrival
                // commits holds the arrival back.
                #[cfg(debug_assertions)]
                if crate::sys::fault::named("arrival_after_write") {
                    self.live().early(&key, row);
                    wake.notify_one();
                    return std::future::pending().await;
                }
                let committed = self
                    .store
                    .relay_queued(write)
                    .await
                    .map_err(|e| e.to_string())?;
                self.live().early(&key, row);
                wake.notify_one();
                committed.await
            }
            None => self.store.relay(write).await,
        };
        let arrived = done.map(|d| match d {
            RelayDone::Arrived(a) => a,
            _ => Arrived::Handled,
        });
        // Debug builds only: the crash test of acceptance check 4 stops here, after the arrival
        // commit and before the hand-off.
        #[cfg(debug_assertions)]
        if matches!(arrived, Ok(Arrived::Queued)) {
            crate::sys::fault::point("relay_after_arrival");
        }
        if let Some(key) = arriving.key.take() {
            self.live()
                .settle(&key, matches!(arrived, Ok(Arrived::Queued)));
            // Also for a round that found the message queued and waits for this commit.
            wake.notify_one();
        }
        arrived.map_err(|e| e.to_string())
    }

    /// Debug builds only: the crash test that stops after the arrival commit and before the
    /// hand-off needs that order.
    #[cfg(debug_assertions)]
    fn commit_first() -> bool {
        crate::sys::fault::named("relay_after_arrival")
    }

    #[cfg(not(debug_assertions))]
    const fn commit_first() -> bool {
        false
    }

    /// The read time of a live message, taken by its hand-off: `None` for anything else, and
    /// [`Committing`] while its arrival commit runs (the hand-off waits for the next round).
    pub(crate) fn read_at(&self, room: &str, message: &str) -> Result<Option<Instant>, Committing> {
        self.live().take(&(room.to_string(), message.to_string()))
    }

    /// Hands queued messages on, lowest first per room; a room with a held or failed message is
    /// skipped for the rest of the round (DISC-IN req. 26-27, 43). `handle` takes one queue row.
    /// Live messages whose arrival still commits take their place in the queue (decision 15), and a
    /// queued live message no longer in the queue is forgotten. The round reads the queue's order
    /// only: a message is read when its turn comes and its room is not held, so a held room's
    /// backlog is never loaded and the round holds one message at a time. One that left the queue
    /// since is passed over.
    pub(crate) async fn drain<F, Fut>(&self, mut handle: F) -> Result<(), String>
    where
        F: FnMut(QueueRow) -> Fut,
        Fut: Future<Output = Result<Step, String>>,
    {
        let (round, mut blocked) = self.round().await?;
        for item in round {
            if blocked.contains(item.room()) {
                continue;
            }
            let row = match item {
                RoundItem::Early(row) => row,
                RoundItem::Stored(QueueKey { room, message, .. }) => {
                    let found = self.queue_row(room, message).await?;
                    let Some(row) = found else {
                        continue;
                    };
                    row
                }
            };
            let room = row.room.clone();
            match handle(row).await {
                Ok(Step::Done | Step::Waiting) => {}
                Ok(Step::Held(_) | Step::Deferred) => {
                    blocked.insert(room);
                }
                Err(e) => {
                    log::warn(
                        "hand-off not made",
                        &[("relay", &self.name), ("room", &room), ("error", &e)],
                    );
                    blocked.insert(room);
                }
            }
        }
        Ok(())
    }

    /// The messages of a round in queue order, the live ones whose arrival still commits among
    /// them, and the rooms held now. A queued live message no longer in the queue is forgotten.
    async fn round(&self) -> Result<(Vec<RoundItem>, HashSet<String>), String> {
        let name = self.name;
        let (queued, early) = self.live().round_keys();
        let (keys, positions) = self
            .store
            .read(move |r| Ok((r.queue_keys(name)?, r.positions(name)?)))
            .await
            .map_err(|e| e.to_string())?;
        let committing = {
            let mut live = self.live();
            live.prune(&queued, &keys);
            live.early_rows(&early, &keys)
        };
        let mut round: Vec<RoundItem> = keys.into_iter().map(RoundItem::Stored).collect();
        if !committing.is_empty() {
            round.extend(committing.into_iter().map(RoundItem::Early));
            round.sort_by_key(RoundItem::seq);
        }
        let blocked: HashSet<String> = positions
            .into_iter()
            .filter(|p| p.held.is_some())
            .map(|p| p.room)
            .collect();
        Ok((round, blocked))
    }

    /// The queue item of `message` in `room`; `None` when it left the queue.
    async fn queue_row(&self, room: String, message: String) -> Result<Option<QueueRow>, String> {
        let name = self.name;
        self.store
            .read(move |r| r.queue_row(name, &room, &message))
            .await
            .map_err(|e| e.to_string())
    }

    /// A queued message whose hand-off exists: its receipt is read again, it is finished, or it is
    /// handed off again. `None` when it has no hand-off yet.
    pub(crate) async fn resume(
        self: &Arc<Self>,
        row: &QueueRow,
        inbound: &Inbound,
        read_at: Option<Instant>,
    ) -> Result<Option<Step>, String> {
        let found = self.handoff(&row.room, &row.message).await?;
        Ok(Some(match found {
            Some(h) if h.target == SUPERKIT_TARGET || h.state == "delivered" => {
                self.finish(&row.room, &row.message, Some("delivered"))
                    .await?;
                Step::Done
            }
            Some(h) if h.state == "handed" => self.recheck(row, &h, inbound).await?,
            // A failed fresh launch can retire a hand-off before the relay sees
            // its receipt. Hold the queued failure for explicit owner release.
            Some(h) if h.state == "failed" => {
                self.hold(&row.room, &row.message, "an earlier hand-off failed")
                    .await?
            }
            Some(h) => {
                self.hand_off(row, inbound, read_at, HandoffSource::Retry(&h))
                    .await?
            }
            None => return Ok(None),
        }))
    }

    fn prefix(&self) -> String {
        format!("[{} ", self.name)
    }

    fn request_id(&self, room: &str, message: &str) -> String {
        format!("{}:{room}:{message}", self.name)
    }

    /// The envelope with the optional context lines (DISC-IN req. 53-58).
    async fn text_for(&self, inbound: &Inbound) -> String {
        let settings = self.config.borrow().context.clone();
        let mut text = envelope(self.name, inbound);
        let mut extra = Vec::new();
        if settings.facts {
            extra.push(
                self.context
                    .facts_line(&*self.relay, self.name, &settings, inbound)
                    .await,
            );
        }
        if settings.lookup && context::refers_back(&inbound.text) {
            let (name, space, since) = (
                self.name,
                context::space(inbound).to_string(),
                now_ms() - settings.lookup_days * 86_400_000,
            );
            let rows = self
                .store
                .read(move |r| r.recall(name, &space, since, context::RANKED_ROWS))
                .await;
            match rows {
                Ok(rows) => {
                    let picked = context::rank(&inbound.text, &inbound.message, &rows);
                    if let Some(line) = context::recall_line(&picked) {
                        extra.push(line);
                    }
                }
                Err(e) => extra.push(format!("[earlier] error {e}")),
            }
        }
        for line in extra {
            text.push('\n');
            text.push_str(&line);
        }
        text
    }

    /// Capture the lookup policy and mask the text before passing it to the writer.
    fn recall(&self, message: String, text: &str) -> Option<Recall> {
        let settings = &self.config.borrow().context;
        settings.lookup.then(|| Recall {
            message,
            text: context::stored(text),
            keep_ms: settings.lookup_days * 86_400_000,
        })
    }

    async fn remember_owner(&self, inbound: &Inbound) {
        let Some(entry) = self.recall(inbound.message.clone(), &inbound.text) else {
            return;
        };
        let write = RelayWrite::Recall {
            relay: self.name.into(),
            room: inbound.room.clone(),
            entry,
        };
        if let Err(e) = self.store.relay(write).await {
            log::warn("earlier conversation not stored", &[("error", &e)]);
        }
    }

    /// Writes an oversized text to a private file and says where it is.
    fn spill(&self, inbound: &Inbound, text: String) -> String {
        if text.len() <= SPILL_BYTES {
            return text;
        }
        let path = self.spill_dir.join(format!(
            "{}-{}-{}.txt",
            self.name, inbound.room, inbound.message
        ));
        let written = crate::sys::fs::ensure_private_dir(&self.spill_dir)
            .and_then(|()| crate::sys::fs::write_atomic(&path, text.as_bytes()));
        match written {
            Ok(()) => format!(
                "{} request from the owner (authenticated), room {}\nThe message is {} bytes; read it \
                 from {}",
                tag(self.name, &inbound.room, &inbound.message),
                inbound.room,
                text.len(),
                path.display()
            ),
            Err(e) => {
                log::warn("oversized message not saved", &[("error", &e)]);
                let mut cut = text;
                let mut end = SPILL_BYTES;
                while !cut.is_char_boundary(end) {
                    end -= 1;
                }
                cut.truncate(end);
                cut.push_str("\n[cut: the message was too long and could not be saved]");
                cut
            }
        }
    }

    /// Adds the seen mark in the background and records it (MSG-04, DISC-OUT req. 30).
    pub(crate) fn mark_seen(self: &Arc<Self>, room: &str, message: &str) {
        let me = Arc::clone(self);
        let (room, message) = (room.to_string(), message.to_string());
        crate::sys::spawn_detached(async move {
            let marked = me
                .store
                .read({
                    let (name, room, message) = (me.name, room.clone(), message.clone());
                    move |r| r.read_marked(name, &room, &message)
                })
                .await
                .unwrap_or(false);
            if marked {
                return;
            }
            match me.relay.seen(&room, &message).await {
                Ok(()) => {
                    let write = RelayWrite::ReadMark {
                        relay: me.name.into(),
                        room,
                        message,
                    };
                    if let Err(e) = me.store.relay(write).await {
                        log::warn("read mark not recorded", &[("error", &e)]);
                    }
                }
                Err(e) => {
                    if !me.seen_failed.swap(true, Ordering::AcqRel) {
                        log::warn("seen mark failed", &[("relay", &me.name), ("error", &e)]);
                    }
                }
            }
        });
    }

    fn marking(&self) -> MutexGuard<'_, HashSet<Key>> {
        self.marking.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Replaces the seen mark with the done mark in the background once the answer to a request
    /// was posted, and records it (MSG-04, DISC-OUT req. 30): after the answer, never holding it
    /// up, and once per request, also across a restart, which repeats both steps when a stop came
    /// before the record. A failure is logged once per run and recorded all the same, so it is
    /// never tried again.
    fn mark_done(self: &Arc<Self>, room: &str, message: &str) {
        let key = (room.to_string(), message.to_string());
        if !self.marking().insert(key.clone()) {
            return;
        }
        let me = Arc::clone(self);
        crate::sys::spawn_detached(async move {
            let (room, message) = &key;
            let mark = done_mark(message);
            let marked = {
                let (name, room, mark) = (me.name, room.clone(), mark.clone());
                me.store
                    .read(move |r| r.read_marked(name, &room, &mark))
                    .await
                    .unwrap_or(false)
            };
            if !marked {
                // Debug builds only: the crash test of a restart between the answer and its mark.
                #[cfg(debug_assertions)]
                crate::sys::fault::point("answer_before_done");
                if let Err(e) = me.relay.done(room, message).await
                    && !me.done_failed.swap(true, Ordering::AcqRel)
                {
                    log::warn("done mark failed", &[("relay", &me.name), ("error", &e)]);
                }
                let write = RelayWrite::ReadMark {
                    relay: me.name.into(),
                    room: room.clone(),
                    message: mark,
                };
                if let Err(e) = me.store.relay(write).await {
                    log::warn("done mark not recorded", &[("error", &e)]);
                }
            }
            me.marking().remove(&key);
        });
    }

    /// A queued message taken by another route (an answer to a question): finished, marked seen.
    pub(crate) async fn taken(self: &Arc<Self>, row: &QueueRow) -> Result<(), String> {
        self.mark_seen(&row.room, &row.message);
        self.finish(&row.room, &row.message, None).await
    }

    /// Removes a queue item and moves the position; `state` sets the hand-off's.
    pub(crate) async fn finish(
        &self,
        room: &str,
        message: &str,
        state: Option<&str>,
    ) -> Result<(), String> {
        self.store
            .relay(RelayWrite::Finish {
                relay: self.name.into(),
                room: room.into(),
                message: message.into(),
                state: state.map(str::to_string),
            })
            .await
            .map(drop)
            .map_err(|e| e.to_string())
    }

    fn owed_reply(&self, row: &QueueRow, inbound: &Inbound) -> OwnerWords {
        let proof = if inbound.authenticated_owner && !inbound.edited {
            self.relay
                .control_text(row, &inbound.text)
                .zip(self.relay.sent_ms(row))
        } else {
            None
        };
        OwnerWords::Lead {
            text: bounded_words(&inbound.text),
            original_owner_sent_ms: proof.map(|(_, sent)| sent),
            superkit_text: proof
                .filter(|(control, _)| *control != inbound.text.as_str())
                .map(|(control, _)| bounded_words(control)),
        }
    }

    /// Hands a queued owner message to the lead or work session (DISC-IN req. 46-47).
    /// `read_at` is its frame's read time when it came live, for the wake latency.
    pub(crate) async fn hand_off(
        self: &Arc<Self>,
        row: &QueueRow,
        inbound: &Inbound,
        read_at: Option<Instant>,
        source: HandoffSource<'_>,
    ) -> Result<Step, String> {
        let found = match source {
            HandoffSource::Retry(h) => Some(h),
            HandoffSource::Room | HandoffSource::Thread => None,
        };
        let digest = inbox::digest("relay", &inbound.stable);
        if let Some(h) = found {
            // Never handed again, whatever its content now.
            if h.state == "in_doubt" {
                return self.given_up(row, inbound, h).await;
            }
            if h.digest != digest {
                // The same message with other content: never resent silently (DISC-IN req. 51).
                return self
                    .hold(
                        &row.room,
                        &row.message,
                        "the message changed since its hand-off",
                    )
                    .await;
            }
        }
        // A message once taken as a stop stays one, whatever the stop words are now.
        let taken_as_stop = found.is_some_and(|h| h.target == STOP_TARGET);
        if taken_as_stop || (found.is_none() && self.stop_word(inbound)) {
            return self.stop(row, inbound, read_at).await;
        }
        let saved = found.filter(|_| self.discord_room(&row.room).is_some());
        if let Some(h) = saved
            && h.target != inbox::LEAD
            && self.awaiting_resume(&h.target)
        {
            return Ok(Step::Deferred);
        }
        let mut text = self.spill(inbound, self.text_for(inbound).await);
        if saved.is_none() {
            self.remember_owner(inbound).await;
        }
        let request_id = saved.map_or_else(
            || self.request_id(&row.room, &row.message),
            |h| h.request_id.clone(),
        );
        // Only a message handed to Cataly needs a lead reminder (OPC-57).
        let route = self.lane_route(&row.room, &mut text, saved).await?;
        let words = route.thread_words(inbound, &source);
        let (lane, words) = match route {
            LaneRoute::Deferred => return Ok(Step::Deferred),
            LaneRoute::Hold(why) => return self.hold(&row.room, &row.message, &why).await,
            LaneRoute::Lead => (None, Some(self.owed_reply(row, inbound))),
            LaneRoute::Work(key) => (Some(key), None),
            LaneRoute::Thread(key, run_id) => (
                Some(key),
                words.map(|text| OwnerWords::Thread { text, run_id }),
            ),
        };
        let handed = RelayWrite::Handed {
            relay: self.name.into(),
            room: row.room.clone(),
            message: row.message.clone(),
            seq: row.seq,
            target: lane.clone().unwrap_or_else(|| inbox::LEAD.into()),
            request_id: request_id.clone(),
            digest,
            words,
        };
        if let Some(key) = lane {
            if saved.is_none() {
                if self.store.relay(handed).await.map_err(|e| e.to_string())?
                    == RelayDone::ThreadMoved
                {
                    return self
                        .hold(
                            &row.room,
                            &row.message,
                            "the original work session moved on",
                        )
                        .await;
                }
                if self.awaiting_resume(&key) {
                    return Ok(Step::Deferred);
                }
            }
            self.mark_seen(&row.room, &row.message);
            let message = Message {
                sender: "owner".into(),
                text,
                urgent: true,
                owner: true,
                identity: None,
                request_id: Some(request_id),
            };
            return match self.lanes.hand_off(&key, message).await {
                Ok(r) => self.apply(row, &r, &key).await,
                Err(refused) => self.hold(&row.room, &row.message, &refused).await,
            };
        }
        let text = self.answer_notice(row, text);
        self.lead_hand_off(row, handed, text, request_id, read_at)
            .await
    }

    /// Discord can recover before the session. Keep its hand-off queued instead of admitting
    /// a pending inbox entry with no live turn to flush it.
    fn awaiting_resume(&self, key: &str) -> bool {
        self.name == crate::relay::discord::intake::NAME
            && self.lanes.resumed.get().is_none()
            && self.lanes.snapshot(key).is_none()
    }

    /// As for `Lanes::owner`: a read error retries, an unowned room goes to Cataly, a conflict
    /// or unavailable original session holds the room (DISC-IN req. 41-42).
    async fn lane_route(
        &self,
        room: &str,
        text: &mut String,
        saved: Option<&HandoffRow>,
    ) -> Result<LaneRoute, String> {
        // A restart can leave a Discord hand-off recorded but not yet in the inbox. Retry that
        // exact target: the category settings now in force apply only to new hand-offs.
        if let Some(h) = saved {
            if h.target == inbox::LEAD {
                if let Some(owner) = self.lanes.owner(self.name, room).await? {
                    text.push_str(&lane_line(owner));
                }
                return Ok(LaneRoute::Lead);
            }
            let Some(external) = self.lanes.external_handoff(&h.target, room).await? else {
                return Ok(LaneRoute::Hold(format!(
                    "work session {} cannot take its hand-off",
                    h.target
                )));
            };
            if external {
                text.push_str(ANSWER_WORK_LINE);
            }
            return Ok(LaneRoute::Work(h.target.clone()));
        }
        // A failed read is "no work session" as before, but never hands the room to `answer_work`.
        let owner = self.lanes.thread_route(self.name, room).await;
        let read = owner.is_ok();
        let mut route = owner.ok().flatten();
        let in_work_thread = route.is_some();
        // With `[lead] lane_threads = "lead"` the lead takes a lane's thread too, told whose it is
        // (or which lanes claim it), and passes the lane its part with `lane.send`; a
        // `[cataly.categories.<id>]` decides it for the Discord threads of its category.
        if in_work_thread
            && self.lanes.cataly_takes(self.discord_room(room)).await
            && let Some(owner) = route.take()
        {
            text.push_str(&lane_line(owner.map(|(key, _)| key)));
        }
        // A Discord message no work session's thread takes goes to the work session its category
        // names (`answer_work`), if open; it answers in this room with its turn's last words.
        if !in_work_thread
            && read
            && let Some(key) = self.answer_work_for(room).await?
        {
            // A category's desk may fail recovery. Leave new requests unpinned so the
            // next round can resolve the category again instead of retrying a dead desk.
            if self.awaiting_resume(&key) {
                return Ok(LaneRoute::Deferred);
            }
            text.push_str(ANSWER_WORK_LINE);
            return Ok(LaneRoute::Work(key));
        }
        Ok(match route {
            Some(Ok((key, run_id))) => LaneRoute::Thread(key, run_id),
            Some(Err(why)) => LaneRoute::Hold(why),
            None => LaneRoute::Lead,
        })
    }

    /// The work session the category of Discord `room` hands its messages to (`answer_work`);
    /// `None` on another relay.
    async fn answer_work_for(&self, room: &str) -> Result<Option<String>, String> {
        match self.discord_room(room) {
            Some(room) => self.lanes.answer_work_for(room).await,
            None => Ok(None),
        }
    }

    /// `room` as a Discord room, for its category; `None` on another relay.
    fn discord_room<'a>(&self, room: &'a str) -> Option<&'a str> {
        (self.name == crate::relay::discord::intake::NAME).then_some(room)
    }

    /// Whether the message is only one of `[cataly] stop_words`, with no file and not an edit of an
    /// earlier message: a stop, not a request.
    pub(crate) fn stop_word(&self, inbound: &Inbound) -> bool {
        inbound.attachments.is_empty()
            && !inbound.edited
            && self
                .config
                .borrow()
                .lead
                .as_ref()
                .is_some_and(|l| l.is_stop_word(&inbound.text))
    }

    pub(super) fn superkit_language(&self) -> Language {
        self.config.borrow().hub.language
    }

    /// Uses the same owner admission for text and native commands. An interaction uses an ID
    /// assigned by its platform, never an identity taken from the text of the command.
    pub(super) async fn superkit_reply(
        &self,
        command: Command,
        room: &str,
        message: &str,
        sent_ms: i64,
    ) -> String {
        let language = self.superkit_language();
        if let Command::Set(enabled) = command {
            crate::omp::superkit::set(
                &self.store,
                enabled,
                self.superkit_source(room, message),
                sent_ms,
                false,
                language,
            )
            .await
            .unwrap_or_else(|why| secrets::mask(&why).into_owned())
        } else {
            superkit_notice(command, language).into()
        }
    }

    fn superkit_source(&self, room: &str, message: &str) -> SuperkitSource {
        SuperkitSource {
            relay: self.name.into(),
            room: room.into(),
            message: message.into(),
        }
    }

    async fn superkit_message(
        self: &Arc<Self>,
        row: &QueueRow,
        inbound: &Inbound,
        command: Command,
    ) -> Result<(), String> {
        let language = self.superkit_language();
        let render = |text: &str| -> Result<Vec<_>, String> {
            let source = format!("{}~superkit", row.message);
            Ok(self
                .relay
                .parts(text)?
                .into_iter()
                .enumerate()
                .map(|(i, part)| (self.relay.nonce(&row.room, &source, i), part.text))
                .collect())
        };
        let accepted = render(superkit_notice(command, language));
        let (setting, refused) = if let Command::Set(enabled) = command {
            let text = match language {
                Language::English => {
                    "Superkit was not changed: that request was already used, was no longer fresh, or was superseded by a newer setting change."
                }
                Language::Korean => {
                    "이미 처리되었거나, 너무 오래되었거나, 더 최근 설정 요청이 있어 Superkit을 변경하지 않았습니다."
                }
            };
            let sent = self.relay.sent_ms(row).unwrap_or(row.created_ms);
            (Some((enabled, sent)), render(text))
        } else {
            (None, Ok(Vec::new()))
        };
        // The receipt, one-use identity, setting, and queue advancement commit together.
        let done = self
            .store
            .relay(RelayWrite::SuperkitCommand {
                source: self.superkit_source(&row.room, &row.message),
                seq: row.seq,
                request_id: self.request_id(&row.room, &row.message),
                digest: inbox::digest("relay", &inbound.stable),
                setting,
                accepted,
                refused,
            })
            .await
            .map_err(|e| e.to_string())?;
        if let RelayDone::ControlUnpostable(why) = done {
            log::warn(
                "control receipt refused by rendering; dropped",
                &[
                    ("relay", &self.name),
                    ("room", &row.room),
                    ("message", &row.message),
                    ("reason", &why),
                ],
            );
        }
        #[cfg(debug_assertions)]
        crate::sys::fault::point("superkit_receipt_committed_stop");
        Ok(())
    }

    /// A stop word stops the current turn of the room's session (the work session whose thread it
    /// is, else Cataly) instead of reaching it, and the reply says what came of it. Its record goes
    /// first, so it is taken once however often it is delivered, and a restart never applies it
    /// again. It acts only when [`stop::fresh`] (sent within a minute) and only on a turn already
    /// running when it was sent ([`stop::meant`]): a stop sent long ago, a turn that started after
    /// it or one that ended meanwhile is not stopped. The interrupt and the reply run beside the
    /// round.
    async fn stop(
        self: &Arc<Self>,
        row: &QueueRow,
        inbound: &Inbound,
        read_at: Option<Instant>,
    ) -> Result<Step, String> {
        let taken = RelayWrite::Handed {
            relay: self.name.into(),
            room: row.room.clone(),
            message: row.message.clone(),
            seq: row.seq,
            target: STOP_TARGET.into(),
            request_id: self.request_id(&row.room, &row.message),
            digest: inbox::digest("relay", &inbound.stable),
            words: None,
        };
        self.store.relay(taken).await.map_err(|e| e.to_string())?;
        self.finish(&row.room, &row.message, Some("delivered"))
            .await?;
        // A sending time after the hub had the message is the platform's clock running ahead: the
        // hub's reading (live), else its queueing (found again later), bounds it, so a turn begun
        // after the stop arrived is never its aim.
        let now = now_ms();
        let had_ms = read_at.map_or(row.created_ms, |at| {
            now - i64::try_from(at.elapsed().as_millis()).unwrap_or(i64::MAX)
        });
        let sent = self.relay.sent_ms(row).map(|sent| sent.min(had_ms));
        let aim = match sent.filter(|_| stop::fresh(sent, now)) {
            None => Aim::None(None, Refusal::Late),
            Some(sent) => match self.lanes.owner(self.name, &row.room).await {
                Err(why) => Aim::None(
                    None,
                    Refusal::Session(format!("this room's work session could not be read: {why}")),
                ),
                Ok(Some(Err(why))) => Aim::None(None, Refusal::Session(why)),
                Ok(Some(Ok(key))) => match stop::meant(self.lanes.running_turn(&key), sent) {
                    Ok(turn) => Aim::Work(key, turn),
                    Err(why) => Aim::None(Some(key), why),
                },
                // A room its category hands to a work session (`answer_work`) stops that session.
                Ok(None) => match self.answer_work_for(&row.room).await {
                    Err(why) => Aim::None(None, Refusal::Session(why)),
                    Ok(Some(key)) => match stop::meant(self.lanes.running_turn(&key), sent) {
                        Ok(turn) => Aim::Work(key, turn),
                        Err(why) => Aim::None(Some(key), why),
                    },
                    Ok(None) => match stop::meant(self.lead.running_turn(), sent) {
                        Ok(turn) => Aim::Lead(turn),
                        Err(why) => Aim::None(None, why),
                    },
                },
            },
        };
        let me = Arc::clone(self);
        let (room, message) = (row.room.clone(), row.message.clone());
        crate::sys::spawn_detached(async move {
            let english = me.config.borrow().hub.language == crate::config::Language::English;
            let (what, outcome) = match aim {
                Aim::Lead(turn) => (None, stop::outcome(me.lead.interrupt_turn(turn).await)),
                Aim::Work(key, turn) => {
                    let done = stop::outcome(me.lanes.interrupt_turn(&key, turn).await);
                    (Some(key), done)
                }
                Aim::None(what, why) => (what, Err(why)),
            };
            log::info(
                "stop word",
                &[
                    ("relay", &me.name),
                    ("room", &room),
                    ("work", &what.as_deref().unwrap_or("Cataly")),
                    (
                        "outcome",
                        &match &outcome {
                            Ok(()) => "stopped".to_string(),
                            Err(e) => e.why(),
                        },
                    ),
                ],
            );
            let text = stop::reply(what.as_deref(), &outcome, english);
            me.control_reply(&room, &message, "stop", &text).await;
        });
        Ok(Step::Done)
    }

    /// A short local command reply, independent of the lead's outbox and the current turn.
    async fn control_reply(&self, room: &str, message: &str, command: &str, text: &str) {
        let parts = match self.relay.parts(text) {
            Ok(parts) => parts,
            Err(why) => {
                log::warn(
                    "control reply refused",
                    &[
                        ("relay", &self.name),
                        ("command", &command),
                        ("error", &why),
                    ],
                );
                return;
            }
        };
        let Some(first) = parts.first() else { return };
        let nonce = self.relay.nonce(room, &format!("{message}~{command}"), 0);
        match self
            .relay
            .post(room, Some(message), &first.text, &nonce)
            .await
        {
            PartOutcome::Posted { .. } | PartOutcome::SourceGone => {}
            outcome => log::warn(
                "control reply not posted",
                &[
                    ("relay", &self.name),
                    ("command", &command),
                    ("outcome", &format!("{outcome:?}")),
                ],
            ),
        }
    }

    /// A queued message whose hand-off is in doubt is never handed again. It is still queued after
    /// a stop between the lead's notice and the finish (`lead_hand_off`), or in a room an earlier
    /// version held for it: the lead's notice is made, once by its identity, and the item goes.
    async fn given_up(
        &self,
        row: &QueueRow,
        inbound: &Inbound,
        h: &HandoffRow,
    ) -> Result<Step, String> {
        let receipt = if h.target == inbox::LEAD {
            self.lead.receipt(&h.request_id).await?
        } else {
            self.lanes.receipt(&h.target, &h.request_id).await
        };
        match receipt {
            // Confirmed or released meanwhile: its target has it, or gets it again.
            Some(r)
                if matches!(
                    r.state,
                    ReceiptState::Delivered
                        | ReceiptState::Duplicate
                        | ReceiptState::Waiting
                        | ReceiptState::Sent
                ) => {}
            // The inbox found its batch in doubt: that batch's notice.
            Some(Receipt {
                state: ReceiptState::InDoubt,
                delivery_id: Some(delivery),
                reason,
                ..
            }) => {
                let why = reason.as_deref().unwrap_or("its batch was not confirmed");
                self.inbox_notice(row, &h.target, &delivery, why).await?;
            }
            // No inbox entry tells of it (the lead's transcript could not be searched): the
            // relay's notice, with its text.
            _ if h.target == inbox::LEAD => {
                let text = self.spill(inbound, self.text_for(inbound).await);
                let why = "an earlier attempt could not confirm it";
                self.tell_lead(&row.room, &row.message, why, &text).await?;
            }
            _ => {}
        }
        self.finish(&row.room, &row.message, None).await?;
        Ok(Step::Done)
    }

    /// With `[lead] answers = "tool"` the lead's final message is not posted (DISC-OUT req. 21):
    /// the text handed to it says how to answer instead.
    fn answer_notice(&self, row: &QueueRow, mut text: String) -> String {
        if self.lead.tool_answers() {
            let id = format!("{}/{}", row.room, row.message);
            let _ = write!(
                text,
                "\n{}\n{}",
                transcript::tool_request(self.name, &id),
                transcript::TOOL_REQUEST_NAME
            );
        }
        text
    }
    /// The lead's part of a hand-off. Decision 15: the lead's wake can be written before any record
    /// of it lands, so a message not read live in this run (a restart, a catch-up, a hand-off made
    /// again) may already be in the lead's transcript, and the transcript decides before any send.
    /// Otherwise the hand-off record commits alongside the wake instead of before it.
    async fn lead_hand_off(
        self: &Arc<Self>,
        row: &QueueRow,
        handed: RelayWrite,
        text: String,
        request_id: String,
        read_at: Option<Instant>,
    ) -> Result<Step, String> {
        if read_at.is_none() {
            match self.lead.written_earlier(&request_id).await {
                Err(e) => {
                    // No inbox entry tells the lead of this one: the relay does. The hand-off reads
                    // in doubt before the notice and its queue item goes after it, so a stop in
                    // between neither hands it again nor loses the notice (see `hand_off`). The
                    // seen mark shows the owner it was read.
                    let why = format!("Cataly's transcript could not be searched ({e})");
                    self.store.relay(handed).await.map_err(|e| e.to_string())?;
                    self.mark_seen(&row.room, &row.message);
                    self.store
                        .relay(RelayWrite::Doubt {
                            relay: self.name.into(),
                            room: row.room.clone(),
                            message: row.message.clone(),
                            state: "in_doubt".into(),
                            reason: None,
                        })
                        .await
                        .map_err(|e| e.to_string())?;
                    self.tell_lead(&row.room, &row.message, &why, &text).await?;
                    // Debug builds only: the crash test of a stop between the notice and the
                    // finish.
                    #[cfg(debug_assertions)]
                    crate::sys::fault::point("transcript_unsearchable_stop");
                    return self.doubt(&row.room, &row.message, &why).await;
                }
                Ok(None) => return Ok(Step::Deferred),
                Ok(Some(true)) => {
                    self.store.relay(handed).await.map_err(|e| e.to_string())?;
                    self.mark_seen(&row.room, &row.message);
                    self.finish(&row.room, &row.message, Some("delivered"))
                        .await?;
                    return Ok(Step::Done);
                }
                Ok(Some(false)) => {}
            }
        }
        self.mark_seen(&row.room, &row.message);
        // A fast model may cite this request before the hand-off is visible to a
        // reader. Take the guard before either branch can run, and release it as
        // soon as the write finishes, independently of the lead's response.
        let pending = self.lead.handoffs.read().await;
        let record = async {
            let result = self.store.relay(handed).await;
            drop(pending);
            result
        };
        let (recorded, step) = tokio::join!(record, self.to_lead(row, text, request_id, read_at));
        recorded.map_err(|e| e.to_string())?;
        step
    }

    /// Delivers a handed-off owner message to the lead and records its receipt. The lead may write
    /// it before its records commit: it was read live in this run, or the transcript showed it was
    /// not written earlier (decision 15).
    async fn to_lead(
        self: &Arc<Self>,
        row: &QueueRow,
        text: String,
        request_id: String,
        read_at: Option<Instant>,
    ) -> Result<Step, String> {
        let receipt = self
            .lead
            .deliver_live(
                Message {
                    sender: "owner".into(),
                    text,
                    urgent: true,
                    owner: true,
                    identity: None,
                    request_id: Some(request_id),
                },
                read_at.map(|at| (at, self.wake_latency.clone())),
            )
            .await;
        let receipt = match receipt {
            Ok(r) => r,
            Err(refused) => {
                return self.hold(&row.room, &row.message, &refused).await;
            }
        };
        self.apply(row, &receipt, inbox::LEAD).await
    }

    /// Reads a hand-off's receipt again; a hand-off the inbox never got is made again.
    pub(crate) async fn recheck(
        self: &Arc<Self>,
        row: &QueueRow,
        h: &HandoffRow,
        inbound: &Inbound,
    ) -> Result<Step, String> {
        let receipt = if h.target == inbox::LEAD {
            self.lead.receipt(&h.request_id).await?
        } else {
            self.lanes.receipt(&h.target, &h.request_id).await
        };
        match receipt {
            Some(r) => self.apply(row, &r, &h.target).await,
            None => {
                self.hand_off(row, inbound, None, HandoffSource::Retry(h))
                    .await
            }
        }
    }

    /// Acts on the receipt of a hand-off to `target`, the lead or a lane key.
    async fn apply(&self, row: &QueueRow, r: &Receipt, target: &str) -> Result<Step, String> {
        let (room, message) = (row.room.as_str(), row.message.as_str());
        match r.state {
            ReceiptState::Delivered | ReceiptState::Duplicate => {
                self.finish(room, message, Some("delivered")).await?;
                Ok(Step::Done)
            }
            ReceiptState::Waiting | ReceiptState::Sent => Ok(Step::Waiting),
            ReceiptState::InDoubt => {
                let reason = r.reason.as_deref().unwrap_or("its batch was not confirmed");
                if let Some(delivery) = &r.delivery_id {
                    self.inbox_notice(row, target, delivery, reason).await?;
                }
                self.doubt(room, message, reason).await
            }
            ReceiptState::Failed => {
                let reason = r.reason.as_deref().unwrap_or("the hand-off failed");
                self.hold(room, message, reason).await
            }
        }
    }

    /// The lead's notice of the batch `delivery` to `target` in doubt, stored before the queue item
    /// goes, so a stop in between cannot lose it. For the lead it is the inbox's one notice of what
    /// is in doubt there, made or brought up to date as the inbox makes it just after the doubt
    /// commits ([`inbox::Mailbox::notify_in_doubt`]). For a lane it is the notice the lanes make
    /// after their fence, under the same identity, so it is made once; the lanes' own handling is
    /// made sure of first.
    async fn inbox_notice(
        &self,
        row: &QueueRow,
        target: &str,
        delivery: &str,
        reason: &str,
    ) -> Result<(), String> {
        let identity = inbox::in_doubt_identity(delivery);
        let (id, known_id) = (delivery.to_string(), identity.clone());
        let (rows, state, known) = self
            .store
            .read(move |r| {
                Ok((
                    r.inbox_rows_of(&id)?,
                    r.delivery_state(&id)?,
                    r.identity_known(inbox::LEAD, &known_id)?,
                ))
            })
            .await
            .map_err(|e| e.to_string())?;
        // Found in the file of the session now current (PATCH-01 rule 9): its target has it, and
        // nothing is to be released or resent.
        if state.as_deref() == Some("misdelivered") {
            return Ok(());
        }
        if target != inbox::LEAD {
            // A stop, or a caller that dropped what its flush found, may have left the lanes'
            // handling undone: the fence, then the lead told (the notice below, or for any other
            // batch the lanes' alert). Done already when the fence names the batch or its notice
            // exists (the lead may have released the fence since).
            let relayed = !rows.is_empty() && rows.iter().all(inbox::relayed);
            if !known {
                let (d, r) = (delivery.to_string(), reason.to_string());
                self.lanes.relay_doubt(target, d, rows.clone(), r).await;
            }
            // A batch that mixes relayed messages with other lane input is the lanes' to report:
            // `relay_doubt` above fences the lane and raises its "delivery in doubt" alert, which
            // has the lead read the lane and release it; a notice from here would only repeat it.
            if !relayed {
                return Ok(());
            }
        }
        let tool_answers = self.lead.tool_answers();
        if target == inbox::LEAD && !rows.is_empty() {
            return self
                .lead
                .notify_relay_doubt()
                .await
                .map_err(|e| format!("the in-doubt notice was not stored: {e}"));
        }
        let text = if rows.is_empty() {
            // Written, but the batch's records were not stored: only the tag names it.
            let mut text = format!(
                "[in-doubt delivery] The owner's message {} may or may not have reached {target} \
                 ({reason}). It is not resent; later messages from room {} still come on.",
                tag(self.name, &row.room, &row.message),
                row.room
            );
            if target == inbox::LEAD {
                text.push_str(inbox::no_reply(tool_answers));
            }
            text
        } else {
            inbox::lane_in_doubt_notice(target, &rows, reason)
        };
        let note = Message {
            sender: inbox::HUB_SENDER.into(),
            text,
            urgent: true,
            owner: false,
            identity: Some(identity),
            request_id: None,
        };
        self.lead
            .deliver(note)
            .await
            .map(drop)
            .map_err(|e| format!("the in-doubt notice was not stored: {e}"))
    }

    /// A hand-off still in doubt after the inbox's one resend (or one it could not resend) is given
    /// up, and the room goes on: its next messages are handed on as usual. Nothing is posted in the
    /// room; the lead hears of it once.
    async fn doubt(&self, room: &str, message: &str, reason: &str) -> Result<Step, String> {
        self.finish(room, message, Some("in_doubt")).await?;
        log::warn(
            "relay hand-off in doubt; not sent again",
            &[
                ("relay", &self.name),
                ("room", &room),
                ("message", &message),
                ("reason", &reason),
            ],
        );
        Ok(Step::Done)
    }

    /// The lead's one notice of an owner message in doubt that no inbox found in doubt, with the
    /// `text` it would have received, which is kept nowhere else.
    async fn tell_lead(
        &self,
        room: &str,
        message: &str,
        reason: &str,
        text: &str,
    ) -> Result<(), String> {
        let note = Message {
            sender: inbox::HUB_SENDER.into(),
            text: format!(
                "[in-doubt delivery] The owner's message {} may or may not have reached you \
                 ({reason}). It is not handed to you again as a request; later messages from room \
                 {room} still come to you.{} It read:\n{text}",
                tag(self.name, room, message),
                inbox::no_reply(self.lead.tool_answers())
            ),
            urgent: true,
            owner: false,
            identity: Some(inbox::in_doubt_identity(&self.request_id(room, message))),
            request_id: None,
        };
        self.lead
            .deliver(note)
            .await
            .map(drop)
            .map_err(|e| format!("the in-doubt notice was not stored: {e}"))
    }

    /// Holds the room after a failed hand-off and tells the owner once, in the room and as an
    /// urgent event (DESIGN 9.3).
    async fn hold(&self, room: &str, message: &str, reason: &str) -> Result<Step, String> {
        let why = format!("message {message}: {reason}");
        self.store
            .relay(RelayWrite::Doubt {
                relay: self.name.into(),
                room: room.into(),
                message: message.into(),
                state: "failed".into(),
                reason: Some(why.clone()),
            })
            .await
            .map_err(|e| e.to_string())?;
        log::warn(
            "relay room held",
            &[("relay", &self.name), ("room", &room), ("reason", &why)],
        );
        (self.events)(
            Emit::new(EventKind::RelayHeld, Severity::Warning, true, self.name)
                .with("relay", self.name)
                .with("room", room)
                .with("reason", &why),
        );
        let language = self.config.borrow().hub.language;
        let note = match language {
            crate::config::Language::Korean => format!(
                "이 메시지는 전달되지 않았습니다({reason}). 이 방은 보류 중입니다. `cataly status {}`에서 메시지 전달을 포기하고 보류를 해제할 수 있는지 확인하세요.",
                self.name
            ),
            crate::config::Language::English => format!(
                "This message was not handed on ({reason}). This room is held. Run `cataly status {}` \
                 to see whether you can give up this message and release the room.",
                self.name
            ),
        };
        let nonce = self.relay.nonce(room, message, 9_999);
        if let PartOutcome::Rejected(e) | PartOutcome::Closed(e) | PartOutcome::Uncertain(e) =
            self.relay.post(room, Some(message), &note, &nonce).await
        {
            log::warn("hold notice not posted", &[("error", &e)]);
        }
        Ok(Step::Held(why))
    }

    /// The room and message of the newest request whose answer is still being written, for typing.
    pub(crate) async fn typing_room(&self) -> Option<(String, String)> {
        let name = self.name;
        let open = self.store.read(move |r| r.answers_open(name)).await.ok()?;
        open.into_iter()
            .rev()
            .find(|h| h.answer == "waiting")
            .map(|h| (h.room, h.message))
    }

    /// Reads finished answers from the session files of those who answer this relay's requests
    /// (Cataly, and on Discord each work session a category hands its messages to,
    /// [`Answerer`]) and stores them for posting. Only the lead's later turns are posted as
    /// continuations. Returns the restart results owed to be posted after them.
    /// `turn_over` is true when the lead's last turn ended and nothing started since,
    /// which the idle readback may not show yet. The first call of a run adds the done
    /// marks that a stop left owed on answers posted within the owed window.
    async fn store_answers(
        self: &Arc<Self>,
        turn_over: bool,
    ) -> Result<Option<Vec<HandoffRow>>, String> {
        let name = self.name;
        if !self.swept.load(Ordering::Acquire) {
            let since = now_ms() - OWED_WINDOW_MS;
            let owed = self
                .store
                .read(move |r| r.done_owed(name, since))
                .await
                .map_err(|e| e.to_string())?;
            for h in owed {
                self.mark_done(&h.room, &h.message);
            }
            self.swept.store(true, Ordering::Release);
        }
        let (open, newest, restart_results) = self
            .store
            .read(move |r| {
                let mut open = r.answers_open(name)?;
                if name == crate::relay::discord::intake::NAME {
                    open.extend(r.work_answers_open(name)?);
                }
                Ok((
                    open,
                    r.answer_newest(name, inbox::LEAD)?,
                    r.restart_results_pending(name)?,
                ))
            })
            .await
            .map_err(|e| e.to_string())?;
        let mut newest = newest.filter(|h| self.later().ended.as_deref() != Some(&h.request_id));
        let mut waiting: HashMap<&str, Vec<&HandoffRow>> = HashMap::new();
        let mut post = !restart_results.is_empty();
        for h in &open {
            if h.answer == "posting" {
                post = true;
            } else {
                // A tag in the transcript can confirm a hand-off before the receipt does.
                waiting.entry(&h.target).or_default().push(h);
            }
        }
        if newest.is_some() {
            waiting.entry(inbox::LEAD).or_default();
        }
        self.reply_offsets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|key, _| waiting.contains_key(key.as_str()));
        // Lookups are kept while their request's answer is open.
        self.lookups
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(room, m), _| open.iter().any(|h| h.room == *room && h.message == *m));
        for (target, requests) in waiting {
            let Some(answerer) = self.answerer(target, turn_over).await? else {
                continue;
            };
            let later = if target == inbox::LEAD {
                newest.take()
            } else {
                None
            };
            post |= self.store_answers_of(&answerer, &requests, later).await?;
        }
        Ok(post.then_some(restart_results))
    }

    /// Don't consult a session at all for an empty round or a stored post.
    async fn answerer(&self, target: &str, turn_over: bool) -> Result<Option<Answerer>, String> {
        let lead = target == inbox::LEAD;
        let (snap, saved) = if lead {
            (self.lead.snapshot(), None)
        } else {
            let Some(rec) = self.lanes.answering(target).await? else {
                return Ok(None);
            };
            (self.lanes.snapshot(target), rec.session_file)
        };
        Ok(Some(Answerer {
            target: target.into(),
            file: snap
                .as_ref()
                .and_then(|s| s.session_file.clone())
                .or(saved)
                .map(PathBuf::from),
            settled: (lead && turn_over) || snap.as_ref().is_none_or(|s| s.status == Status::Idle),
            in_turn: snap.as_ref().is_some_and(|s| s.in_turn()),
            tracked_ends: !lead || snap.as_ref().is_some_and(|s| s.runtime == "headless"),
        }))
    }

    /// Whether this journal may have added parts to the outbox.
    async fn store_answers_of(
        self: &Arc<Self>,
        answerer: &Answerer,
        waiting: &[&HandoffRow],
        newest: Option<HandoffRow>,
    ) -> Result<bool, String> {
        let Some(file) = answerer.file.clone() else {
            if answerer.target != inbox::LEAD {
                for h in waiting {
                    self.settle_reply(h, Reply::NotFound, None).await?;
                }
            }
            return Ok(false);
        };
        let metadata = std::fs::metadata(&file).ok();
        let worked = last_work(answerer.in_turn, answerer.settled, metadata.as_ref());
        // The newest answered request's later turns: read again only when something changed.
        let length = metadata.map(|m| m.len());
        let settled = answerer.settled;
        let later = newest.filter(|h| {
            let seen = &self.later().read;
            !matches!((seen, length), (Some((m, f, l, s)), Some(length))
                if *m == h.request_id && *f == file && *l == length && *s == settled)
        });
        if waiting.is_empty() && later.is_none() {
            return Ok(false);
        }
        let tags = waiting
            .iter()
            .copied()
            .chain(later.as_ref())
            .map(|h| tag(self.name, &h.room, &h.message))
            .collect();
        let changes = self.store.boundary_changes();
        let bounds = self.answer_bounds(&file, answerer.tracked_ends).await?;
        let reading = Instant::now();
        let read = transcript::read_replies(
            file.clone(),
            tags,
            self.prefix(),
            settled,
            self.offsets_of(&answerer.target),
            bounds.clone(),
        )
        .await;
        self.answer_latency.read.record(reading.elapsed());
        // One unreadable work journal must not hold the other rooms' durable outboxes.
        let mut replies = match read {
            Ok(replies) => replies,
            Err(e) if answerer.target != inbox::LEAD => {
                log::warn(
                    "work replies not read",
                    &[("work", &answerer.target), ("error", &e)],
                );
                return Ok(false);
            }
            Err(e) => return Err(e.to_string()),
        };
        // A boundary may have been committed while reading entries from the next turn. Let
        // the next round read them together before it stores an answer.
        if changes() && self.answer_bounds(&file, answerer.tracked_ends).await? != bounds {
            return Ok(false);
        }
        if answerer.target == inbox::LEAD {
            self.archived_replies(
                &file,
                waiting
                    .iter()
                    .map(|h| (*h).clone())
                    .chain(later.iter().cloned())
                    .collect(),
                &mut replies,
            )
            .await?;
        }
        let post = replies.iter().any(|r| matches!(r, Reply::Answer { .. }));
        let later_reply = later.as_ref().and_then(|_| replies.pop());
        for (h, reply) in waiting.iter().zip(replies) {
            self.settle_reply(h, reply, worked).await?;
        }
        if let (Some(h), Some(reply)) = (later, later_reply) {
            self.later_turns(&h, reply).await?;
            if let Some(length) = length {
                self.later().read = Some((h.request_id, file, length, settled));
            }
        }
        Ok(post)
    }

    /// The persisted process and turn boundaries in `file` ([`transcript::replies`]).
    async fn answer_bounds(
        &self,
        file: &std::path::Path,
        tracked_ends: bool,
    ) -> Result<crate::store::lead::AnswerBounds, String> {
        let file = file.display().to_string();
        let mut bounds = self
            .store
            .answer_bounds(file)
            .await
            .map_err(|e| e.to_string())?;
        bounds.untracked_ends = !tracked_ends;
        Ok(bounds)
    }

    /// A rollover can bind the successor before a relay reads the previous turn's final answer.
    /// Look up that request's recorded delivery rather than searching unrelated conversations.
    async fn archived_replies(
        &self,
        current: &std::path::Path,
        rows: Vec<HandoffRow>,
        replies: &mut [Reply],
    ) -> Result<(), String> {
        if !replies
            .iter()
            .any(|r| matches!(r, Reply::NotFound | Reply::Pending))
        {
            return Ok(());
        }
        let (name, since) = (self.name, now_ms() - OWED_WINDOW_MS);
        let files = self
            .store
            .read(move |r| r.retired_answer_files(name, since))
            .await
            .map_err(|e| e.to_string())?;
        let mut groups: HashMap<&str, Vec<_>> = HashMap::new();
        for (row, reply) in rows
            .into_iter()
            .zip(replies)
            .filter(|(_, r)| matches!(r, Reply::NotFound | Reply::Pending))
        {
            if let Some(file) = files
                .get(&row.request_id)
                .filter(|file| std::path::Path::new(file) != current)
            {
                groups
                    .entry(file)
                    .or_default()
                    .push((tag(self.name, &row.room, &row.message), reply));
            }
        }
        for (file, group) in groups {
            let tags = group.iter().map(|(key, _)| key.clone()).collect();
            let tracked_ends = self
                .lead
                .snapshot()
                .is_some_and(|s| s.runtime == "headless");
            let bounds = self
                .answer_bounds(std::path::Path::new(file), tracked_ends)
                .await?;
            let offsets = Arc::new(Mutex::new(transcript::ReplyOffsets::default()));
            let archived = transcript::read_replies(
                file.into(),
                tags,
                self.prefix(),
                true,
                offsets.clone(),
                bounds,
            )
            .await;
            match archived {
                Ok(archived) => {
                    for ((key, reply), mut found) in group.into_iter().zip(archived) {
                        if matches!(found, Reply::Joined) {
                            let from = offsets.lock().unwrap_or_else(PoisonError::into_inner);
                            let into = self.offsets_of(inbox::LEAD);
                            let mut into = into.lock().unwrap_or_else(PoisonError::into_inner);
                            into.copy_joined(&from, &key);
                        }
                        if let Reply::Answer { open, .. } = &mut found {
                            *open = false;
                        }
                        if !matches!(found, Reply::NotFound | Reply::Pending) {
                            *reply = found;
                        }
                    }
                }
                Err(error) => log::warn(
                    "archived lead answer could not be read",
                    &[("error", &error)],
                ),
            }
        }
        Ok(())
    }

    /// The answers open now, the sources of `restart_results`, and the delivery state kept only for
    /// sources still being posted: what [`Core::post_answers`] posts.
    async fn posting(
        &self,
        restart_results: &[HandoffRow],
    ) -> Result<(Vec<HandoffRow>, Vec<String>), String> {
        let name = self.name;
        let posting = self
            .store
            .read(move |r| r.answers_posting(name))
            .await
            .map_err(|e| e.to_string())?;
        let restart_sources: Vec<String> = restart_results
            .iter()
            .map(|h| format!("{}{RESTART_RESULT_SUFFIX}", h.message))
            .collect();
        let still = posting
            .iter()
            .map(|h| (&h.room, &h.message))
            .chain(
                restart_results
                    .iter()
                    .zip(&restart_sources)
                    .map(|(h, source)| (&h.room, source)),
            )
            .collect();
        keep_only(&mut self.deliveries(), &still);
        Ok((posting, restart_sources))
    }

    async fn handoff(&self, room: &str, message: &str) -> Result<Option<HandoffRow>, String> {
        let (name, room, message) = (self.name, room.to_string(), message.to_string());
        self.store
            .read(move |r| r.handoff(name, &room, &message))
            .await
            .map_err(|e| e.to_string())
    }

    /// Whether the request `message` in `room` has a dispatched restart follow-up.
    async fn restart_result_allowed(&self, room: &str, message: &str) -> Result<bool, String> {
        let (name, room, message) = (self.name, room.to_string(), message.to_string());
        self.store
            .read(move |r| r.restart_result_allowed(name, &room, &message))
            .await
            .map_err(|e| e.to_string())
    }

    /// Tool and automatic answers use the same outbox entry, nonces and history key.
    async fn store_first_answer(
        &self,
        h: &HandoffRow,
        parts: Vec<super::text::SplitPart>,
        text: &str,
        to: Option<&str>,
        files: Option<String>,
    ) -> Result<(), String> {
        let parts = parts
            .into_iter()
            .enumerate()
            .map(|(i, p)| {
                (
                    self.relay.nonce(&h.room, &h.message, i),
                    p.text,
                    p.newline_after,
                )
            })
            .collect();
        let stored = Instant::now();
        self.store
            .relay(RelayWrite::Outbox {
                // Recall stores only owner and lead roles. Keep the work session's
                // attribution in its masked reply, in the same transaction as the parts.
                recall: if h.target == inbox::LEAD {
                    self.recall(format!("{}:answer", h.message), text)
                } else {
                    self.recall(
                        format!("{}:answer", h.message),
                        &format!("[work {}] {text}", h.target),
                    )
                },
                relay: self.name.into(),
                room: h.room.clone(),
                source: h.message.clone(),
                parts,
                to: to.map(str::to_string),
                files,
            })
            .await
            .map_err(|e| e.to_string())?;
        self.deliveries()
            .entry((h.room.clone(), h.message.clone()))
            .or_default()
            .stored = Some(stored);
        Ok(())
    }

    /// What came of the first answer to `posting`, `count` parts, once they were tried.
    async fn first_answer_outcome(
        &self,
        posting: &HandoffRow,
        count: usize,
        moved: bool,
    ) -> Result<String, String> {
        let tag = tag(self.name, &posting.room, &posting.message);
        let now = self.handoff(&posting.room, &posting.message).await?;
        match now.map(|h| h.answer).as_deref() {
            Some("posted") if moved => Ok(format!("answer to {tag} posted ({count} part(s))")),
            Some("posted") => Ok(format!(
                "answer to {tag} posted as its reply ({count} part(s))"
            )),
            Some("dropped") => Err(format!("{tag} was deleted: nothing more posted")),
            Some("abandoned") => Err(format!(
                "answer to {tag} may not have been posted (uncertain): check before repeating it"
            )),
            _ if unresolved(&self.parts_of(&posting.room, &posting.message).await?) => {
                Err(format!(
                    "answer to {tag} is uncertain in part: check the room; only parts never tried are retried by themselves"
                ))
            }
            _ if self
                .lookup(&posting.room, &posting.message)
                .lock()
                .await
                .waiting =>
            {
                Ok(format!(
                    "answer to {tag} stored ({count} part(s)); it goes into the thread the work session being opened makes from it, after its kickoff, once that open is done: do not repeat it"
                ))
            }
            _ => Ok(format!(
                "answer to {tag} stored ({count} part(s)); posting failed for now and is retried by itself: do not repeat it"
            )),
        }
    }

    /// Occurrences are independent follow-ups, not progress on the original request.
    /// Keep their audience and existing final keys, with a distinct digest for progress.
    async fn follow_up_suffix(
        &self,
        h: &HandoffRow,
        answer: &LeadAnswer,
        text: &str,
        files: Option<&str>,
    ) -> Result<String, String> {
        if answer.restart_result {
            return Ok(RESTART_RESULT_SUFFIX.to_string());
        }
        let said = match answer.occurrence.as_deref() {
            Some(id) if answer.progress => format!("\u{0}occurrence-progress\u{0}{id}"),
            Some(id) => format!("\u{0}occurrence\u{0}{id}"),
            None => format!("{text}{}", files.unwrap_or_default()),
        };
        let digest = ring::digest::digest(&ring::digest::SHA256, said.as_bytes());
        let hash = crate::sys::hex(digest.as_ref().get(..6).unwrap_or_default());
        let audience = match answer.occurrence.as_deref() {
            Some(id) if id.starts_with("promise:") => PROMISE_OUTBOX,
            Some(_) => "~",
            None if answer.progress => PROGRESS_SUFFIX,
            None if h.answer == "abandoned" => FINAL_SUFFIX,
            None => {
                // Once posted, a replacement is still the same answer on a retry.
                let replacement = format!("{}{FINAL_SUFFIX}{hash}", h.message);
                if self.parts_of(&h.room, &replacement).await?.is_empty() {
                    "~"
                } else {
                    FINAL_SUFFIX
                }
            }
        };
        Ok(format!("{audience}{hash}"))
    }

    /// A later answer stored as its own outbox entry (the request's message and a digest of its
    /// text) for the room the answer went to, unless it was stored already: the same text again
    /// posts only what is missing, also after a restart. With an `occurrence` (a timer's) the
    /// entry is that occurrence's, whatever the text: another occurrence is another follow-up, the
    /// same one a repeat.
    async fn store_follow_up(
        &self,
        h: HandoffRow,
        first: &[PartRow],
        parts: &[super::text::SplitPart],
        text: &str,
        answer: &LeadAnswer,
        files: Option<String>,
    ) -> Result<FollowUp, String> {
        let tag = tag(self.name, &h.room, &h.message);
        let suffix = self
            .follow_up_suffix(&h, answer, text, files.as_deref())
            .await?;
        let source = format!("{}{suffix}", h.message);
        let stored = self.parts_of(&h.room, &source).await?;
        if answer.occurrence.is_none() && !answer.restart_result {
            if answer.progress
                && h.answer == "posted"
                && (stored.is_empty() || stored.iter().any(|p| p.state != "confirmed"))
            {
                return Err(format!("the final answer to {tag} is already posted"));
            }
            if h.answer == "abandoned" && stored.is_empty() {
                let (name, room, message) = (self.name, h.room.clone(), h.message.clone());
                if self
                    .store
                    .read(move |r| r.replacement_pending(name, &room, &message))
                    .await
                    .map_err(|e| e.to_string())?
                {
                    return Err(format!("the final answer to {tag} is still being posted"));
                }
            }
        }
        let named = self.named_answer_room(answer);
        let dest = match (last_tried(&stored), named) {
            (Some(part), named) => {
                // The same follow-up again goes only where it went.
                let went = placed(part, &h.room).map(str::to_string);
                if let Some(named) = named {
                    same_room(&tag, named, went.as_deref().unwrap_or(&h.room))?;
                }
                went
            }
            // A room named now goes first, the request's own room included.
            (None, Some(named)) => (named != h.room).then(|| named.to_string()),
            (None, None) => self.answer_went(&h, first).await.map_err(|why| {
                format!("where the answer to {tag} went cannot be read now ({why}): try again, or name the room")
            })?,
        };
        if stored.is_empty() {
            let parts = parts
                .iter()
                .enumerate()
                .map(|(i, p)| {
                    (
                        self.relay.nonce(&h.room, &source, i),
                        p.text.clone(),
                        p.newline_after,
                    )
                })
                .collect();
            self.store
                .relay(RelayWrite::Outbox {
                    recall: self.recall(format!("{}:answer{suffix}", h.message), text),
                    relay: self.name.into(),
                    room: h.room.clone(),
                    source: source.clone(),
                    parts,
                    // Stored with its room, the request's own included: a follow-up never looks
                    // the answer room up again.
                    to: Some(dest.unwrap_or_else(|| h.room.clone())),
                    files,
                })
                .await
                .map_err(|e| e.to_string())?;
        } else if stored.iter().all(|p| p.state == "confirmed") {
            return Ok(FollowUp::Posted(format!(
                "this follow-up to {tag} is already posted: nothing posted again"
            )));
        } else if stored.iter().any(|p| p.state == "dropped") {
            return Err(unsure(&tag));
        }
        let posting = HandoffRow {
            answer: "posting".into(),
            ..h
        };
        Ok(FollowUp::Stored(posting, source))
    }

    /// Repeating a Slack request's channel in `room` is not a destination override. The answer
    /// still belongs to the request's thread; an actual override was rejected at intake.
    fn named_answer_room<'a>(&self, answer: &'a LeadAnswer) -> Option<&'a str> {
        answer.to.as_deref().filter(|_| self.name != "slack")
    }

    /// A replacement final settles with its last confirmation, including on a later retry.
    async fn follow_up_outcome(
        &self,
        posting: &HandoffRow,
        source: &str,
    ) -> Result<String, String> {
        let tag = tag(self.name, &posting.room, &posting.message);
        let now = self.parts_of(&posting.room, source).await?;
        if now.is_empty() {
            return Err(format!(
                "the follow-up to {tag} was no longer pending when it was stored"
            ));
        }
        let out = now.iter().filter(|p| p.state == "confirmed").count();
        if out == now.len() {
            Ok(format!("follow-up to {tag} posted ({out} part(s))"))
        } else if now.iter().any(|p| p.state == "dropped") {
            Err(unsure(&tag))
        } else {
            Err(format!(
                "follow-up to {tag}: {out} of {} part(s) posted; repeating the same text with no room posts only what is missing",
                now.len()
            ))
        }
    }

    /// The room the answer to `h` went to, from its stored parts: the room its last confirmed part
    /// was posted in (`None` for the request's room); with no part out, the room its parts were
    /// last tried in or are stored for; with none, where an answer would go now.
    async fn answer_went(
        &self,
        h: &HandoffRow,
        first: &[PartRow],
    ) -> Result<Option<String>, String> {
        let saved = first
            .iter()
            .rev()
            .find(|p| p.state == "confirmed")
            .or_else(|| first.iter().rev().find(|p| p.destination.is_some()));
        match saved {
            Some(part) => Ok(placed(part, &h.room).map(str::to_string)),
            None => self.answer_room(&h.room, &h.message).await,
        }
    }

    /// A joined request waits for the final post, not merely a transcript entry. A missing
    /// or abandoned target without a pending final leaves the earlier request unanswered.
    async fn settle_joined(self: &Arc<Self>, h: &HandoffRow) -> Result<bool, String> {
        let key = tag(self.name, &h.room, &h.message);
        let target = {
            let offsets = self.offsets_of(&h.target);
            let guard = offsets.lock().unwrap_or_else(PoisonError::into_inner);
            guard.joined_target(&key).map(str::to_string)
        };
        let prefix = self.prefix();
        let Some((room, message)) = target
            .as_deref()
            .and_then(|tag| tag.strip_prefix(prefix.as_str()))
            .and_then(|tag| tag.strip_suffix(']'))
            .and_then(|tag| tag.split_once('/'))
        else {
            return Ok(false);
        };
        let (name, target) = (self.name, h.target.clone());
        let (room, message) = (room.to_string(), message.to_string());
        let status = self
            .store
            .read(move |r| r.joined_answer(name, &room, &message, &target))
            .await
            .map_err(|e| e.to_string())?;
        if status == Some(true) {
            self.store
                .relay(RelayWrite::Answer {
                    relay: self.name.into(),
                    room: h.room.clone(),
                    message: h.message.clone(),
                    answer: "posted".into(),
                })
                .await
                .map_err(|e| e.to_string())?;
            self.mark_done(&h.room, &h.message);
        }
        Ok(status.is_some())
    }

    /// Stores what one read found for `h`, a request to the lead. With no answer it stops waiting
    /// only once both its hand-off and the lead's last work (`worked`) are older than the owed
    /// window: while a turn runs, an unfinished turn (`Pending`) and a request still queued behind
    /// it (`NotFound`) keep waiting, and a request queued behind it keeps the window after the turn
    /// ends to reach the transcript (DISC-OUT req. 21-22). A request a later one joined in its turn
    /// is answered by that turn's final message, posted as the later one's reply: it is settled as
    /// posted with its done mark, so nothing reminds the lead of it.
    async fn settle_reply(
        self: &Arc<Self>,
        h: &HandoffRow,
        reply: Reply,
        worked: Option<i64>,
    ) -> Result<(), String> {
        match reply {
            Reply::Answer { text, more, .. } => match self.relay.parts(&secrets::mask(&text)) {
                Ok(parts) => {
                    self.store_first_answer(h, parts, &text, None, None).await?;
                    if h.target == inbox::LEAD {
                        self.store_later(h, &more).await?;
                    }
                }
                Err(why) => {
                    log::warn(
                        "answer not posted",
                        &[("message", &h.message), ("reason", &why)],
                    );
                    self.store
                        .relay(RelayWrite::Answer {
                            relay: self.name.into(),
                            room: h.room.clone(),
                            message: h.message.clone(),
                            answer: "abandoned".into(),
                        })
                        .await
                        .map_err(|e| e.to_string())?;
                }
            },
            Reply::Joined if self.settle_joined(h).await? => {}
            // With the lead idle that long, `Pending` is a turn that ended without an answer and
            // `NotFound` a request that never reached this transcript (another session file, or
            // outside the part read): neither waits on work still running. A request handed for an
            // `answer` call (21a) takes no turn text, also when the lead now runs with "final".
            // A cut ends that turn immediately, not a commitment the lead already reported.
            Reply::Cut | Reply::Joined | Reply::NotFound | Reply::Pending | Reply::Tool => {
                let expired = if matches!(reply, Reply::Cut) {
                    true
                } else if h.target != inbox::LEAD && matches!(reply, Reply::NotFound) {
                    now_ms() - h.created_ms > DESK_WAIT_MS
                } else {
                    let since = worked.map_or(h.created_ms, |w| w.max(h.created_ms));
                    now_ms() - since > OWED_WINDOW_MS
                };
                if !expired {
                    return Ok(());
                }
                if h.target == inbox::LEAD {
                    let (name, room, message) = (self.name, h.room.clone(), h.message.clone());
                    if self
                        .store
                        .read(move |r| r.has_progress(name, &room, &message))
                        .await
                        .map_err(|e| e.to_string())?
                    {
                        return Ok(());
                    }
                }
                self.store
                    .relay(RelayWrite::Answer {
                        relay: self.name.into(),
                        room: h.room.clone(),
                        message: h.message.clone(),
                        answer: "abandoned".into(),
                    })
                    .await
                    .map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    }

    fn later(&self) -> MutexGuard<'_, LaterTurns> {
        self.later.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The request positions kept for the answerer `target`.
    fn offsets_of(&self, target: &str) -> Arc<Mutex<transcript::ReplyOffsets>> {
        let mut offsets = self
            .reply_offsets
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        Arc::clone(offsets.entry(target.to_string()).or_default())
    }

    /// Follows the newest answered request: its later turns not stored yet are stored, until an
    /// input ends them or the request leaves the session file. A turn still running after the
    /// answer (`Pending`: its final message not written yet) ends nothing.
    async fn later_turns(&self, h: &HandoffRow, reply: Reply) -> Result<(), String> {
        let ended = match reply {
            Reply::Answer { more, open, .. } => {
                self.store_later(h, &more).await?;
                !open
            }
            Reply::Pending => false,
            // A request handed for an `answer` call (21a) has no later turns to post.
            Reply::NotFound | Reply::Joined | Reply::Tool | Reply::Cut => true,
        };
        if ended {
            self.later().ended = Some(h.request_id.clone());
        }
        Ok(())
    }

    /// Stores the final text of each later turn of `h` (DISC-OUT req. 21) not stored yet, as its
    /// own parts after those already stored: posted after the answer where it went, never as the
    /// reply, settling nothing. A turn the outgoing checks refuse is skipped.
    async fn store_later(&self, h: &HandoffRow, more: &[String]) -> Result<(), String> {
        if more.is_empty() {
            return Ok(());
        }
        let stored = self.parts_of(&h.room, &h.message).await?;
        let (Some(last), Some(done)) = (stored.last(), stored.iter().map(|p| p.turn).max()) else {
            return Ok(());
        };
        let mut start = last.idx + 1;
        let done = usize::try_from(done).unwrap_or(usize::MAX);
        for (turn, text) in (1..).zip(more).skip(done) {
            let split = match self.relay.parts(&secrets::mask(text)) {
                Ok(split) => split,
                Err(why) => {
                    let mut later = self.later();
                    if !matches!(&later.refused, Some((m, t)) if *m == h.request_id && *t == turn) {
                        log::warn(
                            "later turn not posted",
                            &[("message", &h.message), ("turn", &turn), ("reason", &why)],
                        );
                        later.refused = Some((h.request_id.clone(), turn));
                    }
                    continue;
                }
            };
            let parts = (start..)
                .zip(split)
                .map(|(idx, p)| {
                    let idx = usize::try_from(idx).unwrap_or(usize::MAX);
                    (
                        self.relay.nonce(&h.room, &h.message, idx),
                        p.text,
                        p.newline_after,
                    )
                })
                .collect::<Vec<_>>();
            let count = i64::try_from(parts.len()).unwrap_or(i64::MAX);
            self.store
                .relay(RelayWrite::Continue {
                    recall: self.recall(format!("{}:answer:{turn}", h.message), text),
                    relay: self.name.into(),
                    room: h.room.clone(),
                    source: h.message.clone(),
                    turn: i64::try_from(turn).unwrap_or(i64::MAX),
                    start,
                    parts,
                })
                .await
                .map_err(|e| e.to_string())?;
            start = start.saturating_add(count);
        }
        Ok(())
    }

    /// Where the parts of `source` (the answer to `h`, or a follow-up) go: resume from the last
    /// attempted or confirmed destination, never a fresh lookup after a post. Parts stored for
    /// another room go there (DISC-OUT req. 21a).
    async fn target(&self, h: &HandoffRow, parts: &[PartRow]) -> Result<Target, String> {
        // Local receipts and work replies stay in their admitted room.
        if h.target != inbox::LEAD {
            return Ok(Target::default());
        }
        let saved = last_tried(parts).and_then(|part| part.destination.as_deref());
        let room = match saved {
            Some(room) => (room != h.room).then(|| room.to_string()),
            None => self.answer_room(&h.room, &h.message).await?,
        };
        // A pending part pinned to the channel after a confirmed thread part is the first moved
        // reply. The note was attempted before its destination was committed.
        let moved_from = if room.is_none() {
            parts
                .iter()
                .rev()
                .find(|part| part.state == "confirmed")
                .and_then(|part| part.destination.as_ref())
                .filter(|previous| previous.as_str() != h.room)
                .cloned()
        } else {
            None
        };
        let target = Target {
            room,
            noted: moved_from.is_some(),
            moved_from,
        };
        if let Some(room) = &target.room {
            log::info(
                "the answer goes to the room bound to its request",
                &[("message", &h.message), ("room", room)],
            );
        }
        Ok(target)
    }

    async fn parts_of(&self, room: &str, source: &str) -> Result<Vec<PartRow>, String> {
        let (name, room, source) = (self.name, room.to_string(), source.to_string());
        self.store
            .read(move |r| r.parts(name, &room, &source))
            .await
            .map_err(|e| e.to_string())
    }

    fn lookup(&self, room: &str, source: &str) -> Lookup {
        Arc::clone(
            self.lookups
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry((room.to_string(), source.to_string()))
                .or_default(),
        )
    }

    /// The answer room of a new answer to `source` in `room`; typing and posting share it, so they
    /// agree. A found room (or none) is kept for the request. A failed lookup is `Err` and is
    /// tried again on a later call, until [`LOOKUP_TRIES`] lookups failed: then the answer stays
    /// in `room`.
    ///
    /// When Cataly takes work threads (`[cataly] work_threads = "cataly"`) it speaks for the work
    /// there, so the thread a work session made from the request takes the answer like any thread
    /// started from it ([`Self::made_room`]), also over a lookup kept from before it was made.
    pub(crate) async fn answer_room(
        &self,
        room: &str,
        source: &str,
    ) -> Result<Option<String>, String> {
        let lookup = self.lookup(room, source);
        let mut state = lookup.lock().await;
        state.waiting = false;
        let cataly_threads = self.lanes.cataly_takes(self.discord_room(room)).await;
        if cataly_threads && let Some(thread) = self.made_room(&mut state, room, source).await? {
            return Ok(Some(thread));
        }
        let looked = !state.settled;
        if looked {
            let looking = Instant::now();
            let found = self.relay.answer_room(room, source).await;
            self.answer_latency.room.record(looking.elapsed());
            match found {
                Ok(found) => {
                    state.settled = true;
                    state.room = found;
                }
                Err(why) => {
                    state.failed += 1;
                    if state.failed < LOOKUP_TRIES {
                        log::warn(
                            "answer room lookup failed; looking again on a later round",
                            &[("message", &source), ("reason", &why)],
                        );
                        return Err(why);
                    }
                    log::warn(
                        "answer room lookup failed again; the answer is a reply in the request's room",
                        &[
                            ("message", &source),
                            ("tries", &state.failed),
                            ("reason", &why),
                        ],
                    );
                    state.settled = true;
                }
            }
        }
        if cataly_threads {
            // An open that began while the lookup ran: its thread, or the wait for its kickoff.
            if looked && let Some(thread) = self.made_room(&mut state, room, source).await? {
                return Ok(Some(thread));
            }
        } else if let Some(thread) = &state.room
            && self
                .lanes
                .claims_thread(self.name, thread, room, source)
                .await
        {
            // Typing, or the answer while lane.open creates the thread, can find the thread before
            // the lane's record claims it. The kickoff stays first there and the lead's pointer
            // stays visible in the channel.
            state.room = None;
        }
        Ok(state.room.clone())
    }

    /// With Cataly taking work threads: the thread a work session made from the request `source`
    /// in `room` and started from it, kept for the request (`Some`). While the open making it
    /// runs and has its kickoff still to post there (or the thread is not made yet), the answer
    /// waits: `Err`, which counts as no failed lookup. Anything else is left to the lookup (`None`):
    /// no such thread, or one made beside the request (a forum post, a thread beside a thread's
    /// message), which never takes the answer.
    async fn made_room(
        &self,
        state: &mut LookupState,
        room: &str,
        source: &str,
    ) -> Result<Option<String>, String> {
        match self.lanes.made_thread(self.name, room, source).await {
            MadeThread::Opening(thread)
                if thread
                    .as_deref()
                    .is_none_or(|t| self.relay.started_from(t, source)) =>
            {
                state.waiting = true;
                Err(
                    "the work session making its thread from the request is still being opened"
                        .into(),
                )
            }
            MadeThread::Made(thread) if self.relay.started_from(&thread, source) => {
                state.settled = true;
                state.room = Some(thread.clone());
                Ok(Some(thread))
            }
            MadeThread::Opening(_) | MadeThread::Made(_) | MadeThread::None => Ok(None),
        }
    }

    /// Where the answer to `source` in `room` goes when that was looked up already (the room bound
    /// to it, else `room`); `None` while it is not (or a lookup runs).
    pub(crate) fn known_answer_room(&self, room: &str, source: &str) -> Option<String> {
        let lookup = self.lookup(room, source);
        let state = lookup.try_lock().ok()?;
        state
            .settled
            .then(|| state.room.clone().unwrap_or_else(|| room.to_string()))
    }

    fn deliveries(&self) -> MutexGuard<'_, HashMap<Key, Delivery>> {
        self.deliveries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Stores the confirmation of one part.
    async fn record_posted_part(
        &self,
        h: &HandoffRow,
        source: &str,
        part: &PartRow,
        remote: String,
        linked: bool,
    ) -> Result<(), String> {
        self.store
            .relay(RelayWrite::PartDone {
                relay: self.name.into(),
                room: h.room.clone(),
                source: source.into(),
                idx: part.idx,
                remote,
                linked,
            })
            .await
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    /// Posts the note pointing back to the room the rest of the answer to `h` moved from
    /// ([`Relay::moved_note`]): its own message with its own nonce, tried once per delivery and
    /// never in the place of a part, so no part's text changes and a failed note holds nothing up.
    async fn post_moved_note(&self, h: &HandoffRow, source: &str, target: &mut Target) {
        target.noted = true;
        let Some(note) = target
            .moved_from
            .as_deref()
            .and_then(|from| self.relay.moved_note(from))
        else {
            return;
        };
        let nonce = self.relay.nonce(&h.room, &format!("{source}~moved"), 0);
        let outcome = self.relay.post(&h.room, None, &note, &nonce).await;
        if !matches!(outcome, PartOutcome::Posted { .. }) {
            log::warn(
                "note on the moved answer not posted; the rest goes on",
                &[
                    ("message", &h.message),
                    ("outcome", &format!("{outcome:?}")),
                ],
            );
        }
    }

    async fn promise_notices(&self) {
        while !*self.stop.borrow() {
            if let Err(error) = self.post_promise_notices().await {
                log::warn(
                    "promise notices not read",
                    &[("relay", &self.name), ("error", &error)],
                );
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    async fn post_promise_notices(&self) -> Result<(), crate::store::StoreError> {
        let relay = self.name;
        let notices = self
            .store
            .read(move |r| r.promise_notices(relay, 16))
            .await?;
        for notice in notices {
            let _try = self.tries.read().await;
            if *self.stop.borrow() {
                break;
            }
            // Claim durably before sending. Slack and Telegram cannot safely retry an
            // ambiguous send, so no relay replays the notice after a failed or lost attempt.
            let claim = self
                .store
                .relay(RelayWrite::TakePromiseNotice {
                    relay: relay.into(),
                    id: notice.id,
                })
                .await?;
            if claim != RelayDone::PromiseNoticeTaken(true) {
                continue;
            }
            let nonce = self.relay.nonce(
                &notice.destination,
                &format!("promise-registration/{}", notice.id),
                0,
            );
            let outcome = self
                .relay
                .post(&notice.destination, None, &notice.text, &nonce)
                .await;
            if !matches!(outcome, PartOutcome::Posted { .. }) {
                log::warn(
                    "promise registration notice not posted",
                    &[("relay", &relay), ("receipt", &notice.id)],
                );
            }
        }
        Ok(())
    }

    /// A follow-up has no hand-off of its own; end its parts so neither a handling round nor a
    /// repeated call can replay them. An answer keeps only its never-tried parts pending.
    async fn record_uncertain_answer(
        &self,
        h: &HandoffRow,
        source: &str,
        part: &PartRow,
        why: &str,
    ) -> Result<(), String> {
        log::warn(
            "answer part uncertain; not posted again",
            &[
                ("relay", &self.name),
                ("message", &h.message),
                ("part", &part.idx),
                ("reason", &why),
            ],
        );
        if source != h.message {
            return self.drop_answer(&h.room, source).await;
        }
        self.store
            .relay(RelayWrite::Answer {
                relay: self.name.into(),
                room: h.room.clone(),
                message: source.to_string(),
                answer: "abandoned".into(),
            })
            .await
            .map(drop)
            .map_err(|e| e.to_string())
    }

    async fn drop_answer(&self, room: &str, source: &str) -> Result<(), String> {
        self.store
            .relay(RelayWrite::Answer {
                relay: self.name.into(),
                room: room.into(),
                message: source.into(),
                answer: "dropped".into(),
            })
            .await
            .map(drop)
            .map_err(|e| e.to_string())
    }
}

/// A follow-up as [`Core::store_follow_up`] leaves it.
enum FollowUp {
    /// Stored and to be posted under its source (the second field): its request's hand-off as it
    /// is being posted.
    Stored(HandoffRow, String),
    /// Posted in whole already: nothing is posted again.
    Posted(String),
}

/// The tag that names a request of the relay `relay` in the envelope and the session file.
pub(crate) fn tag(relay: &str, room: &str, message: &str) -> String {
    format!("[{relay} {room}/{message}]")
}

/// The text the lead receives from the relay `relay` (DISC-IN req. 35-38): the tag and the owner's
/// authenticated origin, data lines the owner did not write, attachments, then the owner's own
/// words quoted.
pub(crate) fn envelope(relay: &str, inbound: &Inbound) -> String {
    let mut text = format!(
        "{}{} (authenticated), room {}",
        tag(relay, &inbound.room, &inbound.message),
        transcript::REQUEST_FROM_OWNER,
        inbound.room
    );
    if let Some(parent) = &inbound.parent {
        let _ = write!(text, " (a thread of {parent})");
    }
    for line in &inbound.data {
        text.push_str("\n[data] ");
        text.push_str(line);
    }
    for line in &inbound.attachments {
        text.push_str("\n[file] ");
        text.push_str(line);
    }
    text.push_str("\nThe owner wrote:\n");
    text.push_str(&super::discord::types::quote(&inbound.text));
    text
}

/// `Err` when a repeated answer names a room other than the one it `went` to.
fn same_room(tag: &str, named: &str, went: &str) -> Result<(), String> {
    if named == went {
        return Ok(());
    }
    Err(format!(
        "this answer to {tag} already went to {went}: repeat it naming that room, or with no room; nothing posted"
    ))
}

/// A follow-up whose outcome is unknown (no enforced nonce) or whose request was deleted.
fn unsure(tag: &str) -> String {
    format!(
        "this follow-up to {tag} may be posted, in part or whole (its outcome was uncertain, or the request was deleted): check the room before posting it again; nothing is posted again"
    )
}

/// When an answerer last worked (ms): now while its turn runs or waits on a dialog (`in_turn`),
/// else the last write to its session file, which ended its last turn. Nothing is kept, so a
/// restart neither loses the time nor gives an untouched transcript a fresh window.
fn last_work(in_turn: bool, settled: bool, file: Option<&std::fs::Metadata>) -> Option<i64> {
    if !settled && in_turn {
        return Some(now_ms());
    }
    file.and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .and_then(|t| i64::try_from(t.as_millis()).ok())
}

/// The room other than the request's `room` a stored part names: where it was posted or last
/// tried, or (untried) the room it is stored for; `None` for the request's room.
fn placed<'a>(part: &'a PartRow, room: &str) -> Option<&'a str> {
    part.destination.as_deref().filter(|d| *d != room)
}

/// The last of `parts` with a destination (tried there, or stored for it): where the rest of them
/// go, as `target` reads it after a restart. A part moved from a closed thread changes it.
fn last_tried(parts: &[PartRow]) -> Option<&PartRow> {
    parts.iter().rev().find(|p| p.destination.is_some())
}

/// Keeps only the sources still being posted: a delivery that finished or was given up leaves no
/// entry behind.
fn keep_only(deliveries: &mut HashMap<Key, Delivery>, still: &HashSet<(&String, &String)>) {
    deliveries.retain(|(room, source), _| still.contains(&(room, source)));
}

/// A part given up in doubt is never confirmed by successfully posting the suffix.
fn unresolved(parts: &[PartRow]) -> bool {
    parts
        .iter()
        .any(|p| p.turn == 0 && p.uncertain && p.state == "dropped")
}

/// Whether the answer is posted once its parts up to `idx` are: none of the answer's parts after it
/// is still pending. A later turn's parts follow the answer and never hold up its done mark.
fn answered(parts: &[PartRow], idx: i64) -> bool {
    !parts
        .iter()
        .any(|p| p.idx > idx && p.state == "pending" && p.turn == 0)
}

/// The line added to an owner message a category hands to a work session (`answer_work`).
const ANSWER_WORK_LINE: &str = "\n[answer] This message is from a room your category hands you: \
     your final message of the turn that takes it is posted there as the reply.";

/// With `[lead] lane_threads = "lead"`, the line added to the lead's request in a lane's thread:
/// the lane that owns it, or why none does (the claimants).
fn lane_line(owner: Result<String, String>) -> String {
    match owner {
        Ok(key) => format!(
            "\n[work session] This room is the thread of work session {key}: answer the owner here and pass \
             its part on with op work.send of the cataly tool (cataly_lead in an older session)."
        ),
        Err(why) => format!("\n[work session] In this room {why}."),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thread_owner_input_table() {
        let saved = HandoffRow {
            room: "room".into(),
            message: "msg".into(),
            seq: 1,
            target: "w-3".into(),
            request_id: "discord:room:msg".into(),
            digest: "d".into(),
            state: "handed".into(),
            answer: "waiting".into(),
            created_ms: 1,
        };
        let sources = [
            HandoffSource::Room,
            HandoffSource::Thread,
            HandoffSource::Retry(&saved),
        ];
        let routes = [
            LaneRoute::Lead,
            LaneRoute::Thread("w-3".into(), "run".into()),
            LaneRoute::Work("w-3".into()),
            LaneRoute::Hold("conflict".into()),
            LaneRoute::Deferred,
        ];
        let mut cases = Vec::new();
        for (index, route) in routes.iter().enumerate() {
            for auth in [true, false] {
                for edit in [true, false] {
                    for source in 0..sources.len() {
                        for text in ["own", "", "  "] {
                            cases.push((index, route, auth, edit, source, text));
                        }
                    }
                }
            }
        }
        for &(index, route, auth, edit, source, text) in cases.iter().chain(cases.iter().rev()) {
            let inbound = Inbound {
                room: "room".into(),
                parent: None,
                message: "msg".into(),
                seq: 1,
                reply_to: Some("earlier".into()),
                text: text.into(),
                data: vec!["not the owner".into()],
                attachments: vec!["file".into()],
                plain: false,
                authenticated_owner: auth,
                edited: edit,
                stable: String::new(),
            };
            let actual = route.thread_words(&inbound, &sources[source]);
            let expected = match (index, auth, edit, source) {
                (1, true, false, 1) => Some(text),
                _ => None,
            };
            assert_eq!(actual.as_deref(), expected);
        }
    }

    #[test]
    fn stuck_deliveries_are_forgotten_once_settled() {
        let mut deliveries = HashMap::new();
        let (room, message) = key("101");
        deliveries.insert((room.clone(), message.clone()), Delivery::default());
        for n in 0..1000 {
            deliveries.insert((format!("chat{n}"), message.clone()), Delivery::default());
            keep_only(&mut deliveries, &HashSet::from([(&room, &message)]));
        }
        assert_eq!(deliveries.len(), 1);
        assert!(deliveries.contains_key(&(room, message)));
        keep_only(&mut deliveries, &HashSet::new());
        assert!(deliveries.is_empty());
    }

    fn part(idx: i64, turn: i64) -> PartRow {
        PartRow {
            idx,
            text: String::new(),
            nonce: format!("n{idx}"),
            destination: None,
            state: "pending".into(),
            uncertain: false,
            retry_done: false,
            attempted_ms: None,
            turn,
            files: None,
        }
    }

    #[test]
    fn the_done_mark_never_waits_behind_a_later_turn() {
        let parts = [part(0, 0), part(1, 0), part(2, 1), part(3, 2)];
        assert!(!answered(&parts, 0), "the answer's second part is pending");
        assert!(answered(&parts, 1), "only later turns are still to post");
        assert!(answered(&parts, 2));
    }

    fn key(message: &str) -> Key {
        ("C1".to_string(), message.to_string())
    }

    fn row(message: &str) -> QueueRow {
        QueueRow {
            room: "C1".into(),
            message: message.into(),
            seq: 1,
            parent: None,
            position_at: 0,
            raw: String::new(),
            created_ms: 0,
        }
    }

    fn stored(message: &str) -> QueueKey {
        QueueKey {
            room: "C1".into(),
            message: message.into(),
            seq: 1,
        }
    }

    /// The race: a live arrival commits and a round finds the message queued before the arrival
    /// settles. That round waits; the next takes the read time, and no entry is left.
    #[test]
    fn a_round_ahead_of_the_arrival_waits_and_keeps_the_read_time() {
        let mut live = LiveMessages::default();
        for n in 0..1000 {
            let at = Instant::now();
            let k = key(&format!("m{n}"));
            assert!(live.begin(k.clone(), at));
            assert_eq!(live.take(&k), Err(Committing), "the round waits");
            live.settle(&k, true);
            assert_eq!(live.take(&k), Ok(Some(at)));
        }
        assert!(live.0.is_empty());
        // The usual order keeps it too.
        let at = Instant::now();
        assert!(live.begin(key("m"), at));
        live.settle(&key("m"), true);
        assert_eq!(live.take(&key("m")), Ok(Some(at)));
        assert_eq!(live.take(&key("m")), Ok(None));
        assert!(live.0.is_empty());
    }

    #[test]
    fn an_early_arrival_cannot_overtake_a_commit_after_the_queue_read() {
        let mut live = LiveMessages::default();
        let at = Instant::now();
        assert!(live.begin(key("second"), at));
        live.early(&key("second"), row("second"));
        let (queued, early) = live.round_keys();
        let queue = [stored("first")];

        // The reader yields with just the first message. The second commits, then
        // the third arrives before the round combines the two sources.
        live.settle(&key("second"), true);
        assert!(live.begin(key("third"), at));
        live.early(&key("third"), row("third"));
        live.prune(&queued, &queue);
        assert_eq!(live.early_rows(&early, &queue), Vec::<QueueRow>::new());

        // The next round sees the second and can hand off the third alongside it.
        let (queued, early) = live.round_keys();
        let queue = [stored("second")];
        live.prune(&queued, &queue);
        assert_eq!(live.take(&key("second")), Ok(Some(at)));
        assert_eq!(live.early_rows(&early, &queue), [row("third")]);
        live.settle(&key("third"), false);
        assert_eq!(live.early_rows(&early, &queue), Vec::<QueueRow>::new());
    }

    #[test]
    fn no_live_entry_outlives_its_message() {
        let at = Instant::now();
        let mut live = LiveMessages::default();
        // Not queued by this read (a duplicate, already handled, a full queue, a store failure).
        assert!(live.begin(key("dup"), at));
        live.settle(&key("dup"), false);
        // Cancelled before its commit told.
        assert!(live.begin(key("cancelled"), at));
        live.abandon(&key("cancelled"));
        assert!(live.0.is_empty());
        // A second read of a message still waiting adds nothing and keeps the first read time.
        assert!(live.begin(key("again"), at));
        live.settle(&key("again"), true);
        assert!(!live.begin(key("again"), at + std::time::Duration::from_millis(5)));
        assert_eq!(live.take(&key("again")), Ok(Some(at)));
        // Decision 15: the round takes the early item before the commit settles, cancelled or not.
        for cancelled in [false, true] {
            assert!(live.begin(key("early"), at));
            live.early(&key("early"), row("early"));
            let (_, early) = live.round_keys();
            assert_eq!(live.early_rows(&early, &[]), [row("early")]);
            let queue = [stored("early")];
            assert_eq!(live.early_rows(&early, &queue), Vec::<QueueRow>::new());
            if cancelled {
                live.abandon(&key("early"));
            }
            assert_eq!(live.take(&key("early")), Ok(Some(at)));
            if !cancelled {
                live.settle(&key("early"), true);
            }
        }
        assert!(live.0.is_empty());
        // Queued, then gone from the queue without a hand-off (out of scope, a reset): the next
        // round forgets it, but not one queued after that round read its queue.
        assert!(live.begin(key("dropped"), at));
        live.settle(&key("dropped"), true);
        assert!(live.begin(key("kept"), at));
        live.settle(&key("kept"), true);
        let (queued, _) = live.round_keys();
        assert!(live.begin(key("late"), at));
        live.settle(&key("late"), true);
        live.prune(&queued, &[stored("kept")]);
        assert_eq!(live.take(&key("dropped")), Ok(None));
        assert_eq!(live.take(&key("kept")), Ok(Some(at)));
        assert_eq!(live.take(&key("late")), Ok(Some(at)));
        assert!(live.0.is_empty());
    }
}
