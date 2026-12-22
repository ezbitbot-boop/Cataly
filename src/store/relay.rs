//! Store rows of the relays (DESIGN 5.1, 7.3 "Relays" and "Owner"): the account binding, read
//! positions, the arrival queue, hand-offs, read marks, owed replies, the reply outbox and open
//! questions. Each write is one savepoint in the writer's transaction, so a hand-off's queue removal,
//! position move and receipt commit together (DISC-IN req. 49, MSG-03).

use rusqlite::{OptionalExtension, Row, Transaction, params};

use super::lead::{self, LeadDone, SuperkitSource};
use super::{Reads, host};
use crate::host::inbox;

/// The whole arrival queue of one relay is capped at 256 MiB (DISC-IN req. 24).
pub(crate) const QUEUE_CAP_BYTES: i64 = 256 * 1024 * 1024;
/// Hand-offs, read marks and reply receipts are kept at least this long (DISC-IN req. 52,
/// DISC-OUT req. 29).
pub(super) const KEEP_MS: i64 = 7 * 24 * 3600 * 1000;
/// The restart result has one outbox key per original message, independent of the answer text.
pub(crate) const RESTART_RESULT_SUFFIX: &str = "~restart";
/// Progress reports have their own durable keys and never settle the request.
/// Report keys end in ASCII letters and digits. The range from a prefix to that prefix
/// plus `~` uses the outbox primary key, even in a room with many retained replies.
pub(crate) const PROGRESS_SUFFIX: &str = "~progress~";
/// A final replacement for an earlier answer whose outcome was uncertain.
pub(crate) const FINAL_SUFFIX: &str = "~final~";
/// Recent owed-reply rows kept in addition to any older outstanding ones (DISC-OUT req. 34).
const OWED_KEEP: i64 = 200;
/// The relay's recent-reply window, not the lifetime of an outstanding reply.
pub(crate) const OWED_WINDOW_MS: i64 = 30 * 60 * 1000;
/// The hand-off target of an owner's stop word (`[cataly] stop_words`): recorded so the message is
/// never taken again, handed to no session. No lane key or inbox target starts with `#`.
pub(crate) const STOP_TARGET: &str = "#stop";
/// A local control hand-off, not a lead request; only its already-stored receipt is posted.
pub(crate) const SUPERKIT_TARGET: &str = "#superkit";
/// Retry eligibility is separate from whether the owner has received a confirmed answer.
const OWED_OUTSTANDING: &str = "o.settled_ms IS NULL";
/// A request's done mark is recorded as a read mark under the request's message with this suffix,
/// which no platform's message ID carries (MSG-04).
const DONE_MARK: &str = ":done";
/// Pending terminal-error reactions use a reserved room prefix, never a Discord snowflake.
/// This keeps the poll an indexed range read, independent of the week's ordinary marks.
const FAILED_ROOM: &str = "#failed:";

/// The read-mark key of the done mark of the request `message`.
pub(crate) fn done_mark(message: &str) -> String {
    format!("{message}{DONE_MARK}")
}

/// A durable, account-bound classification from an explicit Slack group-DM event.
pub(crate) fn slack_mpim_flag(channel: &str) -> String {
    format!("mpim:{channel}")
}

/// A room's read position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PositionRow {
    pub(crate) room: String,
    pub(crate) position: i64,
    pub(crate) parent: Option<String>,
    pub(crate) held: Option<String>,
}

/// One queued owner message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct QueueRow {
    pub(crate) room: String,
    pub(crate) message: String,
    pub(crate) seq: i64,
    pub(crate) parent: Option<String>,
    pub(crate) position_at: i64,
    pub(crate) raw: String,
    pub(crate) created_ms: i64,
}

/// A queued owner message's place in the queue, without the message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct QueueKey {
    pub(crate) room: String,
    pub(crate) message: String,
    pub(crate) seq: i64,
}

/// One hand-off.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HandoffRow {
    pub(crate) room: String,
    pub(crate) message: String,
    pub(crate) seq: i64,
    pub(crate) target: String,
    pub(crate) request_id: String,
    pub(crate) digest: String,
    pub(crate) state: String,
    pub(crate) answer: String,
    pub(crate) created_ms: i64,
}

/// One outbox part.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PartRow {
    pub(crate) idx: i64,
    pub(crate) text: String,
    pub(crate) nonce: String,
    pub(crate) destination: Option<String>,
    pub(crate) state: String,
    pub(crate) uncertain: bool,
    pub(crate) retry_done: bool,
    pub(crate) attempted_ms: Option<i64>,
    /// 0 for the answer; n for the n-th later turn OMP started by itself (DISC-OUT req. 21).
    pub(crate) turn: i64,
    /// The files this part carries (a JSON list of paths; EVR req. 68).
    pub(crate) files: Option<String>,
}

/// One owed reply.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct OwedRow {
    pub(crate) room: String,
    pub(crate) message: String,
    pub(crate) admitted_ms: i64,
    pub(crate) text: String,
    pub(crate) settled_ms: Option<i64>,
}

/// What the relay can attest at the first hand-off. A work thread never owes a lead reply.
#[derive(Debug, Clone)]
pub(crate) enum OwnerWords {
    Lead {
        text: String,
        original_owner_sent_ms: Option<i64>,
        /// Only present if the relay removed its own address from the words.
        superkit_text: Option<String>,
    },
    Thread {
        text: String,
        run_id: String,
    },
}

#[cfg(test)]
impl From<&str> for OwnerWords {
    fn from(text: &str) -> Self {
        Self::Lead {
            text: text.into(),
            original_owner_sent_ms: None,
            superkit_text: None,
        }
    }
}

/// Counts for `cataly status discord`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub(crate) struct Counts {
    pub(crate) rooms: i64,
    pub(crate) held: i64,
    pub(crate) queued: i64,
    pub(crate) oldest_queued_ms: Option<i64>,
    pub(crate) answers_waiting: i64,
    pub(crate) owed_open: i64,
    pub(crate) owed_settled: i64,
}

/// What a new arrival became.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Arrived {
    Queued,
    /// The same key is already queued; the first copy wins (DISC-IN req. 25).
    Duplicate,
    /// Already handed off, or not newer than the room's position.
    Handled,
    /// The queue is full; a catch-up read is owed instead (DISC-IN req. 24).
    Full,
}

/// Optional, masked earlier-conversation text for one message or answer.
#[derive(Debug, Clone)]
pub(crate) struct Recall {
    pub(crate) message: String,
    pub(crate) text: String,
    pub(crate) keep_ms: i64,
}

/// Every relay mutation.
#[derive(Debug, Clone)]
pub(crate) enum RelayWrite {
    /// Records the (account, owner) pair, or reports the one already recorded.
    Bind {
        relay: String,
        account: String,
        owner: String,
    },
    /// Forgets all state of a relay (the owner's explicit reset).
    Reset { relay: String },
    /// Restarts the retention of an owner message's hand-off and its answer's parts from now: a
    /// timer that names it came due, so Cataly's follow-up to it can still be posted where the
    /// answer went.
    Keep {
        relay: String,
        room: String,
        message: String,
    },
    /// A room's first-run position; kept when one exists. Queued messages pull it below themselves.
    Baseline {
        relay: String,
        room: String,
        position: i64,
        parent: Option<String>,
    },
    /// A message that needs no hand-off (not the owner's, an edit): the position moves past it
    /// unless an older owner message of the room is still queued.
    Pass {
        relay: String,
        room: String,
        seq: i64,
    },
    Arrive {
        relay: String,
        /// When false, only this message's queue or hand-off record can prove a duplicate.
        position_dedupe: bool,
        room: String,
        message: String,
        seq: i64,
        parent: Option<String>,
        raw: String,
    },
    /// The hand-off is recorded before the target's inbox gets it (DISC-IN req. 47), with the owed
    /// reply when it goes to the lead.
    Handed {
        relay: String,
        room: String,
        message: String,
        seq: i64,
        target: String,
        request_id: String,
        digest: String,
        words: Option<OwnerWords>,
    },
    /// Takes the queued control, commits the setting if admitted, and queues its receipt.
    SuperkitCommand {
        source: SuperkitSource,
        seq: i64,
        request_id: String,
        digest: String,
        /// No setting for a usage hint or an owner-only response.
        setting: Option<(bool, i64)>,
        accepted: Result<Vec<(String, String)>, String>,
        refused: Result<Vec<(String, String)>, String>,
    },
    /// The queue item is finished: removed, the position moved, and the hand-off (if any) set to
    /// `state` (DISC-IN req. 49).
    Finish {
        relay: String,
        room: String,
        message: String,
        state: Option<String>,
    },
    /// A hand-off failed or is in doubt; the queue item stays and, with a `reason`, the room is
    /// held.
    Doubt {
        relay: String,
        room: String,
        message: String,
        state: String,
        reason: Option<String>,
    },
    /// Holds a room for a fence or policy.
    Hold {
        relay: String,
        room: String,
        reason: String,
    },
    /// The owner gives up just the queued failed hand-off named by the current hold.
    ReleaseFailed {
        relay: String,
        room: String,
        message: String,
    },
    /// Releases the rooms earlier versions held for a hand-off in doubt, or because the lead's
    /// transcript could not be searched; their messages stay queued. `only` limits it to one exact
    /// `(relay, room)`, every relay without it. The rooms released come back.
    ReleaseDoubts { only: Option<(String, String)> },
    Flag {
        relay: String,
        flag: String,
        on: bool,
    },
    ReadMark {
        relay: String,
        room: String,
        message: String,
    },
    /// Stores the parts of an answer before the first post; nothing when parts already exist.
    /// `to` names the room the parts go to, stored as the first part's destination until a post
    /// pins one; `files` go with the last part.
    Outbox {
        recall: Option<Recall>,
        relay: String,
        room: String,
        source: String,
        parts: Vec<(String, String, bool)>,
        to: Option<String>,
        files: Option<String>,
    },
    /// Stores the parts of the `turn`-th later turn at indexes from `start`, right after the parts
    /// of the turns before it; nothing when that turn is stored already or the earlier ones are
    /// not. Its hand-off is posting again until they are posted.
    Continue {
        recall: Option<Recall>,
        relay: String,
        room: String,
        source: String,
        turn: i64,
        start: i64,
        parts: Vec<(String, String, bool)>,
    },
    /// Pins a pending part's destination and whether an attempt may already have taken effect.
    PartState {
        relay: String,
        room: String,
        source: String,
        idx: i64,
        destination: String,
        uncertain: bool,
    },
    /// One part confirmed with its remote ID; `linked` for a confirmed linked first part.
    PartDone {
        relay: String,
        room: String,
        source: String,
        idx: i64,
        remote: String,
        linked: bool,
    },
    /// One confirmed post was inspected for promises; its receipt remains usable for ordering.
    #[cfg(test)]
    PostRead { id: i64 },
    /// One answer from [`Reads::pending_answers`](super::Reads::pending_answers) was read for
    /// promises. Only while `anchor` is still its group's newest pending receipt and the group is
    /// still eligible: writes the prepared `watches` (promise ID, document), queues `notice` when a
    /// watch was written, and consumes every receipt of the group, all at once. Otherwise nothing.
    PromiseRead {
        anchor: super::promise::PostedPart,
        watches: Vec<(String, String)>,
        notice: Option<String>,
        promised: bool,
    },
    /// Claims a queued promise notice of this relay before it is sent, so it is sent at most once.
    TakePromiseNotice { relay: String, id: i64 },
    /// Claim a failed run's still-waiting owner messages in its own thread.
    FailedTurn {
        relay: String,
        room: String,
        target: String,
        handle: String,
        inputs: Vec<String>,
    },
    /// The warning was tried (or superseded). Never change the hand-off on acknowledgment.
    FailedMarkTried {
        relay: String,
        room: String,
        message: String,
    },
    /// The answer of a hand-off: `abandoned` (its uncertain part dropped; it stays `posting` while
    /// a part never tried is pending), `posted` (a follow-up answered a request let go), or
    /// `dropped` with its pending parts discarded.
    Answer {
        relay: String,
        room: String,
        message: String,
        answer: String,
    },
    Question {
        relay: String,
        room: String,
        message: String,
        open: bool,
    },
    /// Replaces the relay's state document (Telegram's offset, batch time and guard).
    State { relay: String, doc: String },
    /// Owner messages have no outbox. Answers carry their recall with the parts instead.
    Recall {
        relay: String,
        room: String,
        entry: Recall,
    },
}

/// What a relay write returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RelayDone {
    Done,
    /// The chosen work thread changed before the first hand-off committed.
    ThreadMoved,
    Arrived(Arrived),
    /// The binding already recorded, when it differs from the one asked for.
    Bound(Option<(String, String)>),
    /// Rooms released, as relay and room.
    Released(Vec<(String, String)>),
    /// Whether the room was still held for the exact failed hand-off the owner named.
    FailedReleased(bool),
    /// [`RelayWrite::Keep`]: whether the hand-off is still there and its request not deleted.
    Kept(bool),
    /// The queued command is finished, but its selected receipt could not be rendered.
    ControlUnpostable(String),
    /// [`RelayWrite::PromiseRead`]: whether the answer's receipts were consumed (and the rest
    /// written).
    PromiseRead(bool),
    /// [`RelayWrite::TakePromiseNotice`]: whether this call claimed the notice.
    PromiseNoticeTaken(bool),
    /// Only the messages transitioned by this failed run need a warning reaction.
    FailedMessages(Vec<String>),
}

/// One stored earlier-conversation row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RecallRow {
    pub(crate) at_ms: i64,
    pub(crate) who: String,
    pub(crate) conversation: String,
    pub(crate) message: String,
    pub(crate) text: String,
}

/// The listed parent of the room, or the room itself, in the same transaction as the write.
fn recall_space(db: &rusqlite::Connection, relay: &str, room: &str) -> rusqlite::Result<String> {
    db.query_row(
        "SELECT COALESCE((SELECT parent FROM positions WHERE relay = ?1 AND room = ?2), ?2)",
        params![relay, room],
        |r| r.get(0),
    )
}

impl Recall {
    fn store(
        &self,
        tx: &Transaction<'_>,
        relay: &str,
        room: &str,
        who: &str,
        now: i64,
    ) -> rusqlite::Result<()> {
        let space = recall_space(tx, relay, room)?;
        tx.execute(
            "DELETE FROM recall WHERE relay = ?1 AND space = ?2 AND at_ms < ?3",
            params![relay, space, now - self.keep_ms],
        )?;
        tx.execute(
            "INSERT INTO recall (relay, space, at_ms, who, conversation, message, text) \
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7 WHERE NOT EXISTS (\
                 SELECT 1 FROM recall WHERE relay = ?1 AND space = ?2 AND who = ?4 \
                 AND conversation = ?5 AND message = ?6)",
            params![relay, space, now, who, room, self.message, self.text],
        )?;
        Ok(())
    }

    /// A failed optional lookup write must not undo the durable answer. A lost transaction
    /// still fails the request: rolling back to the savepoint must itself succeed.
    fn answer(
        &self,
        tx: &Transaction<'_>,
        relay: &str,
        room: &str,
        now: i64,
    ) -> rusqlite::Result<()> {
        tx.execute_batch("SAVEPOINT answer_recall")?;
        if let Err(e) = self.store(tx, relay, room, "lead", now) {
            tx.execute_batch("ROLLBACK TO answer_recall")?;
            crate::log::warn("earlier conversation not stored", &[("error", &e)]);
        }
        tx.execute_batch("RELEASE answer_recall")
    }
}

fn write_state(tx: &Transaction<'_>, change: &RelayWrite, now: i64) -> rusqlite::Result<RelayDone> {
    match change {
        RelayWrite::State { relay, doc } => {
            tx.execute(
                "INSERT INTO relay_state (relay, doc, updated_ms) VALUES (?1, ?2, ?3) \
                 ON CONFLICT (relay) DO UPDATE SET doc = excluded.doc, updated_ms = excluded.updated_ms",
                params![relay, doc, now],
            )?;
        }
        RelayWrite::Recall { relay, room, entry } => {
            entry.store(tx, relay, room, "owner", now)?;
        }
        _ => {}
    }
    Ok(RelayDone::Done)
}

const POSITION_COLUMNS: &str = "room, position, parent, held";
const QUEUE_COLUMNS: &str = "room, message, seq, parent, position_at, raw, created_ms";
const HANDOFF_COLUMNS: &str =
    "room, message, seq, target, request_id, digest, state, answer, created_ms";
const OPEN_ANSWER: &str = "h.answer IN ('waiting', 'posting') AND \
    (h.state IN ('handed', 'delivered') OR (h.state = 'in_doubt' AND h.answer = 'posting'))";
/// 1 once every part of hand-off `h`'s own answer (turn 0) is confirmed, 0 before, NULL with
/// none stored. A later turn (DISC-OUT req. 21) never changes it, posted, pending or lost.
const ORIGINAL_POSTED: &str = "(SELECT MIN(o.state = 'confirmed') FROM outbox_parts o \
    WHERE o.relay = h.relay AND o.room = h.room AND o.source = h.message AND o.turn = 0)";

fn position_from_row(r: &Row<'_>) -> rusqlite::Result<PositionRow> {
    Ok(PositionRow {
        room: r.get(0)?,
        position: r.get(1)?,
        parent: r.get(2)?,
        held: r.get(3)?,
    })
}

fn queue_from_row(r: &Row<'_>) -> rusqlite::Result<QueueRow> {
    Ok(QueueRow {
        room: r.get(0)?,
        message: r.get(1)?,
        seq: r.get(2)?,
        parent: r.get(3)?,
        position_at: r.get(4)?,
        raw: r.get(5)?,
        created_ms: r.get(6)?,
    })
}

fn handoff_from_row(r: &Row<'_>) -> rusqlite::Result<HandoffRow> {
    Ok(HandoffRow {
        room: r.get(0)?,
        message: r.get(1)?,
        seq: r.get(2)?,
        target: r.get(3)?,
        request_id: r.get(4)?,
        digest: r.get(5)?,
        state: r.get(6)?,
        answer: r.get(7)?,
        created_ms: r.get(8)?,
    })
}

/// Moves a room's position to `seq` unless an older owner message of the room is still queued.
fn advance(
    tx: &Transaction<'_>,
    relay: &str,
    room: &str,
    seq: i64,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE positions SET position = ?3, updated_ms = ?4 WHERE relay = ?1 AND room = ?2 \
         AND position < ?3 AND NOT EXISTS (SELECT 1 FROM arrival_queue \
         WHERE relay = ?1 AND room = ?2 AND seq < ?3)",
        params![relay, room, seq, now],
    )
    .map(drop)
}

/// A reply is answered only after every part of its original turn is confirmed.
fn settle(
    tx: &Transaction<'_>,
    relay: &str,
    room: &str,
    message: &str,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE owed_replies SET settled_ms = ?4 WHERE relay = ?1 AND room = ?2 AND message = ?3 \
         AND settled_ms IS NULL \
         AND EXISTS (SELECT 1 FROM outbox_parts p WHERE p.relay = ?1 AND p.room = ?2 AND p.source = ?3 \
                     AND p.turn = 0 AND p.state = 'confirmed') \
         AND NOT EXISTS (SELECT 1 FROM outbox_parts p WHERE p.relay = ?1 AND p.room = ?2 \
                         AND p.source = ?3 AND p.turn = 0 AND p.state != 'confirmed')",
        params![relay, room, message, now],
    )
    .map(drop)
}

fn bind(
    tx: &Transaction<'_>,
    relay: &str,
    account: &str,
    owner: &str,
    now: i64,
) -> rusqlite::Result<RelayDone> {
    let found: Option<(String, String)> = tx
        .query_row(
            "SELECT account, owner FROM bindings WHERE relay = ?1",
            [relay],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    match found {
        Some((a, o)) if a == account && o == owner => {
            resume_suffixes(tx, relay, now)?;
            Ok(RelayDone::Bound(None))
        }
        Some(other) => Ok(RelayDone::Bound(Some(other))),
        None => {
            tx.execute(
                "INSERT INTO bindings (relay, account, owner, created_ms) VALUES (?1, ?2, ?3, ?4)",
                params![relay, account, owner, now],
            )?;
            Ok(RelayDone::Bound(None))
        }
    }
}

/// At intake start: earlier hubs could abandon a whole answer after dropping one uncertain part,
/// stranding its never-tried suffix. Resume that suffix in order; drop it (never sent) once a
/// replacement final superseded it or its hand-off is no longer answerable, so no row is left
/// pending forever. The uncertain part itself stays dropped.
fn resume_suffixes(tx: &Transaction<'_>, relay: &str, now: i64) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE outbox_parts AS p SET state = 'dropped', updated_ms = ?2 \
         WHERE p.relay = ?1 AND p.state = 'pending' AND instr(p.source, '~') = 0 \
         AND EXISTS (SELECT 1 FROM outbox_parts u WHERE u.relay = p.relay AND u.room = p.room \
                     AND u.source = p.source AND u.idx < p.idx AND u.state = 'dropped' AND u.uncertain = 1) \
         AND (NOT EXISTS (SELECT 1 FROM handoffs h WHERE h.relay = p.relay AND h.room = p.room \
                          AND h.message = p.source AND h.answer IN ('posting', 'abandoned')) \
              OR EXISTS (SELECT 1 FROM outbox_parts f WHERE f.relay = p.relay AND f.room = p.room \
                         AND f.source BETWEEN p.source || ?3 AND p.source || ?3 || '~'))",
        params![relay, now, FINAL_SUFFIX],
    )?;
    tx.execute(
        "UPDATE handoffs AS h SET answer = 'posting', updated_ms = ?2 \
         WHERE h.relay = ?1 AND h.answer = 'abandoned' AND h.state IN ('handed', 'delivered', 'in_doubt') \
         AND EXISTS (SELECT 1 FROM outbox_parts p WHERE p.relay = h.relay AND p.room = h.room \
                     AND p.source = h.message AND p.state = 'pending') \
         AND EXISTS (SELECT 1 FROM outbox_parts u WHERE u.relay = h.relay AND u.room = h.room \
                     AND u.source = h.message AND u.state = 'dropped' AND u.uncertain = 1)",
        params![relay, now],
    )
    .map(drop)
}

fn reset(tx: &Transaction<'_>, relay: &str) -> rusqlite::Result<()> {
    for table in [
        "bindings",
        "positions",
        "relay_flags",
        "arrival_queue",
        "handoffs",
        "read_marks",
        "owed_replies",
        "outbox_parts",
        "posted_parts",
        "promise_notices",
        "open_questions",
        "relay_state",
    ] {
        tx.execute(&format!("DELETE FROM {table} WHERE relay = ?1"), [relay])?;
    }
    Ok(())
}

fn arrive(
    tx: &Transaction<'_>,
    w: (&str, &str, &str, i64, Option<&str>, &str),
    position_dedupe: bool,
    now: i64,
) -> rusqlite::Result<Arrived> {
    let (relay, room, message, seq, parent, raw) = w;
    // Slack's admitted event carries positive classification for its conversation. Record it in
    // the same transaction as admission, even for redeliveries of already handled messages.
    // A G prefix or a parent thread alone does not distinguish group DMs from private channels.
    let channel = parent.unwrap_or(room);
    if relay == "slack"
        && !channel.starts_with('D')
        && serde_json::from_str::<serde_json::Value>(raw).is_ok_and(|m| {
            m.get("channel_type").and_then(serde_json::Value::as_str) == Some("mpim")
                && m.get("channel").and_then(serde_json::Value::as_str) == Some(channel)
        })
    {
        tx.execute(
            "INSERT OR IGNORE INTO relay_flags (relay, flag) VALUES (?1, ?2)",
            params![relay, slack_mpim_flag(channel)],
        )?;
    }
    // A hand-off in doubt is finished without a resend, and a release gives up a failed one: both
    // leave the queue but keep their hand-offs, and those terminal records stop a redelivery from
    // handing the message on again. Without position dedupe, a hand-off in any state proves the
    // message was admitted: Slack redelivers an admission that committed after its acknowledgement
    // deadline.
    let handled: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM handoffs WHERE relay = ?1 AND room = ?2 AND message = ?3 \
             AND (state IN ('delivered', 'in_doubt', 'failed') OR NOT ?4))",
        params![relay, room, message, position_dedupe],
        |r| r.get(0),
    )?;
    let position: Option<i64> = tx
        .query_row(
            "SELECT position FROM positions WHERE relay = ?1 AND room = ?2",
            params![relay, room],
            |r| r.get(0),
        )
        .optional()?;
    if handled || (position_dedupe && position.is_some_and(|p| p >= seq)) {
        return Ok(Arrived::Handled);
    }
    let queued: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM arrival_queue WHERE relay = ?1 AND room = ?2 AND message = ?3)",
        params![relay, room, message],
        |r| r.get(0),
    )?;
    if queued {
        return Ok(Arrived::Duplicate);
    }
    let bytes = i64::try_from(raw.len()).unwrap_or(i64::MAX);
    let used: i64 = tx.query_row(
        "SELECT COALESCE(SUM(bytes), 0) FROM arrival_queue WHERE relay = ?1",
        [relay],
        |r| r.get(0),
    )?;
    if used.saturating_add(bytes) > QUEUE_CAP_BYTES {
        tx.execute(
            "INSERT OR IGNORE INTO relay_flags (relay, flag) VALUES (?1, 'catch_up')",
            [relay],
        )?;
        return Ok(Arrived::Full);
    }
    // A room without a position starts just below its oldest queued message (DISC-IN req. 30).
    if position.is_none() {
        tx.execute(
            "INSERT INTO positions (relay, room, position, parent, held, updated_ms) \
             VALUES (?1, ?2, ?3, ?4, NULL, ?5)",
            params![relay, room, seq - 1, parent, now],
        )?;
    }
    tx.execute(
        "INSERT INTO arrival_queue (relay, room, message, seq, parent, position_at, raw, bytes, created_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![relay, room, message, seq, parent, position.unwrap_or(seq - 1), raw, bytes, now],
    )?;
    Ok(Arrived::Queued)
}

pub(super) fn write(
    tx: &Transaction<'_>,
    change: &RelayWrite,
    now: i64,
) -> rusqlite::Result<RelayDone> {
    match change {
        RelayWrite::Bind { .. }
        | RelayWrite::Reset { .. }
        | RelayWrite::Baseline { .. }
        | RelayWrite::Pass { .. }
        | RelayWrite::Arrive { .. }
        | RelayWrite::Handed { .. } => write_rows(tx, change, now),
        RelayWrite::SuperkitCommand { .. } => write_superkit(tx, change, now),
        RelayWrite::Finish { .. }
        | RelayWrite::Doubt { .. }
        | RelayWrite::Hold { .. }
        | RelayWrite::ReleaseFailed { .. }
        | RelayWrite::ReleaseDoubts { .. }
        | RelayWrite::Flag { .. } => write_queue(tx, change, now),
        RelayWrite::ReadMark {
            relay,
            room,
            message,
        } => {
            tx.execute(
                "INSERT OR IGNORE INTO read_marks (relay, room, message, at_ms) VALUES (?1, ?2, ?3, ?4)",
                params![relay, room, message, now],
            )?;
            settle(tx, relay, room, message, now).map(|()| RelayDone::Done)
        }
        RelayWrite::Outbox { .. } | RelayWrite::PartState { .. } | RelayWrite::PartDone { .. } => {
            write_replies(tx, change, now)
        }
        #[cfg(test)]
        RelayWrite::PostRead { id } => super::promise::mark_read(tx, *id).map(|()| RelayDone::Done),
        RelayWrite::PromiseRead {
            anchor,
            watches,
            notice,
            promised,
        } => super::promise::read_answer(tx, anchor, watches, notice.as_deref(), *promised, now)
            .map(RelayDone::PromiseRead),
        RelayWrite::TakePromiseNotice { relay, id } => {
            super::promise::take_notice(tx, relay, *id).map(RelayDone::PromiseNoticeTaken)
        }
        RelayWrite::FailedTurn {
            relay,
            room,
            target,
            handle,
            inputs,
        } => failed_turn(tx, relay, room, target, handle, inputs, now),
        RelayWrite::FailedMarkTried {
            relay,
            room,
            message,
        } => {
            tx.execute(
                "DELETE FROM read_marks WHERE relay = ?1 AND room = ?2 || ?3 AND message = ?4",
                params![relay, FAILED_ROOM, room, message],
            )?;
            Ok(RelayDone::Done)
        }
        RelayWrite::Answer { .. } | RelayWrite::Question { .. } | RelayWrite::Continue { .. } => {
            write_marks(tx, change, now)
        }
        RelayWrite::State { .. } | RelayWrite::Recall { .. } => write_state(tx, change, now),
        RelayWrite::Keep {
            relay,
            room,
            message,
        } => {
            // Only a request Cataly may still answer is kept, as `answer` takes it: handed to it,
            // not failed, not deleted.
            let kept = tx.execute(
                "UPDATE handoffs SET updated_ms = ?4 WHERE relay = ?1 AND room = ?2 AND message = ?3 \
                 AND target = ?5 AND state IN ('handed', 'delivered', 'in_doubt') \
                 AND answer <> 'dropped'",
                params![relay, room, message, now, inbox::LEAD],
            )?;
            if kept == 0 {
                return Ok(RelayDone::Kept(false));
            }
            tx.execute(
                "UPDATE outbox_parts SET updated_ms = ?4 \
                 WHERE relay = ?1 AND room = ?2 AND source = ?3",
                params![relay, room, message, now],
            )?;
            Ok(RelayDone::Kept(true))
        }
    }
}

// A lane key can be reused even in the same room. Compare the run before
// pinning the hand-off. After that, deleting the allocation revokes it, while
// a reopen of the same conversation can change the run without losing proof.
fn handoff_route<'a>(
    tx: &Transaction<'_>,
    relay: &str,
    room: &str,
    target: &str,
    words: Option<&'a OwnerWords>,
) -> rusqlite::Result<(&'static str, Option<&'a str>)> {
    let Some(OwnerWords::Thread { text, run_id }) = words else {
        return Ok(("handed", None));
    };
    let same = relay == "discord"
        && tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM lanes WHERE key = ?1 AND state <> 'closed' \
             AND thread = 'discord:' || ?2 AND json_extract(record, '$.run_id') = ?3)",
            params![target, room, run_id],
            |r| r.get::<_, bool>(0),
        )?;
    Ok(if same {
        ("handed", Some(text))
    } else {
        ("failed", None)
    })
}

fn write_rows(tx: &Transaction<'_>, change: &RelayWrite, now: i64) -> rusqlite::Result<RelayDone> {
    match change {
        RelayWrite::Bind {
            relay,
            account,
            owner,
        } => bind(tx, relay, account, owner, now),
        RelayWrite::Reset { relay } => reset(tx, relay).map(|()| RelayDone::Done),
        RelayWrite::Baseline {
            relay,
            room,
            position,
            parent,
        } => {
            let below: Option<i64> = tx.query_row(
                "SELECT MIN(seq) - 1 FROM arrival_queue WHERE relay = ?1 AND room = ?2",
                params![relay, room],
                |r| r.get(0),
            )?;
            let position = below.map_or(*position, |b| b.min(*position));
            tx.execute(
                "INSERT OR IGNORE INTO positions (relay, room, position, parent, held, updated_ms) \
                 VALUES (?1, ?2, ?3, ?4, NULL, ?5)",
                params![relay, room, position, parent, now],
            )?;
            Ok(RelayDone::Done)
        }
        RelayWrite::Pass { relay, room, seq } => {
            advance(tx, relay, room, *seq, now).map(|()| RelayDone::Done)
        }
        RelayWrite::Arrive {
            relay,
            position_dedupe,
            room,
            message,
            seq,
            parent,
            raw,
        } => arrive(
            tx,
            (relay, room, message, *seq, parent.as_deref(), raw),
            *position_dedupe,
            now,
        )
        .map(RelayDone::Arrived),
        RelayWrite::Handed {
            relay,
            room,
            message,
            seq,
            target,
            request_id,
            digest,
            words,
        } => {
            let (state, thread_text) = handoff_route(tx, relay, room, target, words.as_ref())?;
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO handoffs (relay, room, message, seq, target, request_id, digest, \
                 state, answer, created_ms, updated_ms, thread_owner_text) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'waiting', ?9, ?9, ?10)",
                params![relay, room, message, seq, target, request_id, digest, state, now, thread_text],
            )?;
            if inserted != 0 && state == "failed" {
                return Ok(RelayDone::ThreadMoved);
            }
            if let Some(OwnerWords::Lead {
                text,
                original_owner_sent_ms,
                superkit_text,
            }) = words
            {
                tx.execute(
                    "INSERT OR IGNORE INTO owed_replies
                     (relay, room, message, admitted_ms, text, original_owner_sent_ms, superkit_text) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        relay,
                        room,
                        message,
                        now,
                        text,
                        original_owner_sent_ms.filter(|_| inserted != 0),
                        superkit_text.as_ref().filter(|_| inserted != 0)
                    ],
                )?;
                // When the owner last wrote, for the away digest (OJ req. 50).
                tx.execute(
                    "INSERT INTO meta (key, value) VALUES ('owner_last_ms', ?1) \
                     ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                    [now.to_string()],
                )?;
            }
            Ok(RelayDone::Done)
        }
        _ => Ok(RelayDone::Done),
    }
}

fn write_superkit(
    tx: &Transaction<'_>,
    change: &RelayWrite,
    now: i64,
) -> rusqlite::Result<RelayDone> {
    let RelayWrite::SuperkitCommand {
        source,
        seq,
        request_id,
        digest,
        setting,
        accepted,
        refused,
    } = change
    else {
        return Err(rusqlite::Error::InvalidQuery);
    };
    let SuperkitSource {
        relay,
        room,
        message,
    } = source;
    let queued: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM arrival_queue WHERE relay = ?1 AND room = ?2 AND message = ?3)",
        params![relay, room, message],
        |r| r.get(0),
    )?;
    if !queued {
        return Ok(RelayDone::Done);
    }
    let parts = if let Some((enabled, sent_ms)) = setting {
        match lead::set_superkit(tx, source, *sent_ms, *enabled, false, now)? {
            LeadDone::Done => accepted,
            LeadDone::Refused(_) => refused,
            LeadDone::Count(_) => return Err(rusqlite::Error::InvalidQuery),
        }
    } else {
        accepted
    };
    write_rows(
        tx,
        &RelayWrite::Handed {
            relay: relay.clone(),
            room: room.clone(),
            message: message.clone(),
            seq: *seq,
            target: SUPERKIT_TARGET.into(),
            request_id: request_id.clone(),
            digest: digest.clone(),
            words: None,
        },
        now,
    )?;
    let outcome = match parts {
        Ok(parts) => {
            write_replies(
                tx,
                &RelayWrite::Outbox {
                    recall: None,
                    relay: relay.clone(),
                    room: room.clone(),
                    source: message.clone(),
                    parts: parts
                        .iter()
                        .map(|(nonce, text)| (nonce.clone(), text.clone(), false))
                        .collect(),
                    to: None,
                    files: None,
                },
                now,
            )?;
            RelayDone::Done
        }
        Err(why) => {
            write_marks(
                tx,
                &RelayWrite::Answer {
                    relay: relay.clone(),
                    room: room.clone(),
                    message: message.clone(),
                    answer: "dropped".into(),
                },
                now,
            )?;
            RelayDone::ControlUnpostable(why.clone())
        }
    };
    write_queue(
        tx,
        &RelayWrite::Finish {
            relay: relay.clone(),
            room: room.clone(),
            message: message.clone(),
            state: Some("delivered".into()),
        },
        now,
    )?;
    Ok(outcome)
}

/// A citation must be in the newest delivery and in the conversation bound to the lead now.
/// Match the transcript identity, not the launch handle, so reopening that conversation works.
pub(super) fn superkit_current(
    tx: &Transaction<'_>,
    source: &SuperkitSource,
    sent_ms: i64,
) -> rusqlite::Result<bool> {
    tx.query_row(
        &format!(
            "SELECT EXISTS (SELECT 1 FROM handoffs h JOIN owed_replies o USING (relay, room, message) \
             JOIN receipts r ON (r.target, r.request_id) = (h.target, h.request_id) \
             JOIN inbox i ON i.id = r.inbox_id \
             JOIN deliveries d ON d.id = i.delivery_id \
             JOIN lead_anchor a ON a.singleton = 1 \
             JOIN lead_bindings b ON (b.handle, b.session_id, b.session_file) = \
                 (a.handle, d.session_id, d.session_file) \
             WHERE h.target = ?1 AND h.relay = ?2 AND h.room = ?3 AND h.message = ?4 \
             AND o.original_owner_sent_ms = ?5 AND o.settled_ms IS NULL \
             AND h.state IN ('handed', 'delivered') AND h.answer = 'waiting' \
             AND i.state IN ('sent', 'delivered') AND d.id = ({}))",
            host::NEWEST_DELIVERY
        ),
        params![inbox::LEAD, source.relay, source.room, source.message, sent_ms],
        |r| r.get(0),
    )
}

/// The same check for the owner's status and, inside the writer's savepoint, for release.
/// Look up only the message the hold names, not every failed hand-off the room has retained.
fn failed_hold<'a>(
    db: &rusqlite::Connection,
    relay: &str,
    room: &str,
    reason: &'a str,
) -> rusqlite::Result<Option<&'a str>> {
    let Some((message, _)) = reason
        .strip_prefix("message ")
        .and_then(|s| s.split_once(": "))
    else {
        return Ok(None);
    };
    let failed: bool = db.query_row(
        "SELECT EXISTS (SELECT 1 FROM arrival_queue q JOIN handoffs h USING (relay, room, message) \
         WHERE q.relay = ?1 AND q.room = ?2 AND q.message = ?3 AND h.state = 'failed')",
        params![relay, room, message],
        |r| r.get(0),
    )?;
    Ok(failed.then_some(message))
}

/// Only the item removed here may advance the room, and never past an older queued item.
fn finish_queue(
    tx: &Transaction<'_>,
    relay: &str,
    room: &str,
    message: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let seq: Option<i64> = tx
        .query_row(
            "DELETE FROM arrival_queue WHERE relay = ?1 AND room = ?2 AND message = ?3 RETURNING seq",
            params![relay, room, message],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(seq) = seq {
        advance(tx, relay, room, seq, now)?;
    }
    Ok(())
}

fn write_queue(tx: &Transaction<'_>, change: &RelayWrite, now: i64) -> rusqlite::Result<RelayDone> {
    match change {
        RelayWrite::Finish {
            relay,
            room,
            message,
            state,
        } => {
            finish_queue(tx, relay, room, message, now)?;
            if let Some(state) = state {
                tx.execute(
                    "UPDATE handoffs SET state = ?4, updated_ms = ?5 WHERE relay = ?1 AND room = ?2 \
                     AND message = ?3",
                    params![relay, room, message, state, now],
                )?;
            }
            Ok(RelayDone::Done)
        }
        RelayWrite::Doubt {
            relay,
            room,
            message,
            state,
            reason,
        } => {
            tx.execute(
                "UPDATE handoffs SET state = ?4, updated_ms = ?5 WHERE relay = ?1 AND room = ?2 AND message = ?3",
                params![relay, room, message, state, now],
            )?;
            if let Some(reason) = reason {
                tx.execute(
                    "UPDATE positions SET held = ?3, updated_ms = ?4 WHERE relay = ?1 AND room = ?2",
                    params![relay, room, reason, now],
                )?;
            }
            Ok(RelayDone::Done)
        }
        RelayWrite::Hold {
            relay,
            room,
            reason,
        } => {
            tx.execute(
                "UPDATE positions SET held = ?3, updated_ms = ?4 WHERE relay = ?1 AND room = ?2",
                params![relay, room, reason, now],
            )?;
            Ok(RelayDone::Done)
        }
        RelayWrite::ReleaseFailed {
            relay,
            room,
            message,
        } => {
            let reason: Option<String> = tx
                .query_row(
                    "SELECT held FROM positions WHERE relay = ?1 AND room = ?2 AND held IS NOT NULL",
                    params![relay, room],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(reason) = reason else {
                return Ok(RelayDone::FailedReleased(false));
            };
            if failed_hold(tx, relay, room, &reason)? != Some(message.as_str()) {
                return Ok(RelayDone::FailedReleased(false));
            }
            tx.execute(
                "UPDATE positions SET held = NULL, updated_ms = ?3 WHERE relay = ?1 AND room = ?2",
                params![relay, room, now],
            )?;
            // Keep the failed hand-off: even a platform redelivery must not send it again.
            finish_queue(tx, relay, room, message, now)?;
            Ok(RelayDone::FailedReleased(true))
        }
        RelayWrite::ReleaseDoubts { only } => release_doubts(tx, only.as_ref(), now),
        RelayWrite::Flag { relay, flag, on } => {
            if *on {
                tx.execute(
                    "INSERT OR IGNORE INTO relay_flags (relay, flag) VALUES (?1, ?2)",
                    params![relay, flag],
                )?;
            } else {
                tx.execute(
                    "DELETE FROM relay_flags WHERE relay = ?1 AND flag = ?2",
                    params![relay, flag],
                )?;
            }
            Ok(RelayDone::Done)
        }
        _ => Ok(RelayDone::Done),
    }
}

/// [`RelayWrite::ReleaseDoubts`]: a room held for a queued hand-off of it in doubt (the hold names
/// its message), or because the lead's transcript could not be searched, loses its hold. Its
/// message stays queued for the relay: one in doubt is told to the lead and finished, never handed
/// again; one with no hand-off yet is decided by the transcript first.
fn release_doubts(
    tx: &Transaction<'_>,
    only: Option<&(String, String)>,
    now: i64,
) -> rusqlite::Result<RelayDone> {
    let held: Vec<(String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT p.relay, p.room FROM positions p WHERE p.held IS NOT NULL \
             AND (?1 IS NULL OR (p.relay = ?1 AND p.room = ?2)) AND ( \
             p.held LIKE 'message %: the lead''s transcript could not be searched%' OR EXISTS ( \
             SELECT 1 FROM arrival_queue q JOIN handoffs h ON h.relay = q.relay \
             AND h.room = q.room AND h.message = q.message \
             WHERE q.relay = p.relay AND q.room = p.room AND h.state = 'in_doubt' \
             AND p.held LIKE 'message ' || q.message || ':%')) \
             ORDER BY p.relay, p.room",
        )?;
        let (relay, room) = only.map(|(relay, room)| (relay, room)).unzip();
        stmt.query_map(params![relay, room], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?
    };
    for (relay, room) in &held {
        tx.execute(
            "UPDATE positions SET held = NULL, updated_ms = ?3 WHERE relay = ?1 AND room = ?2",
            params![relay, room, now],
        )?;
    }
    Ok(RelayDone::Released(held))
}

/// A progress report that could not be delivered before the final was stored is obsolete.
/// Keep the parts and their nonces so repeating the report cannot send them after the final.
fn end_progress(
    tx: &Transaction<'_>,
    relay: &str,
    room: &str,
    message: &str,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE outbox_parts SET state = 'dropped', updated_ms = ?4 WHERE relay = ?1 \
         AND room = ?2 AND source BETWEEN ?3 || ?5 AND ?3 || ?5 || '~' AND state = 'pending'",
        params![relay, room, message, now, PROGRESS_SUFFIX],
    )
    .map(drop)
}

/// A late final with no earlier answer stored is the first answer. Progress never
/// reopens an abandoned hand-off for controls, approvals or automatic turn answers.
fn begin_reply(
    tx: &Transaction<'_>,
    relay: &str,
    room: &str,
    source: &str,
    existing: i64,
    now: i64,
) -> rusqlite::Result<()> {
    if let Some((message, _)) = source.rsplit_once(FINAL_SUFFIX) {
        return end_progress(tx, relay, room, message, now);
    }
    if !source.contains('~') {
        let posting = tx.execute(
            "UPDATE handoffs SET answer = 'posting', updated_ms = ?4 WHERE relay = ?1 AND room = ?2 \
             AND message = ?3 AND (answer = 'waiting' OR (answer = 'abandoned' AND ?5 = 0))",
            params![relay, room, source, now, existing],
        )?;
        if posting != 0 {
            end_progress(tx, relay, room, source, now)?;
        }
    }
    Ok(())
}

/// The replacement for an uncertain answer has its own source. Settle once, with its
/// last confirmation, whether the tool is still waiting or the hub has restarted.
fn settle_replacement(
    tx: &Transaction<'_>,
    relay: &str,
    room: &str,
    message: &str,
    source: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let posted = tx.execute(
        "UPDATE handoffs SET answer = 'posted', updated_ms = ?4 WHERE relay = ?1 AND room = ?2 \
         AND message = ?3 AND target = ?6 AND answer = 'abandoned' \
         AND NOT EXISTS (SELECT 1 FROM outbox_parts WHERE relay = ?1 AND room = ?2 \
                         AND source = ?5 AND state != 'confirmed')",
        params![relay, room, message, now, source, inbox::LEAD],
    )?;
    if posted != 0 {
        tx.execute(
            "UPDATE owed_replies SET settled_ms = ?4 WHERE relay = ?1 AND room = ?2 \
             AND message = ?3 AND settled_ms IS NULL",
            params![relay, room, message, now],
        )?;
    }
    Ok(())
}

fn write_replies(
    tx: &Transaction<'_>,
    change: &RelayWrite,
    now: i64,
) -> rusqlite::Result<RelayDone> {
    match change {
        RelayWrite::Outbox {
            recall,
            relay,
            room,
            source,
            parts,
            to,
            files,
        } => {
            if let Some(message) = source.strip_suffix(RESTART_RESULT_SUFFIX)
                && !restart_result_allowed(tx, relay, room, message)?
            {
                return Ok(RelayDone::Done);
            }
            let existing: i64 = tx.query_row(
                "SELECT COUNT(*) FROM outbox_parts WHERE relay = ?1 AND room = ?2 AND source = ?3",
                params![relay, room, source],
                |r| r.get(0),
            )?;
            if existing == 0 {
                let mut insert = tx.prepare_cached(
                    "INSERT INTO outbox_parts (relay, room, source, idx, text, nonce, destination, \
                     state, created_ms, updated_ms, files, newline_after) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?8, 'pending', ?7, ?7, ?9, ?10)",
                )?;
                for (idx, (nonce, text, newline_after)) in parts.iter().enumerate() {
                    // Only the first part names a room. The rest follow the last attempted part.
                    insert.execute(params![
                        relay,
                        room,
                        source,
                        i64::try_from(idx).unwrap_or(i64::MAX),
                        text,
                        nonce,
                        now,
                        to.as_ref().filter(|_| idx == 0),
                        files.as_ref().filter(|_| idx + 1 == parts.len()),
                        newline_after,
                    ])?;
                }
                if let Some(entry) = recall.as_ref().filter(|_| !parts.is_empty()) {
                    entry.answer(tx, relay, room, now)?;
                }
            }
            begin_reply(tx, relay, room, source, existing, now)?;
            Ok(RelayDone::Done)
        }
        RelayWrite::PartState {
            relay,
            room,
            source,
            idx,
            destination,
            uncertain,
        } => {
            tx.execute(
                "UPDATE outbox_parts SET destination = ?5, \
                 retry_done = CASE WHEN ?6 = 0 THEN 0 WHEN uncertain = 1 THEN 1 ELSE retry_done END, \
                 attempted_ms = CASE WHEN ?6 = 0 THEN NULL ELSE COALESCE(attempted_ms, ?7) END, \
                 uncertain = ?6, updated_ms = ?7 \
                 WHERE relay = ?1 AND room = ?2 AND source = ?3 AND idx = ?4 AND state = 'pending'",
                params![relay, room, source, idx, destination, uncertain, now],
            )?;
            Ok(RelayDone::Done)
        }
        RelayWrite::PartDone {
            relay,
            room,
            source,
            idx,
            remote,
            linked,
        } => {
            tx.execute(
                "UPDATE outbox_parts SET state = 'confirmed', remote = ?5, linked = ?6, updated_ms = ?7, uncertain = 0 \
                 WHERE relay = ?1 AND room = ?2 AND source = ?3 AND idx = ?4",
                params![relay, room, source, idx, remote, linked, now],
            )?;
            if let Some((message, _)) = source.rsplit_once(FINAL_SUFFIX) {
                settle_replacement(tx, relay, room, message, source, now)?;
            }
            // A follow-up has no hand-off or obligation under its own source.
            if source.contains('~') {
                return Ok(RelayDone::Done);
            }
            tx.execute(
                "UPDATE handoffs SET answer = CASE WHEN EXISTS (SELECT 1 FROM outbox_parts \
                 WHERE relay = ?1 AND room = ?2 AND source = ?3 AND uncertain = 1) \
                 THEN 'abandoned' ELSE 'posted' END, updated_ms = ?4 WHERE relay = ?1 AND room = ?2 \
                 AND message = ?3 AND NOT EXISTS (SELECT 1 FROM outbox_parts WHERE relay = ?1 \
                 AND room = ?2 AND source = ?3 AND state = 'pending')",
                params![relay, room, source, now],
            )?;
            settle(tx, relay, room, source, now).map(|()| RelayDone::Done)
        }
        _ => Ok(RelayDone::Done),
    }
}

/// Only a new turn immediately after the stored parts can extend an open answer.
fn can_continue(
    tx: &Transaction<'_>,
    relay: &str,
    room: &str,
    source: &str,
    turn: i64,
    start: i64,
) -> rusqlite::Result<bool> {
    let (last_idx, last_turn, open): (Option<i64>, Option<i64>, bool) = tx.query_row(
        "SELECT MAX(idx), MAX(turn), EXISTS (SELECT 1 FROM handoffs WHERE relay = ?1 \
         AND room = ?2 AND message = ?3 AND answer IN ('posting', 'posted', 'abandoned')) \
         FROM outbox_parts WHERE relay = ?1 AND room = ?2 AND source = ?3",
        params![relay, room, source],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    Ok(open && last_turn.is_some_and(|t| t < turn) && last_idx == start.checked_sub(1))
}

/// Check the receipt in the write itself. A concurrent answer or deletion wins over
/// a late failure, and one delivery can contain several messages from different rooms.
fn failed_turn(
    tx: &Transaction<'_>,
    relay: &str,
    room: &str,
    target: &str,
    handle: &str,
    inputs: &[String],
    now: i64,
) -> rusqlite::Result<RelayDone> {
    let batches = serde_json::to_string(inputs)
        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    let mut stmt = tx.prepare(
        "UPDATE handoffs AS h SET answer = 'abandoned', updated_ms = ?6 \
         WHERE relay = ?1 AND room = ?2 AND target = ?3 AND answer = 'waiting' \
         AND state IN ('handed', 'delivered') AND EXISTS ( \
           SELECT 1 FROM receipts r JOIN inbox i ON i.id = r.inbox_id \
           WHERE r.target = h.target AND r.request_id = h.request_id AND r.session = ?4 \
           AND i.owner = 1 AND i.delivery_id IN (SELECT value FROM json_each(?5))) \
         RETURNING message",
    )?;
    let messages = stmt
        .query_map(params![relay, room, target, handle, batches, now], |r| {
            r.get(0)
        })?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    for message in &messages {
        tx.execute(
            "INSERT INTO read_marks (relay, room, message, at_ms) VALUES (?1, ?2 || ?3, ?4, ?5)",
            params![relay, FAILED_ROOM, room, message, now],
        )?;
    }
    Ok(RelayDone::FailedMessages(messages))
}

fn write_marks(tx: &Transaction<'_>, change: &RelayWrite, now: i64) -> rusqlite::Result<RelayDone> {
    match change {
        RelayWrite::Answer {
            relay,
            room,
            message,
            answer,
        } => {
            if answer == "abandoned" {
                tx.execute(
                    "UPDATE outbox_parts SET state = 'dropped', retry_done = 1, updated_ms = ?4 \
                     WHERE relay = ?1 AND room = ?2 AND source = ?3 AND state = 'pending' AND uncertain = 1",
                    params![relay, room, message, now],
                )?;
            }
            if answer == "dropped" {
                tx.execute(
                    "UPDATE outbox_parts SET state = 'dropped', updated_ms = ?4 WHERE relay = ?1 \
                     AND room = ?2 AND source = ?3 AND state = 'pending'",
                    params![relay, room, message, now],
                )?;
            }
            // An unsafe part is terminal, not its suffix. Keep the delivery in the
            // ordered posting queue until no part is pending. PartDone preserves doubt.
            tx.execute(
                "UPDATE handoffs SET answer = CASE WHEN ?4 = 'abandoned' AND EXISTS (\
                   SELECT 1 FROM outbox_parts WHERE relay = ?1 AND room = ?2 AND source = ?3 \
                   AND state = 'pending') THEN 'posting' ELSE ?4 END, updated_ms = ?5 \
                 WHERE relay = ?1 AND room = ?2 AND message = ?3",
                params![relay, room, message, answer, now],
            )?;
            // A joined request settles with the confirmed combined reply.
            if answer == "posted" {
                end_progress(tx, relay, room, message, now)?;
                tx.execute(
                    "UPDATE owed_replies SET settled_ms = ?4 WHERE relay = ?1 AND room = ?2 \
                     AND message = ?3 AND settled_ms IS NULL",
                    params![relay, room, message, now],
                )?;
            }
            Ok(RelayDone::Done)
        }
        RelayWrite::Question {
            relay,
            room,
            message,
            open,
        } => {
            if *open {
                tx.execute(
                    "INSERT OR IGNORE INTO open_questions (relay, room, message, created_ms) \
                     VALUES (?1, ?2, ?3, ?4)",
                    params![relay, room, message, now],
                )?;
            } else {
                tx.execute(
                    "DELETE FROM open_questions WHERE relay = ?1 AND room = ?2 AND message = ?3",
                    params![relay, room, message],
                )?;
            }
            Ok(RelayDone::Done)
        }
        RelayWrite::Continue {
            recall,
            relay,
            room,
            source,
            turn,
            start,
            parts,
        } => {
            if parts.is_empty() || !can_continue(tx, relay, room, source, *turn, *start)? {
                return Ok(RelayDone::Done);
            }
            for (i, (nonce, text, newline_after)) in parts.iter().enumerate() {
                tx.execute(
                    "INSERT INTO outbox_parts (relay, room, source, idx, text, nonce, state, turn, \
                     created_ms, updated_ms, newline_after) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending', ?7, ?8, ?8, ?9)",
                    params![
                        relay,
                        room,
                        source,
                        start.saturating_add(i64::try_from(i).unwrap_or(i64::MAX)),
                        text,
                        nonce,
                        turn,
                        now,
                        newline_after,
                    ],
                )?;
            }
            if let Some(entry) = recall {
                entry.answer(tx, relay, room, now)?;
            }
            tx.execute(
                "UPDATE handoffs SET answer = 'posting', updated_ms = ?4 WHERE relay = ?1 AND room = ?2 \
                 AND message = ?3 AND answer IN ('posted', 'abandoned')",
                params![relay, room, source, now],
            )?;
            Ok(RelayDone::Done)
        }
        _ => Ok(RelayDone::Done),
    }
}

/// Retention (DISC-IN req. 52, DISC-OUT req. 29, 34).
pub(super) fn maintain(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<()> {
    let old = now - KEEP_MS;
    // Ordinary thread hand-offs stay 'waiting'. Every 'posting' hand-off, including
    // a category reply, still owns an outbox that must be resumed.
    // An interrupted turn or uncertain final may have left an 'abandoned' request.
    // Its progress receipt still needs the original lead route until final settlement.
    tx.execute(
        "WITH watched(ref) AS (SELECT CASE WHEN json_valid(doc) THEN \
         CASE WHEN kind = ?2 THEN json_extract(doc, '$.message') ELSE \
         json_extract(doc, '$.relay') || ':' || json_extract(doc, '$.room') || '/' || \
         json_extract(doc, '$.message') END END FROM coord WHERE kind IN (?2, ?3)) \
         DELETE FROM handoffs AS h WHERE h.updated_ms < ?1 AND h.state = 'delivered' \
         AND h.answer <> 'posting' AND (h.target <> ?4 OR h.answer <> 'waiting') \
         AND (h.thread_owner_text IS NULL OR NOT EXISTS (\
             SELECT 1 FROM receipts r JOIN inbox i ON i.id = r.inbox_id \
             AND i.target = r.target AND i.created_ms = r.created_ms \
             WHERE r.target = h.target AND r.request_id = h.request_id AND i.state = 'delivered')) \
         AND NOT EXISTS (SELECT 1 FROM arrival_queue q \
         WHERE q.relay = h.relay AND q.room = h.room AND q.message = h.message) \
         AND NOT EXISTS (SELECT 1 FROM outbox_parts p WHERE p.relay = h.relay AND p.room = h.room \
                        AND p.source = h.message || ?5 AND p.state = 'pending') \
         AND NOT EXISTS (SELECT 1 FROM outbox_parts p WHERE p.relay = h.relay AND p.room = h.room \
                         AND p.source BETWEEN h.message || ?6 AND h.message || ?6 || '~' \
                         AND (p.state = 'pending' OR (h.target = ?4 AND h.answer = 'abandoned' \
                              AND EXISTS (SELECT 1 FROM owed_replies o WHERE o.relay = h.relay \
                                          AND o.room = h.room AND o.message = h.message AND o.settled_ms IS NULL)))) \
         AND NOT EXISTS (SELECT 1 FROM outbox_parts p WHERE p.relay = h.relay AND p.room = h.room \
                         AND p.source BETWEEN h.message || ?7 AND h.message || ?7 || '~' AND p.state = 'pending') \
         AND EXISTS (SELECT 1 FROM positions p WHERE p.relay = h.relay AND p.room = h.room \
         AND p.position >= h.seq) \
         AND h.relay || ':' || h.room || '/' || h.message \
         NOT IN (SELECT ref FROM watched WHERE ref IS NOT NULL)",
        params![
            old,
            super::coord::TIMER,
            super::coord::PROMISE,
            inbox::LEAD,
            RESTART_RESULT_SUFFIX,
            PROGRESS_SUFFIX,
            FINAL_SUFFIX
        ],
    )?;
    // Routing can outlive the proof. Only a queued 'handed' row can retry.
    // Host retention runs first and keeps open or recently delivered inbox
    // rows. Admission timestamps distinguish reused inbox row IDs.
    tx.execute(
        "UPDATE handoffs AS h SET thread_owner_text = NULL \
         WHERE h.thread_owner_text IS NOT NULL AND h.updated_ms < ?1 \
         AND (h.state <> 'handed' OR NOT EXISTS (\
             SELECT 1 FROM arrival_queue q WHERE q.relay = h.relay \
             AND q.room = h.room AND q.message = h.message)) \
         AND NOT EXISTS (SELECT 1 FROM receipts r JOIN inbox i ON i.id = r.inbox_id \
             AND i.target = r.target AND i.created_ms = r.created_ms \
             WHERE r.target = h.target AND r.request_id = h.request_id AND i.state <> 'failed')",
        [old],
    )?;
    // A surviving hand-off needs the answer's route and every follow-up's deduplication key.
    // As in outbox_posted_part, only a follow-up suffix contains '~', never the message ID.
    tx.execute(
        "DELETE FROM outbox_parts AS p WHERE p.updated_ms < ?1 \
         AND NOT EXISTS (SELECT 1 FROM outbox_parts o WHERE o.relay = p.relay AND o.room = p.room \
                         AND o.source = p.source AND o.state = 'pending') \
         AND NOT EXISTS (SELECT 1 FROM handoffs h WHERE h.relay = p.relay AND h.room = p.room \
                         AND h.message = CASE WHEN instr(p.source, '~') > 0 \
                         THEN substr(p.source, 1, instr(p.source, '~') - 1) ELSE p.source END) \
         AND NOT EXISTS (SELECT 1 FROM owed_replies o WHERE o.relay = p.relay AND o.room = p.room \
                         AND o.message = substr(p.source, 1, instr(p.source, ?2) - 1) \
                         AND instr(p.source, ?2) > 0 AND o.settled_ms IS NULL)",
        params![old, PROGRESS_SUFFIX],
    )?;
    super::promise::maintain(tx, old)?;
    lead::prune_answer_bounds(tx)?;
    tx.execute("DELETE FROM read_marks WHERE at_ms < ?1", [old])?;
    tx.execute(
        &format!(
            "DELETE FROM owed_replies AS o WHERE NOT ({OWED_OUTSTANDING}) \
             AND rowid NOT IN (SELECT rowid FROM owed_replies ORDER BY admitted_ms DESC LIMIT ?1)"
        ),
        [OWED_KEEP],
    )
    .map(drop)
}

fn restart_result_allowed(
    conn: &rusqlite::Connection,
    relay: &str,
    room: &str,
    message: &str,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM restart_follow_ups WHERE relay = ?1 AND room = ?2 \
                        AND message = ?3 AND inbox_id IS NOT NULL)",
        params![relay, room, message],
        |r| r.get(0),
    )
}

impl Reads {
    pub(crate) fn restart_result_allowed(
        &self,
        relay: &str,
        room: &str,
        message: &str,
    ) -> rusqlite::Result<bool> {
        restart_result_allowed(&self.0, relay, room, message)
    }

    /// Restart results ready to post or retry beside the ordinary reply outbox.
    pub(crate) fn restart_results_pending(&self, relay: &str) -> rusqlite::Result<Vec<HandoffRow>> {
        let mut stmt = self.0.prepare(&format!(
            "SELECT {HANDOFF_COLUMNS} FROM restart_follow_ups f JOIN handoffs USING (relay, room, message) \
             WHERE relay = ?1 AND f.inbox_id IS NOT NULL AND EXISTS (SELECT 1 FROM outbox_parts p \
             WHERE p.relay = f.relay AND p.room = f.room AND p.source = f.message || ?2 AND p.state = 'pending') \
             ORDER BY created_ms, seq"
        ))?;
        stmt.query_map(params![relay, RESTART_RESULT_SUFFIX], handoff_from_row)?
            .collect()
    }

    pub(crate) fn failed_hold<'a>(
        &self,
        relay: &str,
        room: &str,
        reason: &'a str,
    ) -> rusqlite::Result<Option<&'a str>> {
        failed_hold(&self.0, relay, room, reason)
    }

    pub(crate) fn positions(&self, relay: &str) -> rusqlite::Result<Vec<PositionRow>> {
        let mut stmt = self.0.prepare(&format!(
            "SELECT {POSITION_COLUMNS} FROM positions WHERE relay = ?1 ORDER BY room"
        ))?;
        stmt.query_map([relay], position_from_row)?.collect()
    }

    /// The queue's order, lowest message first (DISC-IN req. 26), without the messages.
    pub(crate) fn queue_keys(&self, relay: &str) -> rusqlite::Result<Vec<QueueKey>> {
        let mut stmt = self.0.prepare(
            "SELECT room, message, seq FROM arrival_queue WHERE relay = ?1 ORDER BY seq, id",
        )?;
        stmt.query_map([relay], |r| {
            Ok(QueueKey {
                room: r.get(0)?,
                message: r.get(1)?,
                seq: r.get(2)?,
            })
        })?
        .collect()
    }

    /// One queued message; `None` once it left the queue.
    pub(crate) fn queue_row(
        &self,
        relay: &str,
        room: &str,
        message: &str,
    ) -> rusqlite::Result<Option<QueueRow>> {
        self.0
            .query_row(
                &format!(
                    "SELECT {QUEUE_COLUMNS} FROM arrival_queue \
                     WHERE relay = ?1 AND room = ?2 AND message = ?3"
                ),
                params![relay, room, message],
                queue_from_row,
            )
            .optional()
    }

    /// Time here is admission to this hub, not the original message time during catch-up.
    pub(crate) fn queue_summary(&self, relay: &str) -> rusqlite::Result<(i64, Option<i64>)> {
        self.0
            .prepare_cached("SELECT COUNT(*), MIN(created_ms) FROM arrival_queue WHERE relay = ?1")?
            .query_row([relay], |r| Ok((r.get(0)?, r.get(1)?)))
    }

    /// Whether any message waits in the queue.
    pub(crate) fn queue_waiting(&self, relay: &str) -> rusqlite::Result<bool> {
        self.0.query_row(
            "SELECT EXISTS (SELECT 1 FROM arrival_queue WHERE relay = ?1)",
            [relay],
            |r| r.get(0),
        )
    }

    /// Decision 15 for a live arrival: the room's position when an `Arrive` of this message would
    /// queue it now and nothing of it is stored yet (no queue item, no hand-off), else `None`. The
    /// room must already have a position and not be held, so a crash before the arrival commits
    /// leaves the message to the catch-up read.
    pub(crate) fn arrives_at_once(
        &self,
        relay: &str,
        room: &str,
        message: &str,
        seq: i64,
        bytes: usize,
    ) -> rusqlite::Result<Option<i64>> {
        let found: Option<(i64, Option<String>)> = self
            .0
            .query_row(
                "SELECT position, held FROM positions WHERE relay = ?1 AND room = ?2",
                params![relay, room],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((position, None)) = found else {
            return Ok(None);
        };
        if position >= seq {
            return Ok(None);
        }
        let (known, used): (bool, i64) = self.0.query_row(
            "SELECT EXISTS (SELECT 1 FROM handoffs WHERE relay = ?1 AND room = ?2 AND message = ?3) \
             OR EXISTS (SELECT 1 FROM arrival_queue WHERE relay = ?1 AND room = ?2 AND message = ?3), \
             (SELECT COALESCE(SUM(bytes), 0) FROM arrival_queue WHERE relay = ?1)",
            params![relay, room, message],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let bytes = i64::try_from(bytes).unwrap_or(i64::MAX);
        Ok((!known && used.saturating_add(bytes) <= QUEUE_CAP_BYTES).then_some(position))
    }

    /// The relay's state document.
    pub(crate) fn relay_state(&self, relay: &str) -> rusqlite::Result<Option<String>> {
        self.0
            .query_row(
                "SELECT doc FROM relay_state WHERE relay = ?1",
                [relay],
                |r| r.get(0),
            )
            .optional()
    }

    /// The newest `limit` earlier-conversation rows of a space since `since_ms`, newest first.
    pub(crate) fn recall(
        &self,
        relay: &str,
        space: &str,
        since_ms: i64,
        limit: u32,
    ) -> rusqlite::Result<Vec<RecallRow>> {
        let mut stmt = self.0.prepare(
            "SELECT at_ms, who, conversation, message, text FROM recall \
             WHERE relay = ?1 AND space = ?2 AND at_ms >= ?3 ORDER BY at_ms DESC, id DESC LIMIT ?4",
        )?;
        stmt.query_map(params![relay, space, since_ms, limit], |r| {
            Ok(RecallRow {
                at_ms: r.get(0)?,
                who: r.get(1)?,
                conversation: r.get(2)?,
                message: r.get(3)?,
                text: r.get(4)?,
            })
        })?
        .collect()
    }

    pub(crate) fn flag(&self, relay: &str, flag: &str) -> rusqlite::Result<bool> {
        self.0.query_row(
            "SELECT EXISTS (SELECT 1 FROM relay_flags WHERE relay = ?1 AND flag = ?2)",
            params![relay, flag],
            |r| r.get(0),
        )
    }

    pub(crate) fn handoff(
        &self,
        relay: &str,
        room: &str,
        message: &str,
    ) -> rusqlite::Result<Option<HandoffRow>> {
        self.0
            .query_row(
                &format!(
                    "SELECT {HANDOFF_COLUMNS} FROM handoffs WHERE relay = ?1 AND room = ?2 AND message = ?3"
                ),
                params![relay, room, message],
                handoff_from_row,
            )
            .optional()
    }

    /// The owner's own words of a message handed off to `target`, and when it was admitted: the
    /// proof an owner-bound lead op cites (plan §7). `None` when no such hand-off exists; the text
    /// is empty when the owner wrote nothing of his own (a forward, an attachment alone).
    pub(crate) fn owner_word(
        &self,
        relay: &str,
        room: &str,
        message: &str,
        target: &str,
    ) -> rusqlite::Result<Option<(String, i64)>> {
        self.0
            .query_row(
                "SELECT o.text, o.admitted_ms FROM handoffs h JOIN owed_replies o \
                 ON o.relay = h.relay AND o.room = h.room AND o.message = h.message \
                 WHERE h.relay = ?1 AND h.room = ?2 AND h.message = ?3 AND h.target = ?4 \
                 AND h.state IN ('handed', 'delivered')",
                params![relay, room, message, target],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
    }

    /// Only the original direct route can supply the text. The relay records its target
    /// before delivery, so require the owner's confirmed inbox entry for that exact request.
    pub(crate) fn thread_owner_word(
        &self,
        relay: &str,
        room: &str,
        message: &str,
        key: &str,
    ) -> rusqlite::Result<Option<(String, i64)>> {
        self.0
            .query_row(
                "SELECT h.thread_owner_text, h.created_ms, r.digest, i.text FROM handoffs h \
                 JOIN receipts r ON r.target = h.target AND r.request_id = h.request_id \
                 JOIN inbox i ON i.id = r.inbox_id AND i.target = h.target AND i.created_ms = r.created_ms \
                 JOIN lanes l ON l.key = h.target AND l.thread = 'discord:' || h.room \
                 WHERE h.relay = 'discord' AND h.relay = ?1 AND h.room = ?2 AND h.message = ?3 AND h.target = ?4 \
                 AND h.state IN ('handed', 'delivered') AND h.thread_owner_text IS NOT NULL \
                 AND i.owner = 1 AND i.sender = 'owner' AND i.state = 'delivered'",
                params![relay, room, message, key],
                |r| {
                    // Retention can remove an inbox row before an open receipt. SQLite
                    // may reuse its ID; the receipt must still match the delivered envelope.
                    let digest = inbox::prompt_digest("owner", &r.get::<_, String>(3)?);
                    if digest != r.get::<_, String>(2)? {
                        return Ok(None);
                    }
                    Ok(Some((r.get(0)?, r.get(1)?)))
                },
            )
            .optional()
            .map(Option::flatten)
    }

    /// An original, platform-authenticated owner message eligible to authorize a control.
    /// Legacy owed replies and messages containing examples never carry this proof.
    pub(crate) fn original_owner_word(
        &self,
        relay: &str,
        room: &str,
        message: &str,
    ) -> rusqlite::Result<Option<(String, i64, i64)>> {
        self.0
            .query_row(
                "SELECT COALESCE(o.superkit_text, o.text), o.original_owner_sent_ms, o.admitted_ms \
                 FROM handoffs h JOIN owed_replies o USING (relay, room, message) \
                 WHERE h.relay = ?1 AND h.room = ?2 AND h.message = ?3 AND h.target = ?4 \
                 AND h.state IN ('handed', 'delivered') AND o.original_owner_sent_ms IS NOT NULL",
                params![relay, room, message, inbox::LEAD],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
    }

    /// A proposal is one exact, confirmed answer part. Bind the actual destination, including
    /// any thread the answer followed, not just the room the owner asked in.
    pub(crate) fn guidance_destination(
        &self,
        relay: &str,
        room: &str,
        request: &str,
        text: &str,
    ) -> rusqlite::Result<Option<String>> {
        self.0
            .query_row(
                "SELECT destination FROM outbox_parts WHERE relay = ?1 AND room = ?2 \
                 AND (source = ?3 OR source BETWEEN ?3 || '~' AND ?3 || '~~') AND idx = 0 \
                 AND state = 'confirmed' AND destination IS NOT NULL AND text = ?4",
                params![relay, room, request, text],
                |r| r.get(0),
            )
            .optional()
    }

    /// Another selection for this proposal at or after the cited one invalidates it.
    /// Equal platform times cannot prove which selection was last.
    pub(crate) fn guidance_superseded(
        &self,
        relay: &str,
        room: &str,
        message: &str,
        sent_ms: i64,
        prefix: &str,
    ) -> rusqlite::Result<bool> {
        self.0.query_row(
            "SELECT EXISTS (SELECT 1 FROM owed_replies WHERE relay = ?1 AND room = ?2 \
             AND message != ?3 AND original_owner_sent_ms >= ?4 \
             AND instr(ltrim(COALESCE(superkit_text, text)), ?5) = 1)",
            params![relay, room, message, sent_ms, prefix],
            |r| r.get(0),
        )
    }

    pub(crate) fn controls_posting(&self, relay: &str) -> rusqlite::Result<Vec<HandoffRow>> {
        let mut stmt = self.0.prepare(&format!(
            "SELECT {HANDOFF_COLUMNS} FROM handoffs WHERE relay = ?1 AND target = ?2 \
             AND state = 'delivered' AND answer = 'posting' ORDER BY created_ms, seq"
        ))?;
        stmt.query_map(params![relay, SUPERKIT_TARGET], handoff_from_row)?
            .collect()
    }

    /// Hand-offs to the lead whose answer is still to be read or posted, oldest first. A lane
    /// answers in its own thread, so its hand-offs never get a lead answer. One in doubt counts
    /// only while an answer the lead gave to it is being posted.
    pub(crate) fn answers_open(&self, relay: &str) -> rusqlite::Result<Vec<HandoffRow>> {
        let mut stmt = self.0.prepare(&format!(
            "SELECT {HANDOFF_COLUMNS} FROM handoffs h WHERE relay = ?1 AND target = ?2 AND {OPEN_ANSWER} \
             ORDER BY created_ms, seq"
        ))?;
        stmt.query_map(params![relay, inbox::LEAD], handoff_from_row)?
            .collect()
    }

    /// Pending progress and replacement final reports retain their own sources.
    pub(crate) fn report_pending(
        &self,
        relay: &str,
    ) -> rusqlite::Result<Vec<(HandoffRow, String, bool)>> {
        // Group pending sources first, then look up one exact hand-off per report. Joining
        // on a variable-length prefix would compare every part with every request in its room.
        let mut stmt = self.0.prepare_cached(
            "SELECT h.room, h.message, h.seq, h.target, h.request_id, h.digest, h.state, h.answer, \
             h.created_ms, p.source FROM (\
                 SELECT room, source, MIN(created_ms) AS created_ms FROM outbox_parts \
                 WHERE relay = ?1 AND (instr(source, ?2) > 0 OR instr(source, ?3) > 0) \
                 AND state = 'pending' GROUP BY room, source\
             ) p CROSS JOIN handoffs h ON h.relay = ?1 AND h.room = p.room \
             AND h.message = substr(p.source, 1, instr(p.source, '~') - 1) \
             WHERE h.target = ?4 AND h.state IN ('handed', 'delivered', 'in_doubt') \
             ORDER BY p.created_ms, h.seq",
        )?;
        stmt.query_map(
            params![relay, PROGRESS_SUFFIX, FINAL_SUFFIX, inbox::LEAD],
            |r| {
                let source: String = r.get(9)?;
                let final_report = source.contains(FINAL_SUFFIX);
                Ok((handoff_from_row(r)?, source, final_report))
            },
        )?
        .collect()
    }

    pub(crate) fn replacement_pending(
        &self,
        relay: &str,
        room: &str,
        message: &str,
    ) -> rusqlite::Result<bool> {
        self.0.query_row(
            "SELECT EXISTS (SELECT 1 FROM outbox_parts WHERE relay = ?1 AND room = ?2 \
             AND source BETWEEN ?3 || ?4 AND ?3 || ?4 || '~' AND state = 'pending')",
            params![relay, room, message, FINAL_SUFFIX],
            |r| r.get(0),
        )
    }

    /// `Some(true)` for a confirmed final, also one a later turn failed after, `Some(false)`
    /// while it may still post, `None` when the joined target is no longer answerable by this
    /// session or has been let go.
    pub(crate) fn joined_answer(
        &self,
        relay: &str,
        room: &str,
        message: &str,
        target: &str,
    ) -> rusqlite::Result<Option<bool>> {
        let state = self
            .0
            .query_row(
                &format!(
                    "SELECT answer, {ORIGINAL_POSTED} FROM handoffs h WHERE relay = ?1 AND room = ?2 \
                     AND message = ?3 AND target = ?4 AND state IN ('handed', 'delivered', 'in_doubt')"
                ),
                params![relay, room, message, target],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<bool>>(1)?)),
            )
            .optional()?;
        match state
            .as_ref()
            .map(|(answer, original)| (answer.as_str(), *original))
        {
            Some(("waiting", _)) => Ok(Some(false)),
            Some(("posting", original)) => Ok(original),
            Some(("abandoned", _)) if self.replacement_pending(relay, room, message)? => {
                Ok(Some(false))
            }
            Some(("posted", _) | ("abandoned", Some(true))) => Ok(Some(true)),
            _ => Ok(None),
        }
    }

    pub(crate) fn has_progress(
        &self,
        relay: &str,
        room: &str,
        message: &str,
    ) -> rusqlite::Result<bool> {
        self.0.query_row(
            "SELECT EXISTS (SELECT 1 FROM owed_replies WHERE relay = ?1 AND room = ?2 \
             AND message = ?3 AND settled_ms IS NULL AND EXISTS (SELECT 1 FROM outbox_parts \
             WHERE relay = ?1 AND room = ?2 AND source BETWEEN ?3 || ?4 AND ?3 || ?4 || '~'))",
            params![relay, room, message, PROGRESS_SUFFIX],
            |r| r.get(0),
        )
    }

    /// An external reply can have finished posting before the lane watch sees the turn end.
    /// Keep completed hand-offs from this turn, not every reply retained for a week.
    pub(crate) fn has_external_handoff(
        &self,
        relay: &str,
        target: &str,
        own: Option<&str>,
        after: i64,
    ) -> rusqlite::Result<bool> {
        self.0.query_row(
            "SELECT EXISTS(SELECT 1 FROM handoffs WHERE relay = ?1 AND target = ?2 \
             AND room IS NOT ?3 AND (answer IN ('waiting', 'posting') OR updated_ms >= ?4))",
            params![relay, target, own, after],
            |r| r.get(0),
        )
    }

    /// Read all category requests together. A stored reply can outlive the work session;
    /// an ordinary thread hand-off stays `waiting` but is not a category request.
    pub(crate) fn work_answers_open(&self, relay: &str) -> rusqlite::Result<Vec<HandoffRow>> {
        let mut stmt = self.0.prepare(&format!(
            "SELECT {HANDOFF_COLUMNS} FROM handoffs h WHERE relay = ?1 AND {OPEN_ANSWER} \
             AND target NOT IN (?2, ?3) AND (answer = 'posting' OR EXISTS (\
                 SELECT 1 FROM lanes l WHERE l.key = h.target AND l.thread IS NOT (?1 || ':' || h.room))) \
             ORDER BY created_ms, seq"
        ))?;
        stmt.query_map(
            params![relay, inbox::LEAD, SUPERKIT_TARGET],
            handoff_from_row,
        )?
        .collect()
    }

    /// The answers being posted, of every answerer, oldest request first.
    pub(crate) fn answers_posting(&self, relay: &str) -> rusqlite::Result<Vec<HandoffRow>> {
        let mut stmt = self.0.prepare(&format!(
            "SELECT {HANDOFF_COLUMNS} FROM handoffs WHERE relay = ?1 AND target <> ?2 \
             AND answer = 'posting' AND state IN ('handed', 'delivered', 'in_doubt') \
             ORDER BY created_ms, seq"
        ))?;
        stmt.query_map(params![relay, SUPERKIT_TARGET], handoff_from_row)?
            .collect()
    }

    /// The newest hand-off to `target` with an answer stored: only the last request's turns can
    /// still go on, as the next input ends them.
    pub(crate) fn answer_newest(
        &self,
        relay: &str,
        target: &str,
    ) -> rusqlite::Result<Option<HandoffRow>> {
        self.0
            .query_row(
                &format!(
                    "SELECT {HANDOFF_COLUMNS} FROM handoffs WHERE relay = ?1 AND target = ?2 \
                     AND answer IN ('posting', 'posted', 'abandoned') AND state IN ('handed', 'delivered') \
                     ORDER BY created_ms DESC, seq DESC LIMIT 1"
                ),
                params![relay, target],
                handoff_from_row,
            )
            .optional()
    }

    /// Whether an owner message in `room` was admitted after `since_ms`: a phone escalation for a
    /// question asked there is dropped once he answers in that room.
    pub(crate) fn owner_spoke_since(
        &self,
        relay: &str,
        room: &str,
        since_ms: i64,
    ) -> rusqlite::Result<bool> {
        self.0.query_row(
            "SELECT EXISTS(SELECT 1 FROM owed_replies WHERE relay = ?1 AND room = ?2 \
             AND admitted_ms > ?3) OR EXISTS(SELECT 1 FROM handoffs WHERE relay = ?1 \
             AND room = ?2 AND created_ms > ?3 AND target = ?4)",
            params![relay, room, since_ms, inbox::LEAD],
            |r| r.get(0),
        )
    }

    /// The owner's messages in one of `rooms` handed on after `since_ms`, to Cataly or a work
    /// session, as `(room, message)`; his stop words and Superkit commands are left out. A message
    /// handed on late may have been written earlier: the decisions board tells by its ID.
    pub(crate) fn owner_messages_since(
        &self,
        relay: &str,
        rooms: &[String],
        since_ms: i64,
    ) -> rusqlite::Result<Vec<(String, String)>> {
        let mut statement = self.0.prepare_cached(
            "SELECT room, message FROM handoffs WHERE relay = ?1 AND room = ?2 \
             AND created_ms > ?3 AND target NOT IN (?4, ?5)",
        )?;
        let mut out = Vec::new();
        for room in rooms {
            let rows = statement.query_map(
                params![relay, room, since_ms, STOP_TARGET, SUPERKIT_TARGET],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            for row in rows {
                out.push(row?);
            }
        }
        Ok(out)
    }

    /// Original transcripts of recently delivered requests, restricted to proven retired leads.
    pub(crate) fn retired_answer_files(
        &self,
        relay: &str,
        since: i64,
    ) -> rusqlite::Result<std::collections::HashMap<String, String>> {
        let mut stmt = self.0.prepare(
            "SELECT h.request_id, d.session_file FROM handoffs h \
             JOIN receipts r ON (r.target, r.request_id) = (h.target, h.request_id) \
             JOIN inbox i ON i.id = r.inbox_id \
             JOIN deliveries d ON d.id = i.delivery_id AND d.target = h.target \
             WHERE h.relay = ?1 AND h.target = ?2 AND (h.created_ms >= ?3 OR \
               (h.answer = 'waiting' AND EXISTS (SELECT 1 FROM outbox_parts p \
                WHERE p.relay = h.relay AND p.room = h.room \
                AND p.source BETWEEN h.message || ?4 AND h.message || ?4 || '~'))) \
               AND h.answer IN ('waiting', 'posting', 'posted') \
               AND h.state IN ('handed', 'delivered') \
               AND EXISTS (SELECT 1 FROM sessions s WHERE s.session_file = d.session_file \
                           AND s.role = 'lead' AND s.stop_how = 'rolled_over')",
        )?;
        stmt.query_map(params![relay, inbox::LEAD, since, PROGRESS_SUFFIX], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?
        .collect()
    }

    pub(crate) fn parts(
        &self,
        relay: &str,
        room: &str,
        source: &str,
    ) -> rusqlite::Result<Vec<PartRow>> {
        let mut stmt = self.0.prepare(
            "SELECT idx, text, nonce, destination, state, uncertain, turn, files, retry_done, attempted_ms FROM outbox_parts \
             WHERE relay = ?1 AND room = ?2 AND source = ?3 ORDER BY idx",
        )?;
        stmt.query_map(params![relay, room, source], |r| {
            Ok(PartRow {
                idx: r.get(0)?,
                text: r.get(1)?,
                nonce: r.get(2)?,
                destination: r.get(3)?,
                state: r.get(4)?,
                uncertain: r.get(5)?,
                turn: r.get(6)?,
                files: r.get(7)?,
                retry_done: r.get(8)?,
                attempted_ms: r.get(9)?,
            })
        })?
        .collect()
    }

    pub(crate) fn read_marked(
        &self,
        relay: &str,
        room: &str,
        message: &str,
    ) -> rusqlite::Result<bool> {
        self.0.query_row(
            "SELECT EXISTS (SELECT 1 FROM read_marks WHERE relay = ?1 AND room = ?2 AND message = ?3)",
            params![relay, room, message],
            |r| r.get(0),
        )
    }

    /// Only `FailedTurn` creates these markers. Ordinary abandoned answers owe no warning.
    pub(crate) fn failed_marks(&self, relay: &str) -> rusqlite::Result<Vec<(String, String)>> {
        let mut stmt = self.0.prepare_cached(
            "SELECT substr(room, length(?2) + 1), message FROM read_marks \
             WHERE relay = ?1 AND room BETWEEN ?2 AND ?2 || '~' ORDER BY at_ms, room, message",
        )?;
        stmt.query_map(params![relay, FAILED_ROOM], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect()
    }

    /// Only the failed child's own receipts can select a room for its notice.
    pub(crate) fn room_of_deliveries(
        &self,
        relay: &str,
        target: &str,
        handle: &str,
        deliveries: &[String],
    ) -> rusqlite::Result<Option<String>> {
        let deliveries = serde_json::to_string(deliveries)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        self.0
            .query_row(
                "SELECT h.room FROM handoffs h JOIN receipts r \
                 ON (r.target, r.request_id) = (h.target, h.request_id) \
                 JOIN inbox i ON i.id = r.inbox_id WHERE h.relay = ?1 AND h.target = ?2 \
                 AND r.session = ?3 AND i.owner = 1 \
                 AND i.delivery_id IN (SELECT value FROM json_each(?4)) ORDER BY i.id DESC LIMIT 1",
                params![relay, target, handle, deliveries],
                |r| r.get(0),
            )
            .optional()
    }

    /// Recheck just before the reaction: a newer answer, deletion or reset wins.
    pub(crate) fn failure_current(
        &self,
        relay: &str,
        room: &str,
        message: &str,
    ) -> rusqlite::Result<bool> {
        self.0.query_row(
            "SELECT EXISTS (SELECT 1 FROM handoffs WHERE relay = ?1 AND room = ?2 AND message = ?3 \
             AND answer = 'abandoned' AND state IN ('handed', 'delivered') \
             AND EXISTS (SELECT 1 FROM read_marks WHERE relay = ?1 AND room = ?4 || ?2 AND message = ?3) \
             AND NOT EXISTS (SELECT 1 FROM read_marks WHERE relay = ?1 AND room = ?2 AND message = ?3 || ?5))",
            params![relay, room, message, FAILED_ROOM, DONE_MARK],
            |r| r.get(0),
        )
    }

    /// Hand-offs whose answer was posted since `since_ms` and whose done mark is not recorded. The
    /// answer is posted once its own parts are, whatever later turn still waits to follow it or
    /// was lost after it (DISC-OUT req. 21, 30).
    pub(crate) fn done_owed(
        &self,
        relay: &str,
        since_ms: i64,
    ) -> rusqlite::Result<Vec<HandoffRow>> {
        let mut stmt = self.0.prepare(&format!(
            "SELECT {HANDOFF_COLUMNS} FROM handoffs h WHERE relay = ?1 AND updated_ms >= ?2 AND target <> ?4 \
             AND (answer = 'posted' OR (answer IN ('posting', 'abandoned') AND {ORIGINAL_POSTED} = 1)) \
             AND NOT EXISTS (SELECT 1 FROM read_marks m WHERE m.relay = h.relay \
             AND m.room = h.room AND m.message = h.message || ?3) ORDER BY created_ms, seq"
        ))?;
        stmt.query_map(
            params![relay, since_ms, DONE_MARK, SUPERKIT_TARGET],
            handoff_from_row,
        )?
        .collect()
    }

    /// All outstanding owed replies, across relays and without an admission-time cutoff, and the
    /// restart follow-ups whose result is not confirmed, unless their inbox entry failed.
    pub(crate) fn owed_reply_count(&self) -> rusqlite::Result<i64> {
        self.0.query_row(
            &format!(
                "SELECT (SELECT COUNT(*) FROM owed_replies o WHERE {OWED_OUTSTANDING}) + \
                 (SELECT COUNT(*) FROM restart_follow_ups f WHERE NOT COALESCE( \
                  (SELECT MIN(p.state = 'confirmed') FROM outbox_parts p WHERE p.relay = f.relay \
                   AND p.room = f.room AND p.source = f.message || ?1), 0) \
                  AND NOT EXISTS (SELECT 1 FROM inbox i WHERE i.id = f.inbox_id AND i.state = 'failed'))"
            ),
            [RESTART_RESULT_SUFFIX],
            |r| r.get(0),
        )
    }

    /// Owed replies admitted since `since_ms`, newest first.
    pub(crate) fn owed(&self, relay: &str, since_ms: i64) -> rusqlite::Result<Vec<OwedRow>> {
        let mut stmt = self.0.prepare(
            "SELECT room, message, admitted_ms, text, settled_ms FROM owed_replies WHERE relay = ?1 \
             AND admitted_ms >= ?2 ORDER BY admitted_ms DESC LIMIT 200",
        )?;
        stmt.query_map(params![relay, since_ms], |r| {
            Ok(OwedRow {
                room: r.get(0)?,
                message: r.get(1)?,
                admitted_ms: r.get(2)?,
                text: r.get(3)?,
                settled_ms: r.get(4)?,
            })
        })?
        .collect()
    }

    pub(crate) fn open_questions(&self, relay: &str) -> rusqlite::Result<Vec<(String, String)>> {
        let mut stmt = self
            .0
            .prepare("SELECT room, message FROM open_questions WHERE relay = ?1")?;
        stmt.query_map([relay], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect()
    }

    pub(crate) fn relay_counts(&self, relay: &str, since_ms: i64) -> rusqlite::Result<Counts> {
        let count = |sql: &str, extra: Option<i64>| -> rusqlite::Result<i64> {
            match extra {
                Some(v) => self.0.query_row(sql, params![relay, v], |r| r.get(0)),
                None => self.0.query_row(sql, [relay], |r| r.get(0)),
            }
        };
        let (queued, oldest_queued_ms) = self.queue_summary(relay)?;
        Ok(Counts {
            rooms: count("SELECT COUNT(*) FROM positions WHERE relay = ?1", None)?,
            held: count(
                "SELECT COUNT(*) FROM positions WHERE relay = ?1 AND held IS NOT NULL",
                None,
            )?,
            queued,
            oldest_queued_ms,
            answers_waiting: self.0.query_row(
                "SELECT COUNT(*) FROM handoffs WHERE relay = ?1 AND target = ?2 \
                 AND answer IN ('waiting', 'posting')",
                params![relay, inbox::LEAD],
                |r| r.get(0),
            )?,
            owed_open: count(
                "SELECT COUNT(*) FROM owed_replies WHERE relay = ?1 AND settled_ms IS NULL \
                 AND admitted_ms >= ?2",
                Some(since_ms),
            )?,
            owed_settled: count(
                "SELECT COUNT(*) FROM owed_replies WHERE relay = ?1 AND settled_ms IS NOT NULL",
                None,
            )?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::tests::open_temp;

    fn arrive(room: &str, seq: i64) -> RelayWrite {
        RelayWrite::Arrive {
            relay: "discord".into(),
            position_dedupe: true,
            room: room.into(),
            message: seq.to_string(),
            seq,
            parent: None,
            raw: "{}".into(),
        }
    }

    #[test]
    fn thread_owner_retention_keeps_retries_but_forgets_finished_words() {
        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        crate::store::schema::migrate(&mut db, std::path::Path::new("")).unwrap();
        // Same message number in different rooms. A held failure is not a retry.
        let cases = [
            ("held", "failed", true, false),
            ("released", "failed", false, false),
            ("removed", "handed", false, false),
            ("deferred", "handed", true, true),
            ("doubt", "in_doubt", false, false),
        ];
        for delta in [-1, 0, 1] {
            for reverse in [false, true] {
                let tx = db.transaction().unwrap();
                let now = 10 + KEEP_MS + delta;
                let mut rows = cases;
                if reverse {
                    rows.reverse();
                }
                for (room, state, queued, _) in rows {
                    if queued {
                        write(&tx, &arrive(room, 12), 10).unwrap();
                    }
                    tx.execute(
                        "INSERT INTO handoffs (relay,room,message,seq,target,request_id,digest,state, \
                         answer,created_ms,updated_ms,thread_owner_text) \
                         VALUES ('discord',?1,'12',12,'work',?1,'d',?2,'waiting',1,10,'words')",
                        params![room, state],
                    )
                    .unwrap();
                }
                let words = |room: &str| {
                    tx.query_row(
                        "SELECT thread_owner_text FROM handoffs WHERE room=?1",
                        [room],
                        |r| r.get::<_, Option<String>>(0),
                    )
                    .unwrap()
                };
                for _ in 0..2 {
                    maintain(&tx, now).unwrap();
                    for (room, _, _, keep) in rows {
                        assert_eq!(
                            words(room).as_deref(),
                            (keep || delta <= 0).then_some("words"),
                            "{room} {delta}"
                        );
                    }
                }
                for outcome in [None, Some("delivered")] {
                    tx.execute_batch("SAVEPOINT retry").unwrap();
                    let finish = RelayWrite::Finish {
                        relay: "discord".into(),
                        room: "deferred".into(),
                        message: "12".into(),
                        state: outcome.map(str::to_string),
                    };
                    write(&tx, &finish, now).unwrap();
                    maintain(&tx, now + 2).unwrap();
                    assert_eq!(words("deferred").as_deref(), outcome.map(|_| "words"));
                    tx.execute_batch("ROLLBACK TO retry; RELEASE retry")
                        .unwrap();
                }
            }
        }
    }

    #[test]
    fn thread_owner_retention_waits_for_the_inbox_after_the_watch_is_removed() {
        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        crate::store::schema::migrate(&mut db, std::path::Path::new("")).unwrap();
        for state in ["pending", "sent", "in_doubt", "delivered", "failed"] {
            let tx = db.transaction().unwrap();
            tx.execute_batch(
                "INSERT INTO handoffs (relay,room,message,seq,target,request_id,digest,state, \
                 answer,created_ms,updated_ms,thread_owner_text) VALUES \
                 ('discord','c','12',12,'work','req','d','handed','waiting',1,1,'words'); \
                 INSERT INTO receipts (target,request_id,digest,inbox_id,created_ms) \
                 VALUES ('work','req','d',1,2);",
            )
            .unwrap();
            tx.execute(
                "INSERT INTO inbox (id,target,sender,text,urgent,owner,state,created_ms,updated_ms) \
                 VALUES (1,'work','owner','body',1,1,?1,2,3)",
                [state],
            ).unwrap();
            let sweep = |now| {
                host::maintain(&tx, now).unwrap();
                maintain(&tx, now).unwrap();
                tx.query_row("SELECT thread_owner_text FROM handoffs", [], |r| {
                    r.get::<_, Option<String>>(0)
                })
                .unwrap()
            };
            assert_eq!(
                sweep(KEEP_MS + 3).as_deref(),
                (state != "failed").then_some("words"),
                "{state}"
            );
            assert_eq!(
                sweep(KEEP_MS + 4).is_some(),
                matches!(state, "pending" | "sent" | "in_doubt"),
                "{state}"
            );
            if state == "in_doubt" {
                tx.execute("UPDATE handoffs SET state='in_doubt'", [])
                    .unwrap();
                assert_eq!(sweep(KEEP_MS + 5).as_deref(), Some("words"));
                tx.execute("UPDATE inbox SET state='failed'", []).unwrap();
                assert_eq!(sweep(KEEP_MS + 6), None);
            }
        }
    }

    #[test]
    fn thread_owner_retention_starts_at_confirmation_and_rejects_reused_inbox_ids() {
        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        crate::store::schema::migrate(&mut db, std::path::Path::new("")).unwrap();
        let confirmed = 8 * 24 * 3600 * 1000;
        let tx = db.transaction().unwrap();
        tx.execute_batch(
            "INSERT INTO lanes (key,state,thread,opened_ms,revision,record)
             VALUES ('work','running','discord:room',1,1,'{}');
             INSERT INTO positions (relay,room,position,updated_ms) VALUES ('discord','room',2,1);
             INSERT INTO handoffs (relay,room,message,seq,target,request_id,digest,state,
                                    answer,created_ms,updated_ms,thread_owner_text)
             VALUES ('discord','room','1',1,'work','late','d','handed','waiting',1,1,'stop'),
                    ('discord','room','2',2,'work','old','d','delivered','waiting',1,1,'stop');
             INSERT INTO deliveries (id,target,handle,session_id,session_file,kind,text,state,created_ms,sent_ms)
             VALUES ('batch','work','handle','session','file','wake','body','sent',2,2);
             INSERT INTO inbox (id,target,sender,text,urgent,owner,state,delivery_id,created_ms,updated_ms)
             VALUES (1,'work','owner','body',1,1,'sent','batch',2,2);",
        )
        .unwrap();
        // Same row ID, target, sender and body. Only the admission time differs.
        tx.execute(
            "INSERT INTO receipts (target,request_id,digest,inbox_id,created_ms,session)
             VALUES ('work','late',?1,1,2,'handle'), ('work','old',?1,1,1,'handle')",
            [inbox::prompt_digest("owner", "body")],
        )
        .unwrap();
        host::write(
            &tx,
            &host::HostWrite::Resolve {
                id: "batch".into(),
                state: "delivered".into(),
                detail: None,
            },
            confirmed,
        )
        .unwrap();
        write(
            &tx,
            &RelayWrite::Finish {
                relay: "discord".into(),
                room: "room".into(),
                message: "1".into(),
                state: Some("delivered".into()),
            },
            confirmed,
        )
        .unwrap();
        tx.commit().unwrap();
        let mut reads = Reads(db);
        let proof = |r: &Reads, id| r.thread_owner_word("discord", "room", id, "work").unwrap();
        assert_eq!(proof(&reads, "2"), None);
        for age in [0, KEEP_MS, KEEP_MS + 1] {
            let tx = reads.0.transaction().unwrap();
            host::maintain(&tx, confirmed + age).unwrap();
            maintain(&tx, confirmed + age).unwrap();
            tx.commit().unwrap();
            assert_eq!(proof(&reads, "1").is_some(), age <= KEEP_MS);
            assert_eq!(
                reads.receipt("work", "late").unwrap().is_some(),
                age <= KEEP_MS
            );
            assert!(reads.receipt("work", "old").unwrap().is_none());
        }
    }

    fn reject_changed_thread_delivery(reads: &Reads) {
        for change in [
            "UPDATE lanes SET thread='discord:other'",
            "UPDATE inbox SET created_ms=2",
            "UPDATE inbox SET text='different message'",
            "UPDATE inbox SET target='other'",
            "UPDATE inbox SET sender='lead'",
            "UPDATE inbox SET owner=0",
            "UPDATE inbox SET state='in_doubt'",
            "UPDATE inbox SET state='failed'",
            "UPDATE inbox SET state='pending'",
            "DELETE FROM inbox;
             INSERT INTO inbox (target,sender,text,urgent,owner,state,created_ms,updated_ms)
             VALUES ('work','owner','different message',1,1,'delivered',2,2)",
            "UPDATE receipts SET inbox_id=NULL",
            "DELETE FROM receipts",
            "DELETE FROM inbox",
            "DELETE FROM handoffs",
        ] {
            reads.0.execute_batch("SAVEPOINT missing").unwrap();
            reads.0.execute_batch(change).unwrap();
            assert_eq!(
                reads
                    .thread_owner_word("discord", "room", "1", "work")
                    .unwrap(),
                None,
                "{change}"
            );
            reads
                .0
                .execute_batch("ROLLBACK TO missing; RELEASE missing")
                .unwrap();
        }
    }

    #[tokio::test]
    async fn thread_owner_requires_the_exact_confirmed_delivery_and_original_route() {
        let (store, _writer, dir) = open_temp("thread-evidence");
        let db = rusqlite::Connection::open(dir.join("cataly.db")).unwrap();
        db.execute_batch(
            "INSERT INTO lanes (key,state,thread,opened_ms,revision,record)
             VALUES ('work','running','discord:room',1,1,'{\"run_id\":\"run\"}')",
        )
        .unwrap();
        // An earlier item prevents the position advancing past message 1.
        // Its delivered hand-off must survive for routing, not as proof.
        for seq in [0, 1, 2] {
            store.relay(arrive("room", seq)).await.unwrap();
        }
        let hand = |id: &str, words: Option<&str>| RelayWrite::Handed {
            relay: "discord".into(),
            room: "room".into(),
            message: id.into(),
            seq: id.parse().unwrap(),
            target: "work".into(),
            request_id: id.into(),
            digest: "d".into(),
            words: words.map(|s| OwnerWords::Thread {
                text: s.into(),
                run_id: "run".into(),
            }),
        };
        for (id, first) in [("1", Some("first")), ("2", None)] {
            store.relay(hand(id, first)).await.unwrap();
            store.relay(hand(id, Some("retry"))).await.unwrap();
        }
        let now = crate::sys::now_ms();
        db.execute(
            "INSERT INTO inbox (id,target,sender,text,urgent,owner,state,created_ms,updated_ms)
            VALUES (1,'work','owner','body',1,1,'delivered',?1,?1),
                   (2,'work','owner','body',1,1,'delivered',?1,?1)",
            [now],
        )
        .unwrap();
        db.execute(
            "INSERT INTO receipts (target,request_id,digest,inbox_id,created_ms,session)
            VALUES ('work','1',?1,1,?2,'lane-handle'), ('work','2',?1,2,?2,'lane-handle')",
            params![inbox::prompt_digest("owner", "body"), now],
        )
        .unwrap();
        let reads = Reads(db);
        let get = |id| {
            reads
                .thread_owner_word("discord", "room", id, "work")
                .unwrap()
                .map(|w| w.0)
        };
        assert_eq!(get("1").as_deref(), Some("first"));
        assert_eq!(get("2"), None);
        assert!(
            reads
                .owner_word("discord", "room", "1", inbox::LEAD)
                .unwrap()
                .is_none()
        );
        reject_changed_thread_delivery(&reads);
        // A lane handle isn't a lead session. A sweep one minute later must not
        // discard the direct receipt, but must still retire the ordinary one.
        for id in ["1", "2"] {
            store
                .relay(RelayWrite::Finish {
                    relay: "discord".into(),
                    room: "room".into(),
                    message: id.into(),
                    state: Some("delivered".into()),
                })
                .await
                .unwrap();
        }
        for age in [60_000, 60_000, KEEP_MS] {
            store.maintain(now + age).await.unwrap();
            assert_eq!(get("1").as_deref(), Some("first"));
            assert!(reads.receipt("work", "2").unwrap().is_none());
        }
        store.maintain(now + KEEP_MS + 86_400_000).await.unwrap();
        assert_eq!(get("1"), None);
        assert!(reads.receipt("work", "1").unwrap().is_none());
        let words = reads
            .0
            .query_row(
                "SELECT thread_owner_text FROM handoffs WHERE relay='discord' AND room='room' \
                 AND message='1' AND target='work' AND state='delivered'",
                [],
                |r| r.get::<_, Option<String>>(0),
            )
            .unwrap();
        assert_eq!(words, None);
    }

    #[tokio::test]
    async fn a_failed_turn_only_claims_waiting_messages_from_its_own_delivery_once() {
        let (store, _writer, dir) = open_temp("relay-failed-turn");
        {
            let mut db = rusqlite::Connection::open(dir.join("cataly.db")).unwrap();
            let tx = db.transaction().unwrap();
            for (id, answer, session, batch) in [
                ("1", "waiting", "current", "a"),
                ("2", "posted", "current", "a"),
                ("3", "waiting", "earlier", "a"),
                ("4", "waiting", "current", "b"),
                ("5", "dropped", "current", "a"),
                ("6", "abandoned", "current", "a"),
            ] {
                tx.execute(
                    "INSERT INTO inbox (target,sender,text,urgent,owner,state,delivery_id,created_ms,updated_ms) \
                     VALUES ('lane','owner','body',1,1,'delivered',?1,1,1)",
                    [batch],
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO receipts (target,request_id,digest,inbox_id,created_ms,session) \
                     VALUES ('lane',?1,'d',last_insert_rowid(),1,?2)",
                    params![id, session],
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO handoffs (relay,room,message,seq,target,request_id,digest,state,answer,created_ms,updated_ms) \
                     VALUES ('discord','thread',?1,?1,'lane',?1,'d','delivered',?2,1,1)",
                    params![id, answer],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }
        // An old child must not use a newer child's receipt to route a refusal notice.
        let room = store
            .read(|r| r.room_of_deliveries("discord", "lane", "earlier", &["b".into()]))
            .await
            .unwrap();
        assert_eq!(room, None);
        let claim = RelayWrite::FailedTurn {
            relay: "discord".into(),
            room: "thread".into(),
            target: "lane".into(),
            handle: "current".into(),
            inputs: vec!["a".into()],
        };
        assert_eq!(
            store.relay(claim.clone()).await.unwrap(),
            RelayDone::FailedMessages(vec!["1".into()])
        );
        assert_eq!(
            store.relay(claim).await.unwrap(),
            RelayDone::FailedMessages(vec![])
        );
        let marks = |r: &Reads| r.failed_marks("discord");
        assert_eq!(
            store.read(marks).await.unwrap(),
            [("thread".to_string(), "1".to_string())]
        );
        let current = |r: &Reads| r.failure_current("discord", "thread", "1");
        assert!(store.read(current).await.unwrap());
        store
            .relay(RelayWrite::Answer {
                relay: "discord".into(),
                room: "thread".into(),
                message: "1".into(),
                answer: "posted".into(),
            })
            .await
            .unwrap();
        assert!(!store.read(current).await.unwrap());
        store
            .relay(RelayWrite::FailedMarkTried {
                relay: "discord".into(),
                room: "thread".into(),
                message: "1".into(),
            })
            .await
            .unwrap();
        assert_eq!(
            store.read(marks).await.unwrap(),
            Vec::<(String, String)>::new()
        );
        let h = store
            .read(|r| r.handoff("discord", "thread", "1"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(h.answer, "posted");
    }

    #[tokio::test]
    async fn recall_space_is_keyed_by_relay_and_room() {
        let (store, _w, _dir) = open_temp("recall-space");
        for (relay, room, parent) in [
            ("discord", "thread", Some("channel")),
            ("discord", "other", Some("different")),
            ("discord", "direct", None),
            ("slack", "thread", Some("slack-channel")),
            ("slack", "missing", Some("slack-only")),
        ] {
            store
                .relay(RelayWrite::Baseline {
                    relay: relay.into(),
                    room: room.into(),
                    position: 0,
                    parent: parent.map(str::to_string),
                })
                .await
                .unwrap();
        }
        for (relay, room, expected) in [
            ("discord", "thread", "channel"),
            ("discord", "other", "different"),
            ("discord", "direct", "direct"),
            ("discord", "missing", "missing"),
            ("slack", "thread", "slack-channel"),
        ] {
            assert_eq!(
                store
                    .read(move |r| recall_space(&r.0, relay, room))
                    .await
                    .unwrap(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn queue_positions_and_settling() {
        let (store, _w, _dir) = open_temp("relay-queue");
        let r = |w| store.relay(w);
        let base = RelayWrite::Baseline {
            relay: "discord".into(),
            room: "c".into(),
            position: 10,
            parent: None,
        };
        r(base).await.unwrap();
        // Not newer than the position: handled; first copy wins; duplicate ignored.
        assert_eq!(
            r(arrive("c", 9)).await.unwrap(),
            RelayDone::Arrived(Arrived::Handled)
        );
        assert_eq!(
            r(arrive("c", 12)).await.unwrap(),
            RelayDone::Arrived(Arrived::Queued)
        );
        assert_eq!(
            r(arrive("c", 12)).await.unwrap(),
            RelayDone::Arrived(Arrived::Duplicate)
        );
        // A later non-owner message cannot move the position past the queued owner message.
        r(RelayWrite::Pass {
            relay: "discord".into(),
            room: "c".into(),
            seq: 15,
        })
        .await
        .unwrap();
        let pos = store.read(|q| q.positions("discord")).await.unwrap();
        assert_eq!(pos[0].position, 10);
        let (waiting, row, gone) = store
            .read(|q| {
                Ok((
                    q.queue_waiting("discord")?,
                    q.queue_row("discord", "c", "12")?,
                    q.queue_row("discord", "c", "9")?,
                ))
            })
            .await
            .unwrap();
        assert!(waiting);
        assert_eq!(row.map(|q| (q.seq, q.raw)), Some((12, "{}".into())));
        assert_eq!(gone, None);
        r(RelayWrite::Handed {
            relay: "discord".into(),
            room: "c".into(),
            message: "12".into(),
            seq: 12,
            target: "lead".into(),
            request_id: "discord:c:12".into(),
            digest: "d".into(),
            words: Some("hi".into()),
        })
        .await
        .unwrap();
        r(RelayWrite::Finish {
            relay: "discord".into(),
            room: "c".into(),
            message: "12".into(),
            state: Some("delivered".into()),
        })
        .await
        .unwrap();
        let pos = store.read(|q| q.positions("discord")).await.unwrap();
        assert_eq!(pos[0].position, 12);
        assert!(!store.read(|q| q.queue_waiting("discord")).await.unwrap());
        // Delivered once: a later copy is handled.
        assert_eq!(
            r(arrive("c", 12)).await.unwrap(),
            RelayDone::Arrived(Arrived::Handled)
        );
    }

    /// Slack keeps no position dedupe: a redelivery of a message whose admission committed after
    /// its acknowledgement timed out, and was handed off since, is not admitted again.
    #[tokio::test]
    async fn a_redelivery_after_a_timed_out_admission_is_handled() {
        let (store, _w, _dir) = open_temp("relay-redelivery");
        let r = |w| store.relay(w);
        let slack = || RelayWrite::Arrive {
            relay: "slack".into(),
            position_dedupe: false,
            room: "c".into(),
            message: "12".into(),
            seq: 12,
            parent: None,
            raw: "{}".into(),
        };
        // The admission commits, but too late for its acknowledgement.
        assert_eq!(
            r(slack()).await.unwrap(),
            RelayDone::Arrived(Arrived::Queued)
        );
        r(RelayWrite::Handed {
            relay: "slack".into(),
            room: "c".into(),
            message: "12".into(),
            seq: 12,
            target: "lead".into(),
            request_id: "slack:c:12".into(),
            digest: "d".into(),
            words: Some("hi".into()),
        })
        .await
        .unwrap();
        r(RelayWrite::Finish {
            relay: "slack".into(),
            room: "c".into(),
            message: "12".into(),
            state: None,
        })
        .await
        .unwrap();
        assert!(!store.read(|q| q.queue_waiting("slack")).await.unwrap());
        // Out of the queue and not yet delivered: Slack's redelivery is the same request.
        assert_eq!(
            r(slack()).await.unwrap(),
            RelayDone::Arrived(Arrived::Handled)
        );
    }

    #[tokio::test]
    async fn a_part_records_its_retry_before_the_external_write() {
        let (store, _writer, _dir) = open_temp("part-retry");
        store
            .relay(RelayWrite::Outbox {
                recall: None,
                relay: "discord".into(),
                room: "c".into(),
                source: "12".into(),
                parts: vec![("n0".into(), "answer".into(), false)],
                to: None,
                files: None,
            })
            .await
            .unwrap();
        let state = |uncertain| RelayWrite::PartState {
            relay: "discord".into(),
            room: "c".into(),
            source: "12".into(),
            idx: 0,
            destination: "c".into(),
            uncertain,
        };
        store.relay(state(true)).await.unwrap();
        let first = store.read(|r| r.parts("discord", "c", "12")).await.unwrap();
        assert!(first[0].uncertain && !first[0].retry_done);
        assert!(first[0].attempted_ms.is_some());
        store.relay(state(true)).await.unwrap();
        let second = store.read(|r| r.parts("discord", "c", "12")).await.unwrap();
        assert!(second[0].retry_done);
        assert_eq!(second[0].nonce, first[0].nonce);
        assert_eq!(second[0].attempted_ms, first[0].attempted_ms);
        store.relay(state(false)).await.unwrap();
        let refused = store.read(|r| r.parts("discord", "c", "12")).await.unwrap();
        assert!(!refused[0].uncertain && !refused[0].retry_done);
        assert_eq!(refused[0].attempted_ms, None);
    }

    #[tokio::test]
    async fn a_rebind_recovers_only_unsuperseded_uncertain_answer_tails() {
        let (store, _writer, dir) = open_temp("relay-stranded-suffix");
        let db = rusqlite::Connection::open(dir.join("cataly.db")).unwrap();
        db.execute_batch(
            "INSERT INTO bindings VALUES ('telegram', 'bot', 'owner', 1);
             INSERT INTO handoffs (relay,room,message,seq,target,request_id,digest,state,answer,created_ms,updated_ms)
             VALUES ('telegram','7','1',1,'lead','a','d','delivered','abandoned',1,1),
                    ('telegram','8','1',1,'lead','b','d','delivered','abandoned',1,1);
             INSERT INTO outbox_parts (relay,room,source,idx,text,nonce,state,uncertain,created_ms,updated_ms)
             VALUES ('telegram','7','1',0,'lost','a','dropped',1,1,1),
                    ('telegram','7','1',1,'retry','b','pending',0,1,1),
                    ('telegram','8','1',0,'lost','c','dropped',1,1,1),
                    ('telegram','8','1',1,'obsolete','d','pending',0,1,1),
                    ('telegram','8','1~final~abc',0,'new','e','pending',0,1,1);",
        )
        .unwrap();
        store
            .relay(RelayWrite::Bind {
                relay: "telegram".into(),
                account: "bot".into(),
                owner: "owner".into(),
            })
            .await
            .unwrap();
        store
            .read(|r| {
                let posting = r.answers_posting("telegram")?;
                assert!(matches!(&posting[..], [h] if h.room == "7" && h.message == "1"));
                let parts = r.parts("telegram", "7", "1")?;
                assert!(parts[0].uncertain && parts[0].state == "dropped");
                assert_eq!(parts[1].state, "pending");
                assert_eq!(r.parts("telegram", "8", "1")?[1].state, "dropped");
                assert_eq!(r.parts("telegram", "8", "1~final~abc")?[0].state, "pending");
                Ok(())
            })
            .await
            .unwrap();
    }

    /// A seen reaction cannot settle an answer while any original part is still pending.
    #[tokio::test]
    async fn owed_replies_settle() {
        let (store, _w, _dir) = open_temp("relay-settle");
        let r = |w| store.relay(w);
        r(arrive("c", 12)).await.unwrap();
        r(RelayWrite::Handed {
            relay: "discord".into(),
            room: "c".into(),
            message: "12".into(),
            seq: 12,
            target: "lead".into(),
            request_id: "discord:c:12".into(),
            digest: "d".into(),
            words: Some("hi".into()),
        })
        .await
        .unwrap();
        r(RelayWrite::Outbox {
            recall: None,
            relay: "discord".into(),
            room: "c".into(),
            source: "12".into(),
            parts: vec![
                ("n0".into(), "a".into(), false),
                ("n1".into(), "b".into(), false),
            ],
            to: None,
            files: None,
        })
        .await
        .unwrap();
        r(RelayWrite::PartDone {
            relay: "discord".into(),
            room: "c".into(),
            source: "12".into(),
            idx: 0,
            remote: "100".into(),
            linked: true,
        })
        .await
        .unwrap();
        let owed = store.read(|q| q.owed("discord", 0)).await.unwrap();
        assert_eq!(owed[0].settled_ms, None);
        r(RelayWrite::ReadMark {
            relay: "discord".into(),
            room: "c".into(),
            message: "12".into(),
        })
        .await
        .unwrap();
        let owed = store.read(|q| q.owed("discord", 0)).await.unwrap();
        assert_eq!(owed[0].settled_ms, None);
        assert_eq!(store.read(Reads::owed_reply_count).await.unwrap(), 1);
        let h = store
            .read(|q| q.handoff("discord", "c", "12"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(h.answer, "posting");
        r(RelayWrite::PartDone {
            relay: "discord".into(),
            room: "c".into(),
            source: "12".into(),
            idx: 1,
            remote: "101".into(),
            linked: false,
        })
        .await
        .unwrap();
        let h = store
            .read(|q| q.handoff("discord", "c", "12"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(h.answer, "posted");
        assert_eq!(store.read(Reads::owed_reply_count).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn later_turns_follow_the_answer_once() {
        let (store, _w, _dir) = open_temp("relay-later");
        let r = |w| store.relay(w);
        r(arrive("c", 12)).await.unwrap();
        r(RelayWrite::Handed {
            relay: "discord".into(),
            room: "c".into(),
            message: "12".into(),
            seq: 12,
            target: "lead".into(),
            request_id: "discord:c:12".into(),
            digest: "d".into(),
            words: Some("hi".into()),
        })
        .await
        .unwrap();
        let later = |turn, start| RelayWrite::Continue {
            recall: None,
            relay: "discord".into(),
            room: "c".into(),
            source: "12".into(),
            turn,
            start,
            parts: vec![(format!("n{start}"), format!("turn {turn}"), false)],
        };
        // Nothing before the answer is stored.
        r(later(1, 0)).await.unwrap();
        r(RelayWrite::Outbox {
            recall: None,
            relay: "discord".into(),
            room: "c".into(),
            source: "12".into(),
            parts: vec![
                ("n0".into(), "a".into(), false),
                ("n1".into(), "b".into(), false),
            ],
            to: None,
            files: None,
        })
        .await
        .unwrap();
        let owed = || async {
            store
                .read(|q| q.done_owed("discord", 0))
                .await
                .unwrap()
                .into_iter()
                .map(|h| h.message)
                .collect::<Vec<_>>()
        };
        assert!(owed().await.is_empty(), "the answer is not posted yet");
        assert_eq!(store.read(Reads::owed_reply_count).await.unwrap(), 1);
        r(RelayWrite::PartDone {
            relay: "discord".into(),
            room: "c".into(),
            source: "12".into(),
            idx: 0,
            remote: "100".into(),
            linked: true,
        })
        .await
        .unwrap();
        assert_eq!(store.read(Reads::owed_reply_count).await.unwrap(), 1);
        r(RelayWrite::PartDone {
            relay: "discord".into(),
            room: "c".into(),
            source: "12".into(),
            idx: 1,
            remote: "101".into(),
            linked: true,
        })
        .await
        .unwrap();
        let answer = || async {
            store
                .read(|q| q.handoff("discord", "c", "12"))
                .await
                .unwrap()
                .unwrap()
                .answer
        };
        assert_eq!(answer().await, "posted");
        r(later(1, 2)).await.unwrap();
        // A repeat of the same turn, or one at the wrong index, stores nothing.
        r(later(1, 3)).await.unwrap();
        r(later(2, 4)).await.unwrap();
        assert_eq!(
            answer().await,
            "posting",
            "posting again for the later turn"
        );
        assert_eq!(
            owed().await,
            ["12"],
            "a later turn still to post never holds up the answer's done mark"
        );
        assert_eq!(store.read(Reads::owed_reply_count).await.unwrap(), 0);
        let parts = store.read(|q| q.parts("discord", "c", "12")).await.unwrap();
        let kept: Vec<(i64, i64, &str)> = parts
            .iter()
            .map(|p| (p.idx, p.turn, p.text.as_str()))
            .collect();
        assert_eq!(kept, [(0, 0, "a"), (1, 0, "b"), (2, 1, "turn 1")]);
    }

    #[tokio::test]
    async fn binding_and_first_run() {
        let (store, _w, _dir) = open_temp("relay-bind");
        let bind = |a: &str| RelayWrite::Bind {
            relay: "discord".into(),
            account: a.into(),
            owner: "o".into(),
        };
        assert_eq!(
            store.relay(bind("a")).await.unwrap(),
            RelayDone::Bound(None)
        );
        assert_eq!(
            store.relay(bind("a")).await.unwrap(),
            RelayDone::Bound(None)
        );
        assert_eq!(
            store.relay(bind("b")).await.unwrap(),
            RelayDone::Bound(Some(("a".into(), "o".into())))
        );
        // A room without a position starts just below its first queued message.
        store.relay(arrive("t", 50)).await.unwrap();
        store
            .relay(RelayWrite::Baseline {
                relay: "discord".into(),
                room: "t".into(),
                position: 70,
                parent: None,
            })
            .await
            .unwrap();
        let pos = store.read(|q| q.positions("discord")).await.unwrap();
        assert_eq!(pos[0].position, 49);
        store
            .relay(RelayWrite::Reset {
                relay: "discord".into(),
            })
            .await
            .unwrap();
        // After a reset another bot may bind.
        assert_eq!(
            store.relay(bind("c")).await.unwrap(),
            RelayDone::Bound(None)
        );
        assert!(!store.read(|q| q.queue_waiting("discord")).await.unwrap());
    }

    /// Retention prunes an old delivered lane hand-off, whose answer stays 'waiting', and keeps a
    /// lead hand-off still waiting for its answer (DISC-IN req. 52).
    #[tokio::test]
    async fn retention_prunes_old_lane_hand_offs_only() {
        let (store, _w, _dir) = open_temp("relay-keep");
        let r = |w| store.relay(w);
        r(RelayWrite::Baseline {
            relay: "discord".into(),
            room: "c".into(),
            position: 10,
            parent: None,
        })
        .await
        .unwrap();
        for (seq, target) in [(12, "w-1"), (13, inbox::LEAD)] {
            r(arrive("c", seq)).await.unwrap();
            r(RelayWrite::Handed {
                relay: "discord".into(),
                room: "c".into(),
                message: seq.to_string(),
                seq,
                target: target.into(),
                request_id: format!("discord:c:{seq}"),
                digest: "d".into(),
                words: None,
            })
            .await
            .unwrap();
            r(RelayWrite::Finish {
                relay: "discord".into(),
                room: "c".into(),
                message: seq.to_string(),
                state: Some("delivered".into()),
            })
            .await
            .unwrap();
        }
        let later = crate::sys::now_ms() + KEEP_MS + 1;
        store.maintain(later).await.unwrap();
        let row = |m: &'static str| store.read(move |q| q.handoff("discord", "c", m));
        assert!(
            row("12").await.unwrap().is_none(),
            "the lane hand-off is pruned"
        );
        let lead = row("13").await.unwrap().expect("the lead hand-off is kept");
        assert_eq!(lead.answer, "waiting");
    }

    /// An old interrupted hand-off can be abandoned even after reporting progress.
    /// Its explicit reply route must survive, without keeping other messages or rooms.
    #[tokio::test]
    async fn retention_keeps_only_the_open_progress_route_until_final_confirmation() {
        let (store, _w, dir) = open_temp("relay-keep-progress");
        let db = rusqlite::Connection::open(dir.join("cataly.db")).unwrap();
        db.execute_batch(
            "INSERT INTO positions (relay, room, position, updated_ms)
             VALUES ('discord', 'c', 120, 1), ('discord', 'other', 120, 1);
             INSERT INTO handoffs (relay, room, message, seq, target, request_id, digest, state,
                                   answer, created_ms, updated_ms)
             VALUES ('discord', 'c', '12', 12, 'lead', 'a', 'd', 'delivered', 'abandoned', 1, 1),
                    ('discord', 'c', '120', 120, 'lead', 'b', 'd', 'delivered', 'abandoned', 1, 1),
                    ('discord', 'other', '120', 120, 'lead', 'c', 'd', 'delivered', 'abandoned', 1, 1);
             INSERT INTO owed_replies (relay, room, message, admitted_ms, text)
             SELECT relay, room, message, 1, 'owner request' FROM handoffs;",
        )
        .unwrap();
        let progress = format!("120{PROGRESS_SUFFIX}ab12");
        let outbox = |source: &str| RelayWrite::Outbox {
            recall: None,
            relay: "discord".into(),
            room: "c".into(),
            source: source.into(),
            parts: vec![
                ("n0".into(), "a".into(), false),
                ("n1".into(), "b".into(), false),
            ],
            to: None,
            files: None,
        };
        let confirm = |source: &str, idx| RelayWrite::PartDone {
            relay: "discord".into(),
            room: "c".into(),
            source: source.into(),
            idx,
            remote: format!("out{idx}"),
            linked: idx == 0,
        };
        store.relay(outbox(&progress)).await.unwrap();
        for idx in 0..2 {
            store.relay(confirm(&progress, idx)).await.unwrap();
        }
        let later = crate::sys::now_ms() + KEEP_MS + 1;
        store.maintain(later).await.unwrap();
        let read = |r: &Reads| r.handoff("discord", "c", "120");
        let route = store.read(read).await.unwrap().unwrap();
        assert_eq!(route.answer, "abandoned", "no renewed automatic authority");
        assert_eq!(route.target, inbox::LEAD);
        store
            .read(move |r| {
                assert!(r.handoff("discord", "c", "12")?.is_none());
                assert!(r.handoff("discord", "other", "120")?.is_none());
                assert!(r.owner_word("discord", "c", "120", "w-1")?.is_none());
                assert!(r.owner_word("discord", "c", "120", inbox::LEAD)?.is_some());
                assert_eq!(r.parts("discord", "c", &progress)?.len(), 2);
                let due = r.owed_to_remind(later)?;
                assert_eq!(due.len(), 1);
                assert_eq!(due[0].message, "120");
                Ok(())
            })
            .await
            .unwrap();

        let stale = format!("120{PROGRESS_SUFFIX}ab34");
        store.relay(outbox(&stale)).await.unwrap();
        store.relay(confirm(&stale, 0)).await.unwrap();
        store.relay(outbox("120")).await.unwrap();
        store
            .read(move |r| {
                assert_eq!(
                    r.report_pending("discord")?,
                    [] as [(HandoffRow, String, bool); 0]
                );
                let parts = r.parts("discord", "c", &stale)?;
                assert_eq!(parts[0].state, "confirmed");
                assert_eq!(parts[1].state, "dropped");
                Ok(())
            })
            .await
            .unwrap();
        store.relay(confirm("120", 0)).await.unwrap();
        assert_eq!(store.read(read).await.unwrap().unwrap().answer, "posting");
        assert_eq!(store.read(Reads::owed_reply_count).await.unwrap(), 3);
        store.relay(confirm("120", 1)).await.unwrap();
        assert_eq!(store.read(read).await.unwrap().unwrap().answer, "posted");
        assert_eq!(store.read(Reads::owed_reply_count).await.unwrap(), 2);
        store
            .maintain(crate::sys::now_ms() + KEEP_MS + 1)
            .await
            .unwrap();
        assert!(store.read(read).await.unwrap().is_none());
    }

    /// A later turn's terminal failure is not the answer's (DISC-OUT req. 21, 30). A restart
    /// still owes the done mark of an answer whose own parts were all confirmed, once, and posts
    /// nothing again. An uncertain original owes none until its replacement final is posted.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn a_failed_later_turn_leaves_the_confirmed_answer_owed_its_done_mark() {
        let (store, _w, _dir) = open_temp("relay-later-failed");
        let r = |w| store.relay(w);
        let bind = || RelayWrite::Bind {
            relay: "discord".into(),
            account: "bot".into(),
            owner: "owner".into(),
        };
        let pin = |source: &str, idx| RelayWrite::PartState {
            relay: "discord".into(),
            room: "c".into(),
            source: source.into(),
            idx,
            destination: "c".into(),
            uncertain: true,
        };
        let done = |source: &str, idx| RelayWrite::PartDone {
            relay: "discord".into(),
            room: "c".into(),
            source: source.into(),
            idx,
            remote: format!("out-{source}-{idx}"),
            linked: idx == 0,
        };
        let abandon = |message: &str| RelayWrite::Answer {
            relay: "discord".into(),
            room: "c".into(),
            message: message.into(),
            answer: "abandoned".into(),
        };
        r(bind()).await.unwrap();
        // 12: the later turn's only part is lost. 13: its suffix is posted after the loss.
        // 14: like 12, but its done mark was recorded. 15: the original itself is lost.
        for seq in 12..16 {
            let message = seq.to_string();
            r(arrive("c", seq)).await.unwrap();
            r(RelayWrite::Handed {
                relay: "discord".into(),
                room: "c".into(),
                message: message.clone(),
                seq,
                target: "lead".into(),
                request_id: format!("discord:c:{seq}"),
                digest: "d".into(),
                words: Some("hi".into()),
            })
            .await
            .unwrap();
            let first = if seq == 15 { 1 } else { 2 };
            r(RelayWrite::Outbox {
                recall: None,
                relay: "discord".into(),
                room: "c".into(),
                source: message.clone(),
                parts: (0..first)
                    .map(|i| (format!("{seq}-{i}"), "answer".into(), false))
                    .collect(),
                to: None,
                files: None,
            })
            .await
            .unwrap();
            if seq == 15 {
                r(pin(&message, 0)).await.unwrap();
                r(abandon(&message)).await.unwrap();
                continue;
            }
            for idx in 0..first {
                r(pin(&message, idx)).await.unwrap();
                r(done(&message, idx)).await.unwrap();
            }
            let later = if seq == 13 { 2 } else { 1 };
            r(RelayWrite::Continue {
                recall: None,
                relay: "discord".into(),
                room: "c".into(),
                source: message.clone(),
                turn: 1,
                start: first,
                parts: (first..first + later)
                    .map(|i| (format!("{seq}-{i}"), "later".into(), false))
                    .collect(),
            })
            .await
            .unwrap();
            r(pin(&message, first)).await.unwrap();
            r(abandon(&message)).await.unwrap();
            if seq == 13 {
                r(pin(&message, first + 1)).await.unwrap();
                r(done(&message, first + 1)).await.unwrap();
            }
        }
        r(RelayWrite::ReadMark {
            relay: "discord".into(),
            room: "c".into(),
            message: done_mark("14"),
        })
        .await
        .unwrap();
        let parts = |r: &Reads| {
            (12..16)
                .map(|seq| r.parts("discord", "c", &seq.to_string()))
                .collect::<rusqlite::Result<Vec<_>>>()
        };
        let before = store.read(parts).await.unwrap();
        // The restart: rebinding resumes only unsuperseded suffixes of uncertain answers.
        r(bind()).await.unwrap();
        let window = crate::sys::now_ms() - 30 * 60 * 1000;
        let owed = |since| {
            let store = &store;
            async move {
                store
                    .read(move |q| q.done_owed("discord", since))
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|h| h.message)
                    .collect::<Vec<_>>()
            }
        };
        assert_eq!(
            owed(window).await,
            ["12", "13"],
            "each confirmed answer once"
        );
        assert_eq!(
            owed(crate::sys::now_ms() + 1).await,
            [] as [String; 0],
            "none outside the window"
        );
        let joined = |message: &'static str| {
            let store = &store;
            async move {
                store
                    .read(move |r| r.joined_answer("discord", "c", message, inbox::LEAD))
                    .await
                    .unwrap()
            }
        };
        assert_eq!(joined("12").await, Some(true));
        assert_eq!(joined("13").await, Some(true));
        assert_eq!(
            joined("15").await,
            None,
            "the lost original answers nothing"
        );
        store
            .read(move |r| {
                assert_eq!(parts(r)?, before, "nonce, destination and state unchanged");
                let lost = &before[0][2];
                assert!(lost.state == "dropped" && lost.uncertain && lost.retry_done);
                assert_eq!(
                    (lost.nonce.as_str(), lost.destination.as_deref()),
                    ("12-2", Some("c"))
                );
                assert!(before.iter().flatten().all(|p| p.state != "pending"));
                assert_eq!(r.answers_posting("discord")?, []);
                Ok(())
            })
            .await
            .unwrap();
        for message in ["12", "13"] {
            r(RelayWrite::ReadMark {
                relay: "discord".into(),
                room: "c".into(),
                message: done_mark(message),
            })
            .await
            .unwrap();
        }
        assert_eq!(owed(window).await, [] as [String; 0], "recovered once");
        // The posted/replacement path is unchanged: a replacement final answers 15.
        let source = format!("15{FINAL_SUFFIX}abc");
        r(RelayWrite::Outbox {
            recall: None,
            relay: "discord".into(),
            room: "c".into(),
            source: source.clone(),
            parts: vec![("15-r".into(), "final".into(), false)],
            to: None,
            files: None,
        })
        .await
        .unwrap();
        assert_eq!(
            joined("15").await,
            Some(false),
            "its replacement may still post"
        );
        assert_eq!(owed(window).await, [] as [String; 0]);
        r(pin(&source, 0)).await.unwrap();
        r(done(&source, 0)).await.unwrap();
        assert_eq!(joined("15").await, Some(true));
        assert_eq!(owed(window).await, ["15"]);
    }

    #[tokio::test]
    async fn a_replacement_final_supersedes_pending_progress_and_completes_joined_answers() {
        let (store, _w, dir) = open_temp("relay-replace-progress");
        let db = rusqlite::Connection::open(dir.join("cataly.db")).unwrap();
        db.execute_batch(
            "INSERT INTO handoffs (relay, room, message, seq, target, request_id, digest, state,
                                   answer, created_ms, updated_ms)
             VALUES ('discord', 'c', '12', 12, 'lead', 'a', 'd', 'delivered', 'abandoned', 1, 1);
             INSERT INTO owed_replies (relay, room, message, admitted_ms, text)
             VALUES ('discord', 'c', '12', 1, 'owner request');
             INSERT INTO outbox_parts (relay, room, source, idx, text, nonce, state, created_ms, updated_ms)
             VALUES ('discord', 'c', '12', 0, 'original', 'first', 'dropped', 1, 1),
                    ('discord', 'c', '12~progress~abc', 0, 'checking', 'p', 'pending', 1, 1);",
        )
        .unwrap();
        let joined = |r: &Reads| r.joined_answer("discord", "c", "12", inbox::LEAD);
        assert_eq!(store.read(joined).await.unwrap(), None);
        let source = format!("12{FINAL_SUFFIX}abc");
        store
            .relay(RelayWrite::Outbox {
                recall: None,
                relay: "discord".into(),
                room: "c".into(),
                source: source.clone(),
                parts: vec![
                    ("a".into(), "final".into(), false),
                    ("b".into(), "result".into(), false),
                ],
                to: None,
                files: None,
            })
            .await
            .unwrap();
        for idx in 0..2 {
            let pending = store.read(|r| r.report_pending("discord")).await.unwrap();
            assert!(
                matches!(pending.as_slice(), [(h, key, true)] if h.message == "12" && key == &source)
            );
            assert_eq!(store.read(joined).await.unwrap(), Some(false));
            assert_eq!(store.read(Reads::owed_reply_count).await.unwrap(), 1);
            store
                .relay(RelayWrite::PartDone {
                    relay: "discord".into(),
                    room: "c".into(),
                    source: source.clone(),
                    idx,
                    remote: format!("out{idx}"),
                    linked: idx == 0,
                })
                .await
                .unwrap();
        }
        assert_eq!(store.read(joined).await.unwrap(), Some(true));
        assert_eq!(store.read(Reads::owed_reply_count).await.unwrap(), 0);
        store
            .read(|r| {
                assert_eq!(
                    r.report_pending("discord")?,
                    [] as [(HandoffRow, String, bool); 0]
                );
                assert_eq!(r.joined_answer("discord", "c", "12", "w-1")?, None);
                assert_eq!(r.joined_answer("discord", "c", "13", inbox::LEAD)?, None);
                Ok(())
            })
            .await
            .unwrap();
    }

    /// A live timer keeps its request and receipts: retrying an old occurrence must not post again.
    #[tokio::test]
    async fn retention_keeps_a_timers_hand_off_and_follow_up_receipts() {
        use crate::store::coord::{CoordWrite, TIMER};
        let (store, _w, _dir) = open_temp("relay-keep-timer");
        let r = |w| store.relay(w);
        r(RelayWrite::Baseline {
            relay: "discord".into(),
            room: "c".into(),
            position: 10,
            parent: None,
        })
        .await
        .unwrap();
        for seq in [12, 13] {
            r(arrive("c", seq)).await.unwrap();
            r(RelayWrite::Handed {
                relay: "discord".into(),
                room: "c".into(),
                message: seq.to_string(),
                seq,
                target: inbox::LEAD.into(),
                request_id: format!("discord:c:{seq}"),
                digest: "d".into(),
                words: None,
            })
            .await
            .unwrap();
            r(RelayWrite::Finish {
                relay: "discord".into(),
                room: "c".into(),
                message: seq.to_string(),
                state: Some("delivered".into()),
            })
            .await
            .unwrap();
            for source in [seq.to_string(), format!("{seq}~abcdef012345")] {
                r(RelayWrite::Outbox {
                    recall: None,
                    relay: "discord".into(),
                    room: "c".into(),
                    source: source.clone(),
                    parts: vec![("n".into(), "answer".into(), false)],
                    to: Some("thread".into()),
                    files: None,
                })
                .await
                .unwrap();
                r(RelayWrite::PartDone {
                    relay: "discord".into(),
                    room: "c".into(),
                    source,
                    idx: 0,
                    remote: "100".into(),
                    linked: false,
                })
                .await
                .unwrap();
            }
        }
        let timer = |message: &str| CoordWrite::Put {
            kind: TIMER.into(),
            id: "t".into(),
            doc: serde_json::json!({ "name": "t", "message": message }).to_string(),
            expect: None,
        };
        store.coord(timer("discord:c/13")).await.unwrap();
        // A timer document that is not JSON names nothing and stops no retention.
        store
            .coord(CoordWrite::Put {
                kind: TIMER.into(),
                id: "bad".into(),
                doc: "{not json".into(),
                expect: None,
            })
            .await
            .unwrap();
        let later = crate::sys::now_ms() + KEEP_MS + 1;
        store.maintain(later).await.unwrap();
        let row = |m: &'static str| store.read(move |q| q.handoff("discord", "c", m));
        assert!(row("12").await.unwrap().is_none(), "no timer names 12");
        assert!(row("13").await.unwrap().is_some(), "the timer keeps 13");
        let parts = |source: &'static str| store.read(move |q| q.parts("discord", "c", source));
        assert_eq!(parts("12~abcdef012345").await.unwrap(), [] as [PartRow; 0]);
        for source in ["13", "13~abcdef012345"] {
            assert!(
                matches!(parts(source).await.unwrap().as_slice(), [p] if p.state == "confirmed"),
                "lost the receipt for {source}"
            );
        }
        store
            .coord(CoordWrite::Delete {
                kind: TIMER.into(),
                id: "t".into(),
            })
            .await
            .unwrap();
        store.maintain(later).await.unwrap();
        assert!(row("13").await.unwrap().is_none(), "gone with the timer");
        assert_eq!(parts("13~abcdef012345").await.unwrap(), [] as [PartRow; 0]);
    }

    #[tokio::test]
    async fn owed_count_keeps_old_outstanding_messages_after_history_retention() {
        let (store, _w, dir) = open_temp("relay-owed-keep");
        let old = 1;
        {
            let mut conn = rusqlite::Connection::open(dir.join("cataly.db")).unwrap();
            let tx = conn.transaction().unwrap();
            for relay in ["discord", "slack", "telegram"] {
                write(
                    &tx,
                    &RelayWrite::Handed {
                        relay: relay.into(),
                        room: "c".into(),
                        message: "12".into(),
                        seq: 12,
                        target: inbox::LEAD.into(),
                        request_id: format!("{relay}:c:12"),
                        digest: "d".into(),
                        words: Some("hi".into()),
                    },
                    old,
                )
                .unwrap();
            }
            write(
                &tx,
                &RelayWrite::Answer {
                    relay: "telegram".into(),
                    room: "c".into(),
                    message: "12".into(),
                    answer: "abandoned".into(),
                },
                old,
            )
            .unwrap();
            tx.execute(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?1) \
                 INSERT INTO owed_replies (relay, room, message, admitted_ms, text, settled_ms) \
                 SELECT 'discord', 'history', CAST(i AS TEXT), ?2, 'answered', ?2 FROM n",
                params![OWED_KEEP, old + 1],
            )
            .unwrap();
            tx.commit().unwrap();
        }
        assert_eq!(store.read(Reads::owed_reply_count).await.unwrap(), 3);
        store.maintain(old + OWED_WINDOW_MS + 1).await.unwrap();
        assert_eq!(store.read(Reads::owed_reply_count).await.unwrap(), 3);
        assert_eq!(
            store.read(|r| r.owed("telegram", 0)).await.unwrap().len(),
            1
        );
    }

    /// Rooms an earlier version held for a hand-off in doubt, or because the transcript could not
    /// be searched, are released at start with their messages left queued for the relay; one such
    /// room can be released alone. A room held for a failed hand-off, or fenced for another reason,
    /// stays held for the owner, also when it is the one selected.
    #[tokio::test]
    async fn rooms_held_for_a_hand_off_in_doubt_are_released() {
        let (store, _w, _dir) = open_temp("relay-release-doubts");
        let unsearched = "message 12: the lead's transcript could not be searched (out of time)";
        held_for(&store, "d", "in_doubt", "message 12: unsure").await;
        held_for(&store, "f", "failed", "message 12: unsure").await;
        held_for(&store, "u", "in_doubt", unsearched).await;
        // Another fence replaced the hold of a room with a hand-off in doubt.
        held_for(&store, "o", "in_doubt", "message 12: unsure").await;
        hold(&store, "o", "fenced").await;
        // An unsearchable transcript held a room with no hand-off record; another fence did too.
        let unsearched_20 = "message 20: the lead's transcript could not be searched (x)";
        for (room, reason) in [("t", unsearched_20), ("x", "fenced")] {
            store.relay(arrive(room, 20)).await.unwrap();
            hold(&store, room, reason).await;
        }
        let released = |rooms: &[&str]| {
            let rooms = rooms.iter().map(|r| ("discord".into(), (*r).into()));
            RelayDone::Released(rooms.collect())
        };
        let only = |relay: &str, room: &str| RelayWrite::ReleaseDoubts {
            only: Some((relay.into(), room.into())),
        };
        for (relay, room) in [
            ("discord", "f"),
            ("discord", "x"),
            ("discord", "o"),
            ("slack", "d"),
        ] {
            assert_eq!(store.relay(only(relay, room)).await.unwrap(), released(&[]));
        }
        assert_eq!(
            store.relay(only("discord", "d")).await.unwrap(),
            released(&["d"])
        );
        for room in ["t", "u", "f", "x", "o"] {
            assert!(held(&store, room).await.is_some(), "{room}");
        }
        assert_eq!(
            store
                .relay(RelayWrite::ReleaseDoubts { only: None })
                .await
                .unwrap(),
            released(&["t", "u"])
        );
        for room in ["d", "t", "u"] {
            assert_eq!(held(&store, room).await, None, "{room}");
        }
        for room in ["f", "x", "o"] {
            assert!(held(&store, room).await.is_some(), "{room}");
        }
        // Every message stays queued for the relay to decide (`hand_off`).
        let queued = queued(&store).await;
        for (room, message) in [("d", "12"), ("d", "13"), ("t", "20"), ("u", "12")] {
            let key = (room.to_string(), message.to_string());
            assert!(queued.contains(&key), "{key:?}: {queued:?}");
        }
        // Nothing is left to release.
        assert_eq!(
            store
                .relay(RelayWrite::ReleaseDoubts { only: None })
                .await
                .unwrap(),
            released(&[])
        );
    }

    fn release(room: &str, message: &str) -> RelayWrite {
        RelayWrite::ReleaseFailed {
            relay: "discord".into(),
            room: room.into(),
            message: message.into(),
        }
    }

    #[tokio::test]
    async fn a_release_gives_up_a_failed_hand_off_only() {
        let (store, _w, _dir) = open_temp("relay-release-failed");
        let reason = "message 12: the hand-off failed";
        held_for(&store, "f", "failed", reason).await;
        held_for(&store, "other", "failed", reason).await;
        // A second failure in the same room must not be swept up in the release.
        handoff(&store, "f", 13, "failed", None).await;
        for wrong in ["1", "13", "%"] {
            assert_eq!(
                store.relay(release("f", wrong)).await.unwrap(),
                RelayDone::FailedReleased(false)
            );
        }
        assert_eq!(held(&store, "f").await.as_deref(), Some(reason));
        assert_eq!(
            store.relay(release("f", "12")).await.unwrap(),
            RelayDone::FailedReleased(true)
        );
        assert_eq!(held(&store, "f").await, None);
        assert_eq!(held(&store, "other").await.as_deref(), Some(reason));
        let queued = queued(&store).await;
        assert!(!queued.contains(&("f".into(), "12".into())), "{queued:?}");
        assert!(queued.contains(&("f".into(), "13".into())), "{queued:?}");
        assert!(
            queued.contains(&("other".into(), "12".into())),
            "{queued:?}"
        );
        let h = store
            .read(|q| q.handoff("discord", "f", "12"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(h.state, "failed", "never marked delivered");
        assert_eq!(
            store.relay(arrive("f", 12)).await.unwrap(),
            RelayDone::Arrived(Arrived::Handled)
        );
        hold(&store, "f", "message 13: refused").await;
        assert_eq!(
            store.relay(release("f", "12")).await.unwrap(),
            RelayDone::FailedReleased(false)
        );
        assert_eq!(
            held(&store, "f").await.as_deref(),
            Some("message 13: refused")
        );
    }

    #[tokio::test]
    async fn a_release_requires_a_current_hold_for_a_queued_failure() {
        let (store, _w, _dir) = open_temp("relay-release-refused");
        let reason = "message 12: refused";
        held_for(&store, "doubt", "in_doubt", reason).await;
        held_for(&store, "pending", "handed", reason).await;
        held_for(&store, "fence", "failed", reason).await;
        hold(&store, "fence", "fenced").await;
        held_for(&store, "other", "failed", "message 120: refused").await;
        store.relay(arrive("policy", 12)).await.unwrap();
        hold(&store, "policy", reason).await;
        // A retained terminal hand-off alone is not evidence of a blocked queue item.
        store.relay(arrive("finished", 13)).await.unwrap();
        handoff(&store, "finished", 12, "failed", Some(reason)).await;
        let before = queued(&store).await;
        for room in ["doubt", "pending", "fence", "other", "policy", "finished"] {
            let why = held(&store, room).await.unwrap();
            assert_eq!(
                store.relay(release(room, "12")).await.unwrap(),
                RelayDone::FailedReleased(false),
                "{room}"
            );
            assert_eq!(held(&store, room).await, Some(why));
        }
        assert_eq!(queued(&store).await, before);
    }

    /// Messages 12 and 13 queued in `room`, 12 handed to the lead and left in `state` with the
    /// room held for `reason`, as earlier versions left it.
    async fn held_for(store: &crate::store::Store, room: &str, state: &str, reason: &str) {
        store.relay(arrive(room, 12)).await.unwrap();
        store.relay(arrive(room, 13)).await.unwrap();
        handoff(store, room, 12, state, Some(reason)).await;
    }

    async fn handoff(
        store: &crate::store::Store,
        room: &str,
        seq: i64,
        state: &str,
        reason: Option<&str>,
    ) {
        let handed = RelayWrite::Handed {
            relay: "discord".into(),
            room: room.into(),
            message: seq.to_string(),
            seq,
            target: "lead".into(),
            request_id: format!("discord:{room}:{seq}"),
            digest: "d".into(),
            words: None,
        };
        store.relay(handed).await.unwrap();
        let doubt = RelayWrite::Doubt {
            relay: "discord".into(),
            room: room.into(),
            message: seq.to_string(),
            state: state.into(),
            reason: reason.map(str::to_string),
        };
        store.relay(doubt).await.unwrap();
    }

    async fn hold(store: &crate::store::Store, room: &str, reason: &str) {
        let write = RelayWrite::Hold {
            relay: "discord".into(),
            room: room.into(),
            reason: reason.into(),
        };
        store.relay(write).await.unwrap();
    }

    async fn held(store: &crate::store::Store, room: &str) -> Option<String> {
        let room = room.to_string();
        store
            .read(move |q| {
                Ok(q.positions("discord")?
                    .into_iter()
                    .find(|p| p.room == room)
                    .and_then(|p| p.held))
            })
            .await
            .unwrap()
    }

    async fn queued(store: &crate::store::Store) -> Vec<(String, String)> {
        store
            .read(|q| q.queue_keys("discord"))
            .await
            .unwrap()
            .into_iter()
            .map(|q| (q.room, q.message))
            .collect()
    }
}
