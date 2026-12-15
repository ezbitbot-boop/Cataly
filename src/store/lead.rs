//! The lead's stream jobs, once-only owner messages, owed-reply reminders and small `meta` values.
//! Each write is one savepoint in the writer's transaction.

use std::collections::BTreeMap;

use rusqlite::{OptionalExtension, Transaction, params};

use super::relay::RESTART_RESULT_SUFFIX;
use super::{Reads, host};
use crate::host::inbox;

/// The `meta` key prefix of a session file's process starts, followed by the file's path.
const PROCESS_STARTS: &str = "process_starts:";
const TURN_ENDS: &str = "turn_ends:";

/// Direct boundaries in a session journal. IDs, unlike byte offsets, survive an OMP
/// rewrite (for instance when a retry annotates an earlier error).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct AnswerBounds {
    pub(crate) starts: Vec<String>,
    pub(crate) ends: BTreeMap<String, TurnBoundary>,
    /// Tern doesn't report the assistant message in its end event. Its answers retain the
    /// existing interpretation of a live transcript.
    pub(crate) untracked_ends: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TurnBoundary {
    Continued,
    EndedWithoutAnswer,
    Answered,
}

/// End events keep flowing while an ambiguous outcome is matched to its journal
/// entry. Only readers of that journal must wait for the write, including on retry.
pub(crate) struct Recording {
    store: super::Store,
    file: String,
}

impl Drop for Recording {
    fn drop(&mut self) {
        self.store.readers.turn_writes.send_modify(|pending| {
            if let Some(n) = pending.get_mut(&self.file) {
                *n -= 1;
                if *n == 0 {
                    pending.remove(&self.file);
                }
            }
        });
    }
}

impl super::Store {
    /// A second SQL read is necessary only when a boundary write overlapped a scan.
    pub(crate) fn boundary_changes(&self) -> impl Fn() -> bool + use<> {
        let writes = self.readers.turn_writes.subscribe();
        move || writes.has_changed().unwrap_or(true)
    }

    pub(crate) fn recording_turn(&self, file: &str) -> Recording {
        self.readers.turn_writes.send_modify(|pending| {
            *pending.entry(file.into()).or_default() += 1;
        });
        Recording {
            store: self.clone(),
            file: file.into(),
        }
    }

    pub(crate) async fn answer_bounds(
        &self,
        file: String,
    ) -> Result<AnswerBounds, super::StoreError> {
        if self.readers.turn_writes.borrow().contains_key(&file) {
            let mut writes = self.readers.turn_writes.subscribe();
            writes
                .wait_for(|pending| !pending.contains_key(&file))
                .await
                .map_err(|_| super::StoreError::WriterGone)?;
        }
        self.read(move |r| r.answer_bounds(&file)).await
    }
}

/// Session maintenance keeps current and resumable bindings. Drop the journal metadata
/// with the last attempt, unless retained delivery evidence still names that file.
pub(super) fn prune_answer_bounds(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM meta WHERE (key GLOB ?1 OR key GLOB ?2) AND \
         substr(key, instr(key, ':') + 1) NOT IN (\
             SELECT session_file FROM sessions WHERE session_file IS NOT NULL \
             UNION SELECT expected_file FROM sessions WHERE expected_file IS NOT NULL \
             UNION SELECT session_file FROM deliveries)",
        params![format!("{PROCESS_STARTS}*"), format!("{TURN_ENDS}*")],
    )
    .map(drop)
}

/// Reminders per owed reply the stop gate gives (DESIGN 12.2 C8).
pub(crate) const REMINDERS_MAX: i64 = 3;
/// The `once_ids` target of owner messages spent on owner-bound ops; no lane key or inbox
/// target starts with `#`.
const OWNER_ONCE: &str = "#owner";
const OWNER_USED: &str = "that owner message was already used for this, or is older than 30 days";
const SUPERKIT_EXPIRED: &str = "that Superkit request is no longer fresh";
const SUPERKIT_SUPERSEDED: &str =
    "that Superkit request was superseded by a newer or simultaneous setting change";
const SUPERKIT_NOT_CURRENT: &str =
    "that Superkit request is not an unanswered request in the lead's current input";
const SUPERKIT_UNORDERABLE: &str =
    "could not order that Slack command safely; send a new /superkit command";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OwedOpen {
    pub(crate) relay: String,
    pub(crate) room: String,
    pub(crate) message: String,
    pub(crate) admitted_ms: i64,
    pub(crate) text: String,
}

/// A dispatched restart follow-up whose result the lead can still be reminded to give.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RestartOwed {
    pub(crate) relay: String,
    pub(crate) room: String,
    pub(crate) message: String,
}

/// Over `restart_follow_ups f`: the follow-up reached the lead (or may have), and no
/// `hub.restart.result` is stored for it.
fn restart_result_owed() -> String {
    format!(
        "EXISTS (SELECT 1 FROM inbox i WHERE i.id = f.inbox_id \
         AND i.state IN ('sent', 'delivered', 'in_doubt')) AND NOT EXISTS (SELECT 1 FROM outbox_parts p \
         WHERE p.relay = f.relay AND p.room = f.room AND p.source = f.message || '{RESTART_RESULT_SUFFIX}')"
    )
}

/// One request a 0.2.10 lead left open ([`Reads::open_requests`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OpenRequest {
    pub(crate) id: i64,
    pub(crate) title: String,
    pub(crate) source: String,
    pub(crate) thread: Option<String>,
    pub(crate) next: Option<String>,
    pub(crate) notes: String,
}

/// Every lead-record mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LeadWrite {
    StreamSave {
        name: String,
        spec: String,
    },
    /// A kept job's progress (restarts used, ended), written only to the row of the same start
    /// (`run`): a job stopped meanwhile stays removed, one started again under its name is kept.
    StreamProgress {
        name: String,
        run: String,
        spec: String,
        /// Committed with the observation that suppresses its replay.
        notice: Option<Box<super::NewEvent>>,
    },
    StreamRemove {
        name: String,
    },
    Meta {
        key: String,
        value: String,
    },
    /// The hub starts an OMP process on `file` immediately after `entry`.
    ProcessStart {
        file: String,
        entry: String,
    },
    /// OMP's report at this persisted assistant entry, distinguishing a failed loop that will
    /// continue from a run that is over.
    TurnEnd {
        file: String,
        entry: String,
        outcome: TurnBoundary,
    },
    /// Spends one owner message on one owner-bound op (plan §7): `Done` the first time, refused
    /// after that or when the message is older than once-only identities are remembered.
    OwnerOnce(OwnerAdmission),
    /// One attempt per listed OMP account, also fenced against message-only readers.
    ResetOnce {
        owner: OwnerAdmission,
        target: String,
    },
    /// Commits both the owner's one-use identity and the requested launch policy.
    Superkit {
        source: SuperkitSource,
        sent_ms: i64,
        enabled: bool,
        cited: bool,
    },
    /// An opaque Slack native trigger and envelope: an identified retry has no usable issue time.
    /// Admission is terminal for both IDs, even if it could not change the setting.
    SlackSuperkit {
        source: SuperkitSource,
        envelope_id: String,
        first_received_ms: Option<i64>,
        enabled: bool,
    },
    ArmRestartFollowUp {
        relay: String,
        room: String,
        message: String,
        prompt: String,
    },
    CancelRestartFollowUp {
        relay: String,
        room: String,
        message: String,
    },
    DispatchRestartFollowUps,
    /// Takes one reminder of an open owed reply, if any are left.
    Remind {
        relay: String,
        room: String,
        message: String,
    },
    /// Takes one reminder to post a dispatched restart follow-up's result, if any are left.
    RemindRestart {
        relay: String,
        room: String,
        message: String,
    },
}

/// One owner's message applied to one specific operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OwnerAdmission {
    pub(crate) identity: String,
    pub(crate) admitted_ms: i64,
}

/// Stable platform coordinates, identical for a direct command and a citation of that message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SuperkitSource {
    pub(crate) relay: String,
    pub(crate) room: String,
    pub(crate) message: String,
}

impl OwnerAdmission {
    fn fresh(&self, now: i64) -> bool {
        self.admitted_ms >= now - super::host::ONCE_KEEP_MS
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LeadDone {
    Done,
    /// The owner message could not be spent on an owner-bound operation.
    Refused(String),
    /// Rows changed.
    Count(usize),
}

/// Idempotent update of a session journal's boundary records.
fn boundary(
    tx: &Transaction<'_>,
    key: &str,
    entry: &str,
    end: Option<TurnBoundary>,
) -> rusqlite::Result<LeadDone> {
    let kept: Option<String> = tx
        .query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0))
        .optional()?;
    let value = if let Some(end) = end {
        let mut ends: BTreeMap<String, TurnBoundary> = boundaries_of(kept.as_deref());
        if ends.insert(entry.into(), end) == Some(end) {
            return Ok(LeadDone::Count(0));
        }
        serde_json::to_string(&ends)
    } else {
        let mut starts: Vec<String> = boundaries_of(kept.as_deref());
        if starts.iter().any(|id| id == entry) {
            return Ok(LeadDone::Count(0));
        }
        starts.push(entry.into());
        serde_json::to_string(&starts)
    }
    .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    Ok(LeadDone::Count(tx.execute(
        "INSERT INTO meta (key, value) VALUES (?1, ?2) \
         ON CONFLICT (key) DO UPDATE SET value = excluded.value",
        params![key, value],
    )?))
}

/// A missing or unreadable boundary record counts as none.
fn boundaries_of<T: serde::de::DeserializeOwned + Default>(value: Option<&str>) -> T {
    value
        .and_then(|v| serde_json::from_str(v).ok())
        .unwrap_or_default()
}

/// Recording a wake and remembering its call is one write, conditional on the same start.
fn save_progress(
    tx: &Transaction<'_>,
    job: (&str, &str),
    spec: &str,
    notice: Option<&super::NewEvent>,
) -> rusqlite::Result<LeadDone> {
    let (name, run) = job;
    let count = tx.execute(
        "UPDATE stream_jobs SET spec = ?2 \
         WHERE name = ?1 AND IFNULL(json_extract(spec, '$.run'), '') = ?3",
        params![name, spec, run],
    )?;
    if count == 1
        && let Some(event) = notice
    {
        super::writer::append_events(tx, vec![event.clone()])?;
    }
    Ok(LeadDone::Count(count))
}

pub(crate) fn write(tx: &Transaction<'_>, w: &LeadWrite, now: i64) -> rusqlite::Result<LeadDone> {
    Ok(match w {
        LeadWrite::StreamSave { name, spec } => LeadDone::Count(tx.execute(
            "INSERT INTO stream_jobs (name, spec, created_ms) VALUES (?1, ?2, ?3) \
             ON CONFLICT (name) DO UPDATE SET spec = excluded.spec",
            params![name, spec, now],
        )?),
        LeadWrite::StreamProgress {
            name,
            run,
            spec,
            notice,
        } => save_progress(tx, (name, run), spec, notice.as_deref())?,
        LeadWrite::StreamRemove { name } => {
            LeadDone::Count(tx.execute("DELETE FROM stream_jobs WHERE name = ?1", [name])?)
        }
        LeadWrite::Meta { key, value } => LeadDone::Count(tx.execute(
            "INSERT INTO meta (key, value) VALUES (?1, ?2) \
             ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?),
        LeadWrite::ProcessStart { file, entry } => {
            boundary(tx, &format!("{PROCESS_STARTS}{file}"), entry, None)?
        }
        LeadWrite::TurnEnd {
            file,
            entry,
            outcome,
        } => boundary(tx, &format!("{TURN_ENDS}{file}"), entry, Some(*outcome))?,
        LeadWrite::OwnerOnce(owner) => spend_once(tx, owner, now)?,
        LeadWrite::ResetOnce { owner, target } => reset_once(tx, owner, target, now)?,
        LeadWrite::Superkit {
            source,
            sent_ms,
            enabled,
            cited,
        } => set_superkit(tx, source, *sent_ms, *enabled, *cited, now)?,
        LeadWrite::SlackSuperkit {
            source,
            envelope_id,
            first_received_ms,
            enabled,
        } => set_slack_superkit(tx, source, envelope_id, *first_received_ms, *enabled, now)?,
        LeadWrite::ArmRestartFollowUp {
            relay,
            room,
            message,
            prompt,
        } => LeadDone::Count(tx.execute(
            "INSERT INTO restart_follow_ups (relay, room, message, prompt, armed_ms) \
             SELECT h.relay, h.room, h.message, ?4, ?5 FROM handoffs h \
             WHERE h.relay = ?1 AND h.room = ?2 AND h.message = ?3 AND h.target = ?6 \
               AND h.answer = 'posted' AND h.state IN ('handed', 'delivered') \
               AND EXISTS (SELECT 1 FROM outbox_parts p WHERE p.relay = ?1 AND p.room = ?2 \
                           AND p.source = ?3 AND p.turn = 0 AND p.state = 'confirmed') \
               AND NOT EXISTS (SELECT 1 FROM outbox_parts p WHERE p.relay = ?1 AND p.room = ?2 \
                               AND p.source = ?3 AND p.turn = 0 AND p.state != 'confirmed')",
            params![relay, room, message, prompt, now, inbox::LEAD],
        )?),
        LeadWrite::CancelRestartFollowUp {
            relay,
            room,
            message,
        } => LeadDone::Count(tx.execute(
            "DELETE FROM restart_follow_ups WHERE relay = ?1 AND room = ?2 AND message = ?3 \
             AND inbox_id IS NULL",
            params![relay, room, message],
        )?),
        LeadWrite::DispatchRestartFollowUps => {
            LeadDone::Count(dispatch_restart_follow_ups(tx, now)?)
        }
        LeadWrite::Remind {
            relay,
            room,
            message,
        } => LeadDone::Count(tx.execute(
            "UPDATE owed_replies SET reminders = reminders + 1 WHERE relay = ?1 AND room = ?2 \
             AND message = ?3 AND settled_ms IS NULL AND reminders < ?4",
            params![relay, room, message, REMINDERS_MAX],
        )?),
        LeadWrite::RemindRestart {
            relay,
            room,
            message,
        } => LeadDone::Count(tx.execute(
            &format!(
                "UPDATE restart_follow_ups AS f SET reminders = reminders + 1 WHERE f.relay = ?1 \
                 AND f.room = ?2 AND f.message = ?3 AND f.reminders < ?4 AND {}",
                restart_result_owed()
            ),
            params![relay, room, message, REMINDERS_MAX],
        )?),
    })
}

/// Called only at hub startup. Store the inbox entry and advance the restart record together.
/// A repeat start leaves delivery (including any in-doubt batch) to the inbox's normal rules.
fn dispatch_restart_follow_ups(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<usize> {
    let pending: Vec<(String, String, String, String)> = tx
        .prepare(
            "SELECT relay, room, message, prompt FROM restart_follow_ups \
             WHERE inbox_id IS NULL AND armed_ms >= ?1 ORDER BY armed_ms, rowid",
        )?
        .query_map([now - super::relay::KEEP_MS], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let mut dispatched = 0;
    for (relay, room, message, prompt) in pending {
        let tag = format!("{relay}:{room}/{message}");
        let admit = host::Admit {
            target: inbox::LEAD.into(),
            // The leading '#' keeps this ID outside the caller-provided request ID namespace.
            request_id: Some(format!("#restart:{}", inbox::digest("restart", &tag))),
            digest: inbox::digest("prompt", &prompt),
            sender: inbox::HUB_SENDER.into(),
            text: prompt,
            urgent: true,
            owner: false,
            identity: None,
        };
        let host::Admitted::Stored(id) = host::admit(tx, &admit, now)? else {
            return Err(rusqlite::Error::InvalidQuery);
        };
        dispatched += tx.execute(
            "UPDATE restart_follow_ups SET inbox_id = ?4 WHERE relay = ?1 AND room = ?2 AND message = ?3",
            params![relay, room, message, id],
        )?;
    }
    Ok(dispatched)
}

/// Use the platform's original time for freshness and cross-relay ordering. Equal timestamps do
/// not prove an order (e.g. different Telegram rooms within the same second), so reject ties.
pub(super) fn set_superkit(
    tx: &Transaction<'_>,
    source: &SuperkitSource,
    sent_ms: i64,
    enabled: bool,
    cited: bool,
    now: i64,
) -> rusqlite::Result<LeadDone> {
    if !superkit_fresh(sent_ms, now) {
        return Ok(LeadDone::Refused(SUPERKIT_EXPIRED.into()));
    }
    let identity = superkit_identity(source);
    if owner_remembered(tx, &identity)? {
        return Ok(LeadDone::Refused(OWNER_USED.into()));
    }
    // Both these checks belong in the writer: the lead can answer or be given another input,
    // and another relay can commit a newer command, while the tool is parsing the citation.
    if cited && !super::relay::superkit_current(tx, source, sent_ms)? {
        return Ok(LeadDone::Refused(SUPERKIT_NOT_CURRENT.into()));
    }
    let done = apply_superkit(tx, sent_ms, enabled)?;
    if done == LeadDone::Done {
        remember_owner(tx, &identity, now)?;
    }
    Ok(done)
}

fn set_slack_superkit(
    tx: &Transaction<'_>,
    source: &SuperkitSource,
    envelope_id: &str,
    first_received_ms: Option<i64>,
    enabled: bool,
    now: i64,
) -> rusqlite::Result<LeadDone> {
    let trigger = superkit_identity(source);
    let envelope = format!("superkit-envelope:slack:{envelope_id}");
    if owner_remembered(tx, &trigger)? || owner_remembered(tx, &envelope)? {
        return Ok(LeadDone::Refused(OWNER_USED.into()));
    }
    // Record both identities and the decision together, even on refusal. The retry-only fallback
    // timestamp is for retention, never for ordering setting changes.
    let admitted_ms = first_received_ms.unwrap_or(now);
    remember_owner(tx, &trigger, admitted_ms)?;
    remember_owner(tx, &envelope, admitted_ms)?;
    match first_received_ms {
        Some(ms) if superkit_fresh(ms, now) => apply_superkit(tx, ms, enabled),
        Some(_) => Ok(LeadDone::Refused(SUPERKIT_EXPIRED.into())),
        None => Ok(LeadDone::Refused(SUPERKIT_UNORDERABLE.into())),
    }
}

fn superkit_identity(source: &SuperkitSource) -> String {
    format!(
        "superkit:{}:{}/{}",
        source.relay, source.room, source.message
    )
}

fn superkit_fresh(sent_ms: i64, now: i64) -> bool {
    (now - super::relay::OWED_WINDOW_MS..=now).contains(&sent_ms)
}

fn apply_superkit(tx: &Transaction<'_>, sent_ms: i64, enabled: bool) -> rusqlite::Result<LeadDone> {
    let latest: Option<i64> = tx
        .query_row(
            "SELECT CAST(value AS INTEGER) FROM meta WHERE key = 'superkit.sent_ms'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if latest.is_some_and(|latest| sent_ms <= latest) {
        return Ok(LeadDone::Refused(SUPERKIT_SUPERSEDED.into()));
    }
    tx.execute(
        "INSERT INTO meta (key, value) VALUES ('superkit.enabled', ?1), ('superkit.sent_ms', ?2) \
         ON CONFLICT (key) DO UPDATE SET value = excluded.value",
        params![if enabled { "on" } else { "off" }, sent_ms.to_string()],
    )?;
    Ok(LeadDone::Done)
}

fn owner_remembered(tx: &Transaction<'_>, identity: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM once_ids WHERE target = ?1 AND identity = ?2)",
        params![OWNER_ONCE, identity],
        |r| r.get(0),
    )
}

fn remember_owner(tx: &Transaction<'_>, identity: &str, at_ms: i64) -> rusqlite::Result<bool> {
    tx.execute(
        "INSERT OR IGNORE INTO once_ids (target, identity, at_ms) VALUES (?1, ?2, ?3)",
        params![OWNER_ONCE, identity, at_ms],
    )
    .map(|inserted| inserted == 1)
}

/// Older hubs know only the message key. Keep writing it for rollback, but never expand
/// an old spend into more permissions: only this transaction writes the companion marker.
fn reset_once(
    tx: &Transaction<'_>,
    owner: &OwnerAdmission,
    target: &str,
    now: i64,
) -> rusqlite::Result<LeadDone> {
    let scoped = format!("by-target:{}", owner.identity);
    if !owner_remembered(tx, &scoped)? {
        let first = spend_once(tx, owner, now)?;
        if first != LeadDone::Done {
            return Ok(first);
        }
        remember_owner(tx, &scoped, now)?;
    }
    let account = OwnerAdmission {
        identity: format!("{target}:{}", owner.identity),
        admitted_ms: owner.admitted_ms,
    };
    spend_once(tx, &account, now)
}

/// [`LeadWrite::OwnerOnce`]: remembered with the once-only identities, for as long as they are.
pub(super) fn spend_once(
    tx: &Transaction<'_>,
    owner: &OwnerAdmission,
    now: i64,
) -> rusqlite::Result<LeadDone> {
    let spent = owner.fresh(now) && remember_owner(tx, &owner.identity, now)?;
    Ok(if spent {
        LeadDone::Done
    } else {
        LeadDone::Refused(OWNER_USED.into())
    })
}

impl Reads {
    pub(crate) fn owner_admission_refusal(
        &self,
        owner: &OwnerAdmission,
        now: i64,
    ) -> rusqlite::Result<Option<&'static str>> {
        Ok(
            (!owner.fresh(now) || self.identity_known(OWNER_ONCE, &owner.identity)?)
                .then_some(OWNER_USED),
        )
    }

    pub(crate) fn stream_jobs(&self) -> rusqlite::Result<Vec<(String, String)>> {
        let mut stmt = self
            .0
            .prepare("SELECT name, spec FROM stream_jobs ORDER BY created_ms")?;
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect()
    }

    pub(crate) fn meta(&self, key: &str) -> rusqlite::Result<Option<String>> {
        self.0
            .query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0))
            .optional()
    }

    fn answer_bounds(&self, file: &str) -> rusqlite::Result<AnswerBounds> {
        Ok(AnswerBounds {
            starts: boundaries_of(self.meta(&format!("{PROCESS_STARTS}{file}"))?.as_deref()),
            ends: boundaries_of(self.meta(&format!("{TURN_ENDS}{file}"))?.as_deref()),
            untracked_ends: false,
        })
    }

    /// Requests a 0.2.10 lead left open in the request log, oldest first. Nothing writes the log
    /// since 0.2.11; the hub hands these to Cataly once after the update.
    pub(crate) fn open_requests(&self) -> rusqlite::Result<Vec<OpenRequest>> {
        let mut stmt = self.0.prepare(
            "SELECT id, title, source, thread, next, notes FROM requests \
             WHERE closed_ms IS NULL ORDER BY id",
        )?;
        stmt.query_map([], |r| {
            Ok(OpenRequest {
                id: r.get(0)?,
                title: r.get(1)?,
                source: r.get(2)?,
                thread: r.get(3)?,
                next: r.get(4)?,
                notes: r.get(5)?,
            })
        })?
        .collect()
    }

    /// Open owed replies with reminders left, oldest first.
    pub(crate) fn owed_to_remind(&self, since_ms: i64) -> rusqlite::Result<Vec<OwedOpen>> {
        self.owed_replies(since_ms, Some(REMINDERS_MAX), "o.admitted_ms", 200)
    }

    /// Most recent open owed replies across relays, breaking admission-time ties by insertion order.
    pub(crate) fn owed_open_recent(&self, limit: i64) -> rusqlite::Result<Vec<OwedOpen>> {
        self.owed_replies(0, None, "o.admitted_ms DESC, o.rowid DESC", limit)
    }

    fn owed_replies(
        &self,
        since_ms: i64,
        reminders_max: Option<i64>,
        order_by: &str,
        limit: i64,
    ) -> rusqlite::Result<Vec<OwedOpen>> {
        let mut stmt = self.0.prepare(&format!(
            "SELECT o.relay, o.room, o.message, o.admitted_ms, o.text FROM owed_replies o \
             WHERE o.settled_ms IS NULL AND o.admitted_ms >= ?1 \
             AND (?2 IS NULL OR o.reminders < ?2) AND EXISTS (SELECT 1 FROM handoffs h \
             WHERE h.relay = o.relay AND h.room = o.room AND h.message = o.message \
             AND h.state IN ('handed', 'delivered') AND h.answer = 'waiting') \
             ORDER BY {order_by} LIMIT ?3"
        ))?;
        stmt.query_map(params![since_ms, reminders_max, limit], |r| {
            Ok(OwedOpen {
                relay: r.get(0)?,
                room: r.get(1)?,
                message: r.get(2)?,
                admitted_ms: r.get(3)?,
                text: r.get(4)?,
            })
        })?
        .collect()
    }

    /// Dispatched restart follow-ups that reached the lead since `since_ms` with no result given
    /// yet and reminders left, oldest first.
    pub(crate) fn restart_results_to_remind(
        &self,
        since_ms: i64,
    ) -> rusqlite::Result<Vec<RestartOwed>> {
        let mut stmt = self.0.prepare(&format!(
            "SELECT f.relay, f.room, f.message FROM restart_follow_ups f \
             WHERE f.reminders < ?2 AND {} AND EXISTS (SELECT 1 FROM inbox i \
             WHERE i.id = f.inbox_id AND i.updated_ms >= ?1) ORDER BY f.armed_ms LIMIT 200",
            restart_result_owed()
        ))?;
        stmt.query_map(params![since_ms, REMINDERS_MAX], |r| {
            Ok(RestartOwed {
                relay: r.get(0)?,
                room: r.get(1)?,
                message: r.get(2)?,
            })
        })?
        .collect()
    }
}
