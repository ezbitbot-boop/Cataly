//! Typed reads over a read-only connection.

use rusqlite::{Connection, OptionalExtension, Row, params};
use tokio::sync::oneshot;

use super::{DeliveryAttempt, EventRecord, EventSummary, JobRow, RunRecord};

#[cfg(test)]
mod delivery_tests;

pub(crate) const JOB_COLUMNS: &str =
    "name, kind, trigger, held, consumed, needs_ack, next_due_ms, skipped, created_ms";
pub(crate) const RUN_COLUMNS: &str = "id, job, dry, scheduled_ms, started_ms, pid, ended_ms, exit_code, signal, \
     timed_out, state, outcome, stdout_path, stderr_path, bytes, output_hash, kept";
const EVENT_COLUMNS: &str =
    "id, at_ms, job, subject, kind, severity, text, body, body_path, urgent, dry";
const AFTER_ID: &str = "WHERE id > ?1 ORDER BY id LIMIT ?2";
const SINCE_TIME: &str = "WHERE at_ms >= ?1 ORDER BY id LIMIT ?2";

// The states are disjoint. Merge the two ordered partial indexes with one page limit,
// rather than walking past every settled destination in the primary key.
const WAITING_DELIVERIES: &str = "SELECT event_id, destination, 0 AS uncertain, retry_done, attempted_ms, NULL \
     FROM event_deliveries WHERE state = 'waiting' \
     UNION ALL \
     SELECT event_id, destination, 1, retry_done, attempted_ms, detail \
     FROM event_deliveries WHERE state = 'uncertain' AND retry_done = 0 \
     ORDER BY event_id, destination LIMIT ?1";

/// The router and followers release the read snapshot before awaiting a delivery. Bound the
/// batch by payload as well as rows, so a slow reader cannot pin hundreds of large bodies.
const BATCH_ROWS: u32 = 256;
const BATCH_BYTES: usize = 1024 * 1024;

pub(crate) struct EventBatch {
    pub(crate) events: Vec<EventRecord>,
    /// Includes rows skipped by the router. A page of skipped rows must still advance.
    pub(crate) through: Option<i64>,
    /// Another read is needed before waiting for a wake-up.
    pub(crate) full: bool,
}

fn event_batch(
    mut rows: rusqlite::Rows<'_>,
    byte_limit: usize,
    mut first: Option<oneshot::Sender<EventRecord>>,
) -> rusqlite::Result<EventBatch> {
    let mut batch = EventBatch {
        events: Vec::new(),
        through: None,
        full: false,
    };
    let mut bytes = 0;
    let mut scanned = 0;
    while let Some(row) = rows.next()? {
        scanned += 1;
        // at_ms is NOT NULL except for the unmatched side of the router's left join.
        if matches!(row.get_ref(1)?, rusqlite::types::ValueRef::Null) {
            batch.through = Some(row.get(0)?);
        } else {
            let event = event_from_row(row)?;
            batch.through = Some(event.id);
            bytes += event.job.len()
                + event.subject.len()
                + event.kind.len()
                + event.severity.len()
                + event.text.len()
                + event.body.as_ref().map_or(0, String::len)
                + event.body_path.as_ref().map_or(0, String::len)
                + event.fields.as_ref().map_or(0, String::len);
            // A first subscriber can send the head while this same snapshot fills the
            // page. Count it against both limits and advance through it exactly once.
            if let Some(head) = first.take() {
                let _ = head.send(event);
            } else {
                batch.events.push(event);
            }
        }
        // Include the crossing row: even a single large event advances the cursor, and the
        // next page never has to read that body a second time.
        if scanned == BATCH_ROWS || bytes >= byte_limit {
            batch.full = true;
            break;
        }
    }
    Ok(batch)
}

/// A pooled read-only connection with the store's queries.
pub(crate) struct Reads(pub(crate) Connection);

pub(crate) fn job_from_row(r: &Row<'_>) -> rusqlite::Result<JobRow> {
    Ok(JobRow {
        name: r.get(0)?,
        kind: r.get(1)?,
        trigger: r.get(2)?,
        held: r.get(3)?,
        consumed: r.get(4)?,
        needs_ack: r.get(5)?,
        next_due_ms: r.get(6)?,
        skipped: r.get(7)?,
        created_ms: r.get(8)?,
    })
}

pub(crate) fn run_from_row(r: &Row<'_>) -> rusqlite::Result<RunRecord> {
    Ok(RunRecord {
        id: r.get(0)?,
        job: r.get(1)?,
        dry: r.get(2)?,
        scheduled_ms: r.get(3)?,
        started_ms: r.get(4)?,
        pid: r.get(5)?,
        ended_ms: r.get(6)?,
        exit_code: r.get(7)?,
        signal: r.get(8)?,
        timed_out: r.get(9)?,
        state: r.get(10)?,
        outcome: r.get(11)?,
        stdout_path: r.get(12)?,
        stderr_path: r.get(13)?,
        bytes: r.get(14)?,
        output_hash: r.get(15)?,
        kept: r.get(16)?,
    })
}

fn event_from_row(r: &Row<'_>) -> rusqlite::Result<EventRecord> {
    Ok(EventRecord {
        id: r.get(0)?,
        at_ms: r.get(1)?,
        job: r.get(2)?,
        subject: r.get(3)?,
        kind: r.get(4)?,
        severity: r.get(5)?,
        text: r.get(6)?,
        body: r.get(7)?,
        body_path: r.get(8)?,
        urgent: r.get(9)?,
        dry: r.get(10)?,
        fields: r.get(11)?,
    })
}

impl Reads {
    pub(crate) fn model_change(&self, key: &str) -> rusqlite::Result<Option<(String, String)>> {
        self.0
            .query_row(
                "SELECT id, payload FROM model_changes WHERE key = ?1",
                [key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
    }

    /// A consistent copy of the whole store at `path` through SQLite's online backup, for the home
    /// backup (owner decision 16): never the live file, its WAL or its journal.
    pub(crate) fn snapshot_into(&self, path: &std::path::Path) -> rusqlite::Result<()> {
        self.0.backup(
            rusqlite::MAIN_DB,
            path,
            None::<fn(rusqlite::backup::Progress)>,
        )
    }

    /// Full records for tests of the stored stream, including dry events and private fields.
    #[cfg(test)]
    pub(crate) fn events_after(
        &self,
        after: i64,
        limit: u32,
    ) -> rusqlite::Result<Vec<EventRecord>> {
        let mut stmt = self.0.prepare_cached(&format!(
            "SELECT {EVENT_COLUMNS}, fields FROM events {AFTER_ID}"
        ))?;
        stmt.query_map(params![after, limit], event_from_row)?
            .collect()
    }

    /// Keep the cursor of every row but fetch payloads only for non-dry candidates. A single
    /// statement keeps both sides on the same snapshot across concurrent commits and pruning.
    pub(crate) fn route_batch(&self, after: i64, kinds: &str) -> rusqlite::Result<EventBatch> {
        let mut stmt = self.0.prepare_cached(
            "SELECT p.id, e.at_ms, e.job, e.subject, e.kind, e.severity, e.text, e.body, \
             e.body_path, e.urgent, e.dry, e.fields FROM events p LEFT JOIN events e \
             ON e.id = p.id AND p.dry = 0 AND p.kind IN (SELECT value FROM json_each(?2)) \
             WHERE p.id > ?1 ORDER BY p.id",
        )?;
        event_batch(stmt.query(params![after, kinds])?, BATCH_BYTES, None)
    }

    /// Each followed event gets its own frame; private fields never go on the wire.
    pub(crate) fn follow_batch(
        &self,
        after: i64,
        first: Option<oneshot::Sender<EventRecord>>,
    ) -> rusqlite::Result<EventBatch> {
        // event_batch stops stepping at the row cap. A redundant bound LIMIT makes
        // SQLite recompile this cached statement on every execution.
        let mut stmt = self.0.prepare_cached(&format!(
            "SELECT {EVENT_COLUMNS}, NULL FROM events WHERE id > ?1 ORDER BY id"
        ))?;
        // Each socket can hold a page in flight and a page of lookahead. Target half
        // the router's payload budget across both, plus their crossing rows.
        event_batch(stmt.query([after])?, BATCH_BYTES / 4, first)
    }

    /// The away digest lists event previews in ID order, never bodies or submission proof.
    pub(crate) fn event_summaries_since(
        &self,
        at_ms: i64,
        limit: u32,
    ) -> rusqlite::Result<Vec<EventSummary>> {
        let mut stmt = self.0.prepare_cached(&format!(
            "SELECT at_ms, kind, severity, text FROM events {SINCE_TIME}"
        ))?;
        stmt.query_map(params![at_ms, limit], |r| {
            Ok(EventSummary {
                at_ms: r.get(0)?,
                kind: r.get(1)?,
                severity: r.get(2)?,
                text: r.get(3)?,
            })
        })?
        .collect()
    }

    /// Control-socket events, in ID order. Stop at the first event that does not fit and return
    /// the `after` cursor for omitted events, without loading the rest of their bodies.
    pub(crate) fn event_page(
        &self,
        after: Option<i64>,
        since_ms: Option<i64>,
        limit: u32,
        mut fits: impl FnMut(&EventRecord) -> bool,
    ) -> rusqlite::Result<(Vec<EventRecord>, Option<i64>)> {
        let (selection, cursor) = match (after, since_ms) {
            (Some(id), _) => (AFTER_ID, Some(id)),
            (None, Some(ms)) => (SINCE_TIME, Some(ms)),
            (None, None) => ("ORDER BY id DESC LIMIT ?1", None),
        };
        // `fields` is never serialized. Leave large proofs in SQLite until `events.body`.
        let mut stmt = self.0.prepare_cached(&format!(
            "SELECT {EVENT_COLUMNS}, NULL FROM events {selection}"
        ))?;
        let mut rows = match cursor {
            Some(start) => stmt.query(params![start, limit])?,
            None => stmt.query([limit])?,
        };
        let mut events = Vec::new();
        let mut more = None;
        while let Some(row) = rows.next()? {
            let event = event_from_row(row)?;
            if fits(&event) {
                events.push(event);
                continue;
            }
            more = if cursor.is_some() {
                events.last().map(|e| e.id)
            } else {
                // Replay the selected range from its oldest ID. IDs can have gaps. Keep `rows`
                // active so this ID-only query sees the same snapshot even across a prune.
                let oldest: i64 = self
                    .0
                    .prepare_cached(
                        "SELECT MIN(id) FROM (SELECT id FROM events ORDER BY id DESC LIMIT ?1)",
                    )?
                    .query_row([limit], |r| r.get(0))?;
                Some(oldest - 1)
            };
            break;
        }
        if cursor.is_none() {
            events.reverse();
        }
        Ok((events, more))
    }

    /// The room recorded by the due event that named the answer ID for this owner message (empty
    /// for a timer's, which names none), or `None` when no such event exists. Only events since
    /// the timer was set or the promising answer posted are read.
    pub(crate) fn answer_occurrence(
        &self,
        kind: crate::jobs::event::EventKind,
        since_ms: i64,
        subject: Option<&str>,
        id: &str,
        reference: &str,
    ) -> rusqlite::Result<Option<String>> {
        self.0
            .prepare_cached(
                "SELECT COALESCE(json_extract(fields, '$.room'), '') FROM events WHERE at_ms >= ?1 AND kind = ?2 \
                 AND (?3 IS NULL OR subject = ?3) \
                 AND CASE WHEN json_valid(fields) THEN json_extract(fields, '$.id') = ?4 \
                 AND json_extract(fields, '$.answers') = ?5 END LIMIT 1",
            )?
            .query_row(
                params![since_ms, kind.name(), subject, id, reference],
                |r| r.get::<_, String>(0),
            )
            .optional()
    }

    /// The first report, submission or end of the named work session since the promise.
    pub(crate) fn work_end_after(
        &self,
        key: &str,
        since_ms: i64,
    ) -> rusqlite::Result<Option<(i64, String)>> {
        use crate::jobs::event::EventKind;
        self.0
            .prepare_cached(
                "SELECT at_ms, kind FROM ( \
                 SELECT at_ms, kind FROM events WHERE subject = ?1 AND at_ms >= ?2 \
                   AND kind IN (?3, ?4) AND NOT dry \
                 UNION ALL \
                 SELECT at_ms, 'work.report' FROM reports WHERE key = ?1 AND at_ms >= ?2 \
                 ) ORDER BY at_ms LIMIT 1",
            )?
            .query_row(
                params![
                    key,
                    since_ms,
                    EventKind::WorkSubmitted.name(),
                    EventKind::WorkEnded.name()
                ],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
    }

    /// Whether Cataly was told that the owner answered decision `key` as asked the time `ask`
    /// names: the told event and the decision's record are written apart, so the event is the
    /// record that it went out.
    pub(crate) fn decision_told(&self, key: &str, ask: &str) -> rusqlite::Result<bool> {
        self.0
            .prepare_cached(
                "SELECT 1 FROM events WHERE kind = ?1 AND subject = ?2 \
                 AND CASE WHEN json_valid(fields) THEN json_extract(fields, '$.ask') = ?3 END \
                 LIMIT 1",
            )?
            .exists(params![
                crate::jobs::event::EventKind::DecisionReplied.name(),
                key,
                ask
            ])
    }

    pub(crate) fn last_event_id(&self) -> rusqlite::Result<i64> {
        self.0
            .query_row("SELECT COALESCE(MAX(id), 0) FROM events", [], |r| r.get(0))
    }

    pub(crate) fn event(&self, id: i64) -> rusqlite::Result<Option<EventRecord>> {
        self.0
            .query_row(
                &format!("SELECT {EVENT_COLUMNS}, fields FROM events WHERE id = ?1"),
                [id],
                event_from_row,
            )
            .optional()
    }

    /// New destinations and uncertain destinations whose one retry decision is still open.
    pub(crate) fn waiting_deliveries(&self, limit: u32) -> rusqlite::Result<Vec<DeliveryAttempt>> {
        let mut stmt = self.0.prepare_cached(WAITING_DELIVERIES)?;
        stmt.query_map([limit], |r| {
            Ok(DeliveryAttempt {
                event_id: r.get(0)?,
                destination: r.get(1)?,
                uncertain: r.get(2)?,
                retry_done: r.get(3)?,
                attempted_ms: r.get(4)?,
                proof: r.get(5)?,
            })
        })?
        .collect()
    }

    /// Delivery states of one event: (destination, state, detail).
    #[cfg(test)]
    pub(crate) fn deliveries(
        &self,
        event_id: i64,
    ) -> rusqlite::Result<Vec<(String, String, Option<String>)>> {
        let mut stmt = self.0.prepare_cached(
            "SELECT destination, state, detail FROM event_deliveries WHERE event_id = ?1 ORDER BY destination",
        )?;
        stmt.query_map([event_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect()
    }

    pub(crate) fn jobs(&self) -> rusqlite::Result<Vec<JobRow>> {
        let mut stmt = self
            .0
            .prepare_cached(&format!("SELECT {JOB_COLUMNS} FROM jobs ORDER BY name"))?;
        stmt.query_map([], job_from_row)?.collect()
    }

    pub(crate) fn job(&self, name: &str) -> rusqlite::Result<Option<JobRow>> {
        self.0
            .prepare_cached(&format!("SELECT {JOB_COLUMNS} FROM jobs WHERE name = ?1"))?
            .query_row([name], job_from_row)
            .optional()
    }

    /// The account a relay's intake state is bound to (Slack: `<workspace>/<account>`).
    pub(crate) fn binding(&self, relay: &str) -> rusqlite::Result<Option<String>> {
        self.0
            .query_row(
                "SELECT account FROM bindings WHERE relay = ?1",
                [relay],
                |r| r.get(0),
            )
            .optional()
    }

    /// Transition memory of one job: (subject, condition) to value.
    pub(crate) fn memory(
        &self,
        job: &str,
        dry: bool,
    ) -> rusqlite::Result<Vec<(String, String, String)>> {
        let mut stmt = self.0.prepare_cached(
            "SELECT subject, condition, value FROM job_memory WHERE job = ?1 AND dry = ?2 ORDER BY subject, condition",
        )?;
        stmt.query_map(params![job, dry], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect()
    }

    /// A single transition-memory value, addressed by its primary key.
    pub(crate) fn memory_value(
        &self,
        job: &str,
        subject: &str,
        condition: &str,
        dry: bool,
    ) -> rusqlite::Result<Option<String>> {
        self.0
            .prepare_cached(
                "SELECT value FROM job_memory WHERE job = ?1 AND subject = ?2 AND condition = ?3 AND dry = ?4",
            )?
            .query_row(params![job, subject, condition, dry], |r| r.get(0))
            .optional()
    }

    /// The end of the newest completed live run without an execution error.
    /// A nonzero exit is still a good tick for health: the command ran.
    pub(crate) fn last_good_run(&self, job: &str) -> rusqlite::Result<Option<i64>> {
        self.0
            .prepare_cached(
                "SELECT ended_ms FROM job_runs WHERE job = ?1 AND dry = 0 \
                 AND ended_ms IS NOT NULL AND outcome NOT GLOB 'error*' ORDER BY id DESC LIMIT 1",
            )?
            .query_row([job], |r| r.get(0))
            .optional()
    }

    /// The newest run in the job's (job, id) index range, including dry and unfinished runs.
    pub(crate) fn last_run(&self, job: &str) -> rusqlite::Result<Option<RunRecord>> {
        self.0
            .prepare_cached(&format!(
                "SELECT {RUN_COLUMNS} FROM job_runs WHERE job = ?1 ORDER BY id DESC LIMIT 1"
            ))?
            .query_row([job], run_from_row)
            .optional()
    }

    /// Tests inspect all recorded jobs, including ones absent from the current configuration.
    #[cfg(test)]
    pub(crate) fn last_runs(&self) -> rusqlite::Result<Vec<RunRecord>> {
        let mut stmt = self.0.prepare_cached(&format!(
            "SELECT {RUN_COLUMNS} FROM job_runs WHERE id IN (SELECT MAX(id) FROM job_runs GROUP BY job) ORDER BY job"
        ))?;
        stmt.query_map([], run_from_row)?.collect()
    }

    /// Earlier runs of a job that ended badly and still have output on disk.
    pub(crate) fn kept_bad_runs(
        &self,
        job: &str,
        dry: bool,
        before: i64,
    ) -> rusqlite::Result<Vec<RunRecord>> {
        let mut stmt = self.0.prepare_cached(&format!(
            "SELECT {RUN_COLUMNS} FROM job_runs WHERE job = ?1 AND dry = ?2 AND id < ?3 AND kept = 1 \
             AND outcome IS NOT NULL AND outcome NOT IN ('succeeded', 'fired') ORDER BY id"
        ))?;
        stmt.query_map(params![job, dry, before], run_from_row)?
            .collect()
    }
}
