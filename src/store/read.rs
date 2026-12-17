//! Typed reads over a read-only connection.

use rusqlite::{Connection, OptionalExtension, Row, params};

use super::{DeliveryAttempt, EventRecord, JobRow, RunRecord};

#[cfg(test)]
mod delivery_tests;

pub(crate) const JOB_COLUMNS: &str =
    "name, kind, trigger, held, consumed, needs_ack, next_due_ms, skipped, created_ms";
pub(crate) const RUN_COLUMNS: &str = "id, job, dry, scheduled_ms, started_ms, pid, ended_ms, exit_code, signal, \
     timed_out, state, outcome, stdout_path, stderr_path, bytes, output_hash, kept";
const EVENT_COLUMNS: &str =
    "id, at_ms, job, subject, kind, severity, text, body, body_path, urgent, dry, fields";

// The states are disjoint. Merge the two ordered partial indexes with one page limit,
// rather than walking past every settled destination in the primary key.
const WAITING_DELIVERIES: &str = "SELECT event_id, destination, 0 AS uncertain, retry_done, attempted_ms, NULL \
     FROM event_deliveries WHERE state = 'waiting' \
     UNION ALL \
     SELECT event_id, destination, 1, retry_done, attempted_ms, detail \
     FROM event_deliveries WHERE state = 'uncertain' AND retry_done = 0 \
     ORDER BY event_id, destination LIMIT ?1";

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

    /// Events with an ID above `after`, oldest first.
    pub(crate) fn events_after(
        &self,
        after: i64,
        limit: u32,
    ) -> rusqlite::Result<Vec<EventRecord>> {
        let mut stmt = self.0.prepare_cached(&format!(
            "SELECT {EVENT_COLUMNS} FROM events WHERE id > ?1 ORDER BY id LIMIT ?2"
        ))?;
        stmt.query_map(params![after, limit], event_from_row)?
            .collect()
    }

    /// Events at or after `at_ms`, oldest first.
    pub(crate) fn events_since(
        &self,
        at_ms: i64,
        limit: u32,
    ) -> rusqlite::Result<Vec<EventRecord>> {
        let mut stmt = self.0.prepare_cached(&format!(
            "SELECT {EVENT_COLUMNS} FROM events WHERE at_ms >= ?1 ORDER BY id LIMIT ?2"
        ))?;
        stmt.query_map(params![at_ms, limit], event_from_row)?
            .collect()
    }

    /// The newest `limit` events, oldest first.
    pub(crate) fn events_latest(&self, limit: u32) -> rusqlite::Result<Vec<EventRecord>> {
        let mut stmt = self.0.prepare_cached(&format!(
            "SELECT {EVENT_COLUMNS} FROM events ORDER BY id DESC LIMIT ?1"
        ))?;
        let mut events = stmt
            .query_map([limit], event_from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        events.reverse();
        Ok(events)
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
                &format!("SELECT {EVENT_COLUMNS} FROM events WHERE id = ?1"),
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
