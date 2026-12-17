use rusqlite::{Connection, StatementStatus};

use super::{Reads, WAITING_DELIVERIES};

// Measure work, not wall time or EXPLAIN wording. Neither a settled prefix nor the
// backlog beyond the page should cost a scan or a sort.
#[test]
fn delivery_page_work_is_bounded_by_the_page() -> Result<(), crate::store::StoreError> {
    let dir = crate::sys::fs::tests::scratch("delivery-page");
    let mut db = Connection::open_in_memory()?;
    crate::store::schema::migrate(&mut db, &dir.join("backup"))?;
    db.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 2003)
         INSERT INTO events (id, at_ms, job, subject, kind, severity, text, urgent, dry)
         SELECT i, i, 'j', 'j', 'run.done', 'info', 'ok', 0, 0 FROM n;
         INSERT INTO event_deliveries (event_id, destination, state, updated_ms, retry_done, attempted_ms)
         VALUES (1001, 'a', 'uncertain', 1, 1, 10), (1001, 'b', 'attempting', 1, 0, 11),
                (1002, 'z', 'waiting', 1, 0, NULL), (1002, 'a', 'uncertain', 1, 0, 12),
                (1003, 'b', 'waiting', 1, 0, NULL), (1003, 'a', 'uncertain', 1, 0, 13);
         UPDATE event_deliveries SET detail = 'receiver proof'
         WHERE event_id = 1002 AND destination = 'a';",
    )?;
    let reads = Reads(db);
    let page = || -> rusqlite::Result<i32> {
        let rows = reads.waiting_deliveries(3)?;
        let actual: Vec<_> = rows
            .iter()
            .map(|r| {
                (
                    r.event_id,
                    r.destination.as_str(),
                    r.uncertain,
                    r.attempted_ms,
                    r.proof.as_deref(),
                )
            })
            .collect();
        assert_eq!(
            actual,
            [
                (1002, "a", true, Some(12), Some("receiver proof")),
                (1002, "z", false, None, None),
                (1003, "a", true, Some(13), None)
            ]
        );
        // The page returned its statement to the connection cache. Read and clear its counter.
        let stmt = reads.0.prepare_cached(WAITING_DELIVERIES)?;
        let steps = stmt.reset_status(StatementStatus::VmStep);
        assert!(steps > 0);
        Ok(steps)
    };
    let small = page()?;
    reads.0.execute_batch(
        "INSERT INTO event_deliveries (event_id, destination, state, updated_ms)
         SELECT id, 'a', 'sent', 1 FROM events WHERE id <= 1000 UNION ALL
         SELECT id, 'b', 'waiting', 1 FROM events WHERE id > 1003;",
    )?;
    let large = page()?;
    assert!(large <= 2 * small, "VM steps grew from {small} to {large}");
    Ok(())
}
