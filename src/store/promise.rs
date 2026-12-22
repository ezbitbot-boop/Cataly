//! Confirmed relay posts: order and routing outlast the outbox text used to inspect them.

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};

use super::{
    Reads,
    coord::{self, CoordWrite, PROMISE, TIMER},
};

/// One actually posted outbox part, with text available only while it is pending inspection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PostedPart {
    pub(crate) id: i64,
    pub(crate) relay: String,
    pub(crate) room: String,
    pub(crate) message: String,
    pub(crate) source: String,
    pub(crate) turn: i64,
    pub(crate) destination: String,
    pub(crate) at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) text: Option<String>,
}

/// A queued notice that new promises are watched, to post where the promising answer went. Its ID
/// is the answer's anchor receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PromiseNotice {
    pub(crate) id: i64,
    pub(crate) destination: String,
    pub(crate) text: String,
}

/// The receipts of one answer: one turn of one request, posted in one place.
const SAME_ANSWER: &str = "g.relay = p.relay AND g.room = p.room AND g.source = p.source \
     AND g.turn = p.turn AND g.destination = p.destination";

/// An answer is read once no part of its turn still waits to be posted, wherever it goes.
const TURN_POSTED: &str = "NOT EXISTS (SELECT 1 FROM outbox_parts o WHERE o.relay = p.relay \
     AND o.room = p.room AND o.source = p.source AND o.turn = p.turn AND o.state = 'pending')";

#[cfg(test)]
pub(super) fn mark_read(tx: &Transaction<'_>, id: i64) -> rusqlite::Result<()> {
    tx.execute("UPDATE posted_parts SET pending = 0 WHERE id = ?1", [id])?;
    Ok(())
}

/// [`RelayWrite::PromiseRead`](super::relay::RelayWrite::PromiseRead): `false`, with nothing
/// written, unless `anchor` is still the newest pending receipt of its eligible answer.
pub(super) fn read_answer(
    tx: &Transaction<'_>,
    anchor: &PostedPart,
    watches: &[(String, String)],
    notice: Option<&str>,
    promised: bool,
    now: i64,
) -> rusqlite::Result<bool> {
    let current: bool = tx.query_row(
        &format!(
            "SELECT EXISTS (SELECT 1 FROM posted_parts p WHERE p.id = ?1 AND p.pending = 1 \
             AND p.relay = ?2 AND p.room = ?3 AND p.message = ?4 AND p.source = ?5 \
             AND p.turn = ?6 AND p.destination = ?7 AND {TURN_POSTED} \
             AND p.id = (SELECT MAX(g.id) FROM posted_parts g WHERE g.pending = 1 AND {SAME_ANSWER}))"
        ),
        params![
            anchor.id,
            anchor.relay,
            anchor.room,
            anchor.message,
            anchor.source,
            anchor.turn,
            anchor.destination,
        ],
        |r| r.get(0),
    )?;
    if !current {
        return Ok(false);
    }
    if promised {
        tx.execute(
            "UPDATE posted_parts SET promised = 1 WHERE id = ?1",
            [anchor.id],
        )?;
    }
    for (id, doc) in watches {
        let put = CoordWrite::Put {
            kind: PROMISE.into(),
            id: id.clone(),
            doc: doc.clone(),
            expect: None,
        };
        coord::write(tx, &put, now)?;
    }
    if !watches.is_empty()
        && let Some(text) = notice.filter(|t| !t.trim().is_empty())
    {
        tx.execute(
            "INSERT INTO promise_notices (id, relay, destination, text, at_ms) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![anchor.id, anchor.relay, anchor.destination, text, now],
        )?;
    }
    tx.execute(
        "UPDATE posted_parts SET pending = 0 WHERE pending = 1 AND relay = ?1 AND room = ?2 \
         AND source = ?3 AND turn = ?4 AND destination = ?5",
        params![
            anchor.relay,
            anchor.room,
            anchor.source,
            anchor.turn,
            anchor.destination,
        ],
    )?;
    Ok(true)
}

/// Deleting the notice is the claim: whoever deletes it sends it, before the network call.
pub(super) fn take_notice(tx: &Transaction<'_>, relay: &str, id: i64) -> rusqlite::Result<bool> {
    Ok(tx.execute(
        "DELETE FROM promise_notices WHERE relay = ?1 AND id = ?2",
        params![relay, id],
    )? == 1)
}

impl Reads {
    /// The receipt high-water mark, including IDs removed by maintenance or relay reset.
    pub(crate) fn last_post_id(&self) -> rusqlite::Result<i64> {
        self.0.query_row(
            "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'posted_parts'), 0)",
            [],
            |r| r.get(0),
        )
    }

    pub(crate) fn post_exists(&self, id: i64) -> rusqlite::Result<bool> {
        self.0.query_row(
            "SELECT EXISTS (SELECT 1 FROM posted_parts WHERE id = ?1)",
            [id],
            |r| r.get(0),
        )
    }

    #[cfg(test)]
    pub(crate) fn pending_posts(&self, limit: u32) -> rusqlite::Result<Vec<PostedPart>> {
        let mut stmt = self.0.prepare_cached(
            "SELECT p.id, p.relay, p.room, p.message, p.source, p.turn, p.destination, p.at_ms, o.text \
             FROM posted_parts p LEFT JOIN outbox_parts o ON o.relay = p.relay AND o.room = p.room \
             AND o.source = p.source AND o.idx = p.idx AND o.state = 'confirmed' AND o.files IS NULL \
             WHERE p.pending = 1 ORDER BY p.id LIMIT ?1",
        )?;
        stmt.query_map([limit], |r| {
            Ok(PostedPart {
                id: r.get(0)?,
                relay: r.get(1)?,
                room: r.get(2)?,
                message: r.get(3)?,
                source: r.get(4)?,
                turn: r.get(5)?,
                destination: r.get(6)?,
                at_ms: r.get(7)?,
                text: r.get(8)?,
            })
        })?
        .collect()
    }

    /// Probe receipts, watches and expired stop marks in one snapshot. Consuming a receipt can
    /// create a watch in the same commit, so an idle reader must not miss both sides of it.
    pub(crate) fn promise_poll(
        &self,
        limit: u32,
        end: &str,
        before: i64,
    ) -> rusqlite::Result<(Vec<PostedPart>, bool)> {
        let (pending, watching): (bool, bool) = self
            .0
            .prepare_cached(
                "SELECT EXISTS (SELECT 1 FROM posted_parts WHERE pending = 1), \
                 EXISTS (SELECT 1 FROM coord WHERE kind = ?1) OR \
                 EXISTS (SELECT 1 FROM coord WHERE kind = ?2 AND at_ms < ?3)",
            )?
            .query_row(params![PROMISE, end, before], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?;
        let answers = if pending {
            self.pending_answers(limit)?
        } else {
            Vec::new()
        };
        Ok((answers, watching))
    }

    /// Answers to read for promises, oldest first: for each turn of a request posted in one place
    /// whose parts are all posted, its newest pending receipt with the posted words of its pending
    /// parts joined in part order. File captions and parts whose outbox text is gone add none;
    /// `text` is `None` when no words remain. An answer still posting never holds back a later
    /// one.
    pub(crate) fn pending_answers(&self, limit: u32) -> rusqlite::Result<Vec<PostedPart>> {
        let mut answers = self
            .0
            .prepare_cached(&format!(
                "SELECT p.id, p.relay, p.room, p.message, p.source, p.turn, p.destination, p.at_ms \
                 FROM posted_parts p WHERE p.pending = 1 AND {TURN_POSTED} \
                 AND p.id = (SELECT MAX(g.id) FROM posted_parts g WHERE g.pending = 1 AND {SAME_ANSWER}) \
                 ORDER BY p.id LIMIT ?1"
            ))?
            .query_map([limit], |r| {
                Ok(PostedPart {
                    id: r.get(0)?,
                    relay: r.get(1)?,
                    room: r.get(2)?,
                    message: r.get(3)?,
                    source: r.get(4)?,
                    turn: r.get(5)?,
                    destination: r.get(6)?,
                    at_ms: r.get(7)?,
                    text: None,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if answers.is_empty() {
            return Ok(answers);
        }
        let mut words = self.0.prepare_cached(
            "SELECT o.text, o.newline_after, o.idx FROM posted_parts p JOIN outbox_parts o ON o.relay = p.relay \
             AND o.room = p.room AND o.source = p.source AND o.idx = p.idx \
             AND o.state = 'confirmed' AND o.files IS NULL \
             WHERE p.pending = 1 AND p.relay = ?1 AND p.room = ?2 AND p.source = ?3 \
             AND p.turn = ?4 AND p.destination = ?5 ORDER BY p.idx",
        )?;
        for answer in &mut answers {
            let parts = words
                .query_map(
                    params![
                        answer.relay,
                        answer.room,
                        answer.source,
                        answer.turn,
                        answer.destination
                    ],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, bool>(1)?,
                            r.get::<_, i64>(2)?,
                        ))
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            // Restore the actual line break, or separate nonadjacent parts (posted elsewhere or
            // not posted). Without a line break, continue the same sentence at the word boundary.
            answer.text = (!parts.is_empty()).then(|| {
                let mut text = String::new();
                for (i, (part, _, idx)) in parts.iter().enumerate() {
                    if let Some((_, newline, previous)) =
                        i.checked_sub(1).and_then(|i| parts.get(i))
                    {
                        text.push(if *newline || previous.saturating_add(1) != *idx {
                            '\n'
                        } else {
                            ' '
                        });
                    }
                    text.push_str(part.trim());
                }
                text
            });
        }
        Ok(answers)
    }

    /// Queued promise notices of one relay, oldest first.
    pub(crate) fn promise_notices(
        &self,
        relay: &str,
        limit: u32,
    ) -> rusqlite::Result<Vec<PromiseNotice>> {
        self.0
            .prepare_cached(
                "SELECT id, destination, text FROM promise_notices WHERE relay = ?1 \
                 ORDER BY id LIMIT ?2",
            )?
            .query_map(params![relay, limit], |r| {
                Ok(PromiseNotice {
                    id: r.get(0)?,
                    destination: r.get(1)?,
                    text: r.get(2)?,
                })
            })?
            .collect()
    }

    /// Newest later receipt in the same actual room from a different, fully confirmed turn.
    pub(crate) fn followed_post(
        &self,
        anchor: &PostedPart,
        after: i64,
        since_ms: Option<i64>,
    ) -> rusqlite::Result<Option<(i64, i64)>> {
        self.0
            .prepare_cached(
                "SELECT id, at_ms FROM posted_parts p WHERE relay = ?1 AND destination = ?2 \
                 AND id > ?3 AND (?4 IS NULL OR at_ms >= ?4) \
                 AND NOT (room = ?5 AND source = ?6 AND turn = ?7) \
                 AND NOT EXISTS (SELECT 1 FROM outbox_parts o WHERE o.relay = p.relay \
                     AND o.room = p.room AND o.source = p.source AND o.turn = p.turn \
                     AND o.state <> 'confirmed') \
                 ORDER BY id DESC LIMIT 1",
            )?
            .query_row(
                params![
                    anchor.relay,
                    anchor.destination,
                    after.max(anchor.id),
                    since_ms,
                    anchor.room,
                    anchor.source,
                    anchor.turn,
                ],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
    }

    pub(crate) fn timer_follow_up(
        &self,
        relay: &str,
        room: &str,
        message: &str,
        after: i64,
    ) -> rusqlite::Result<bool> {
        timer_post(&self.0, relay, room, message, after)
            .map(|post| post.is_some_and(|(_, pending)| !pending))
    }

    /// Any uninspected part of this request might make a new promise, even in a different room
    /// or when a later part of the same answer has already been inspected.
    pub(crate) fn timer_latest_pending(
        &self,
        relay: &str,
        room: &str,
        message: &str,
    ) -> rusqlite::Result<bool> {
        self.0.query_row(
            "SELECT EXISTS (SELECT 1 FROM posted_parts WHERE relay = ?1 AND room = ?2 \
             AND message = ?3 AND pending = 1)",
            params![relay, room, message],
            |r| r.get(0),
        )
    }
}

fn timer_post(
    conn: &Connection,
    relay: &str,
    room: &str,
    message: &str,
    after: i64,
) -> rusqlite::Result<Option<(i64, bool)>> {
    // Use the last confirmed original part, in part order. An original part from before the
    // migration can still locate the room, but never counts as a receipt after the cutoff.
    conn.prepare_cached(
        "WITH promised AS (SELECT id, source, turn, destination FROM posted_parts \
             WHERE relay = ?1 AND room = ?2 AND message = ?3 AND promised = 1 \
             ORDER BY id DESC LIMIT 1), \
         target AS (SELECT COALESCE( \
             (SELECT destination FROM promised), \
             (SELECT destination FROM ( \
                 SELECT idx, destination, 0 AS legacy FROM posted_parts \
                 WHERE relay = ?1 AND room = ?2 AND source = ?3 AND turn = 0 \
                 UNION ALL SELECT idx, destination, 1 FROM outbox_parts WHERE relay = ?1 \
                 AND room = ?2 AND source = ?3 AND turn = 0 AND state = 'confirmed' \
                 AND destination IS NOT NULL) ORDER BY idx DESC, legacy LIMIT 1), \
             CASE WHEN NOT EXISTS (SELECT 1 FROM outbox_parts WHERE relay = ?1 AND room = ?2 \
                 AND source = ?3 AND turn = 0 AND state = 'pending') THEN ?2 END) AS destination) \
         SELECT id, pending FROM posted_parts WHERE relay = ?1 \
         AND id > MAX(?4, COALESCE((SELECT id FROM promised), 0)) \
         AND destination = (SELECT destination FROM target) \
         AND NOT (room = ?2 AND source = COALESCE((SELECT source FROM promised), ?3) \
                  AND turn = COALESCE((SELECT turn FROM promised), 0)) ORDER BY id DESC LIMIT 1",
    )?
    .query_row(params![relay, room, message, after], |r| {
        Ok((r.get(0)?, r.get(1)?))
    })
    .optional()
}

/// Keep at least relay retention. A live timer, including one on a long-lived cron, needs the
/// last original part's destination and only the latest proof of a follow-up in that room.
pub(super) fn maintain(tx: &Transaction<'_>, old: i64) -> rusqlite::Result<()> {
    let mut stmt = tx.prepare_cached(
        "SELECT CASE WHEN json_valid(doc) THEN CASE WHEN json_type(doc, '$.message') = 'text' \
         THEN json_extract(doc, '$.message') END END FROM coord WHERE kind = ?1",
    )?;
    let timers = stmt.query_map([TIMER], |r| r.get::<_, Option<String>>(0))?;
    let mut keep = Vec::new();
    for timer in timers {
        let Some(reference) = timer? else { continue };
        let Some((relay, place)) = reference.split_once(':') else {
            continue;
        };
        let Some((room, message)) = place.rsplit_once('/') else {
            continue;
        };
        keep.extend(
            tx.prepare_cached(
                "SELECT id FROM posted_parts WHERE relay = ?1 AND room = ?2 AND source = ?3 \
                 AND turn = 0 ORDER BY idx DESC LIMIT 1",
            )?
            .query_row(params![relay, room, message], |r| r.get::<_, i64>(0))
            .optional()?,
        );
        keep.extend(
            tx.prepare_cached(
                "SELECT id FROM posted_parts WHERE relay = ?1 AND room = ?2 AND message = ?3 \
                 AND promised = 1 ORDER BY id DESC LIMIT 1",
            )?
            .query_row(params![relay, room, message], |r| r.get::<_, i64>(0))
            .optional()?,
        );
        keep.extend(timer_post(tx, relay, room, message, 0)?.map(|(id, _)| id));
    }
    tx.execute(
        "DELETE FROM posted_parts WHERE at_ms < ?1 AND id NOT IN (SELECT value FROM json_each(?2))",
        params![old, serde_json::json!(keep).to_string()],
    )?;
    tx.execute("DELETE FROM promise_notices WHERE at_ms < ?1", [old])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::store::relay::{self, KEEP_MS, RelayWrite};
    use crate::store::schema;

    type Part<'a> = (&'a str, &'a str, &'a str, i64);

    fn db() -> Reads {
        let mut conn = Connection::open_in_memory().unwrap();
        schema::migrate(&mut conn, Path::new("")).unwrap();
        Reads(conn)
    }

    fn queued(db: &Reads, part: Part<'_>, dest: Option<&str>, turn: i64, caption: bool) {
        let (relay, room, source, idx) = part;
        db.0.execute(
            "INSERT INTO outbox_parts (relay, room, source, idx, text, nonce, state, created_ms, \
             updated_ms, destination, turn, files) VALUES (?1, ?2, ?3, ?4, 'words', 'nonce', \
             'pending', 1, 1, ?5, ?6, ?7)",
            params![
                relay,
                room,
                source,
                idx,
                dest,
                turn,
                caption.then_some("[]")
            ],
        )
        .unwrap();
    }

    fn change(db: &mut Reads, change: &RelayWrite, at: i64) {
        let tx = db.0.transaction().unwrap();
        relay::write(&tx, change, at).unwrap();
        tx.commit().unwrap();
    }

    fn confirm(db: &mut Reads, part: Part<'_>, at: i64) -> i64 {
        let (relay, room, source, idx) = part;
        change(
            db,
            &RelayWrite::PartDone {
                relay: relay.into(),
                room: room.into(),
                source: source.into(),
                idx,
                remote: "remote".into(),
                linked: false,
            },
            at,
        );
        db.last_post_id().unwrap()
    }

    #[test]
    fn receipt_order_follows_confirmation_and_ack_leaves_the_receipt() {
        let mut db = db();
        let first_queued = ("slack", "channel", "123.456~timer~2", 0);
        let caption = ("slack", "channel", "123.457", 0);
        let no_destination = ("slack", "channel", "123.458", 0);
        queued(&db, first_queued, Some("thread"), 2, false);
        queued(&db, caption, Some("channel"), 0, true);
        queued(&db, no_destination, None, 0, false);

        assert_eq!(confirm(&mut db, no_destination, 10), 0);
        let early = confirm(&mut db, caption, 30);
        let late = confirm(&mut db, first_queued, 20);
        assert!(
            late > early,
            "a clock jump does not reorder confirmed posts"
        );
        assert_eq!(confirm(&mut db, first_queued, 40), late);
        let all = db.pending_posts(10).unwrap();
        assert_eq!(db.pending_posts(1).unwrap(), all[..1]);
        assert_eq!(all[0].message, "123.457");
        assert!(all[0].text.is_none(), "file captions are not read as words");
        assert_eq!(
            all[1],
            PostedPart {
                id: late,
                relay: "slack".into(),
                room: "channel".into(),
                message: "123.456".into(),
                source: "123.456~timer~2".into(),
                turn: 2,
                destination: "thread".into(),
                at_ms: 20,
                text: Some("words".into()),
            }
        );

        change(&mut db, &RelayWrite::PostRead { id: early }, 50);
        assert_eq!(db.pending_posts(10).unwrap(), all[1..]);
        assert!(db.post_exists(early).unwrap());
    }

    #[test]
    fn promises_and_timers_only_count_confirmed_follow_ups_in_the_actual_room() {
        let mut db = db();
        let original = ("discord", "request", "42", 0);
        let sibling = ("discord", "request", "42", 1);
        let next_turn = ("discord", "request", "42", 2);
        queued(&db, original, Some("thread"), 0, false);
        let mark = confirm(&mut db, original, 10);
        let anchor = db.pending_posts(1).unwrap().pop().unwrap();
        queued(&db, sibling, Some("thread"), 0, false);
        let sibling = confirm(&mut db, sibling, 11);
        change(&mut db, &RelayWrite::PostRead { id: sibling }, 11);
        let wrong_room = ("discord", "request", "42~wrong", 0);
        queued(&db, wrong_room, Some("request"), 0, false);
        let wrong_room = confirm(&mut db, wrong_room, 12);
        let wrong_relay = ("slack", "request", "42~wrong", 0);
        queued(&db, wrong_relay, Some("thread"), 0, false);
        confirm(&mut db, wrong_relay, 13);
        queued(&db, next_turn, Some("thread"), 1, false);

        assert_eq!(db.followed_post(&anchor, mark, None).unwrap(), None);
        assert!(!db.timer_follow_up("discord", "request", "42", 0).unwrap());
        // The wall clock moved back. A later receipt still keeps a timed promise.
        let follow = confirm(&mut db, next_turn, 9);
        assert_eq!(
            db.followed_post(&anchor, mark, None).unwrap(),
            Some((follow, 9))
        );
        assert_eq!(db.followed_post(&anchor, mark, Some(10)).unwrap(), None);
        assert!(
            !db.timer_follow_up("discord", "request", "42", mark)
                .unwrap()
        );
        assert!(
            !db.timer_follow_up("discord", "request", "42", follow)
                .unwrap()
        );
        assert!(db.timer_latest_pending("discord", "request", "42").unwrap());
        change(&mut db, &RelayWrite::PostRead { id: follow }, 15);
        assert!(db.timer_latest_pending("discord", "request", "42").unwrap());
        change(&mut db, &RelayWrite::PostRead { id: wrong_room }, 15);
        change(&mut db, &RelayWrite::PostRead { id: mark }, 15);
        assert!(!db.timer_latest_pending("discord", "request", "42").unwrap());
        assert!(
            db.timer_follow_up("discord", "request", "42", mark)
                .unwrap()
        );
    }

    #[test]
    fn a_local_control_receipt_is_not_a_lead_follow_up() {
        let mut db = db();
        let original = ("discord", "room", "42", 0);
        let control = ("discord", "room", "43", 0);
        queued(&db, original, Some("room"), 0, false);
        let mark = confirm(&mut db, original, 10);
        let anchor = db.pending_answers(1).unwrap().remove(0);
        change(
            &mut db,
            &RelayWrite::Handed {
                relay: "discord".into(),
                room: "room".into(),
                message: "43".into(),
                seq: 2,
                target: relay::SUPERKIT_TARGET.into(),
                request_id: "control".into(),
                digest: "digest".into(),
                words: None,
            },
            11,
        );
        queued(&db, control, Some("room"), 0, false);
        assert_eq!(confirm(&mut db, control, 12), mark);
        assert_eq!(db.followed_post(&anchor, mark, None).unwrap(), None);
        assert_eq!(db.pending_answers(10).unwrap(), [anchor]);
    }

    #[test]
    fn timer_waits_for_the_original_destination_instead_of_using_the_parent() {
        let mut db = db();
        let initial = ("discord", "parent", "42", 0);
        let unrelated = ("discord", "parent", "43", 0);
        queued(&db, initial, Some("thread"), 0, false);
        queued(&db, unrelated, Some("parent"), 0, false);
        let wrong_room = confirm(&mut db, unrelated, 10);
        change(&mut db, &RelayWrite::PostRead { id: wrong_room }, 10);
        assert!(!db.timer_follow_up("discord", "parent", "42", 0).unwrap());

        confirm(&mut db, initial, 11);
        let follow = ("discord", "thread", "44", 0);
        queued(&db, follow, Some("thread"), 0, false);
        let right_room = confirm(&mut db, follow, 12);
        change(&mut db, &RelayWrite::PostRead { id: right_room }, 12);
        assert!(db.timer_follow_up("discord", "parent", "42", 0).unwrap());
    }

    #[test]
    fn confirmed_adjacent_parts_keep_the_line_break_removed_by_the_splitter() {
        let mut db = db();
        let text = format!(
            "Internal case {}\nI'll report in 30 minutes.",
            "X".repeat(32)
        );
        let parts = crate::relay::text::split_parts(&text, 56).unwrap();
        assert_eq!(parts.len(), 2);
        change(
            &mut db,
            &RelayWrite::Outbox {
                recall: None,
                relay: "slack".into(),
                room: "channel".into(),
                source: "100".into(),
                parts: parts
                    .into_iter()
                    .enumerate()
                    .map(|(i, p)| (format!("nonce{i}"), p.text, p.newline_after))
                    .collect(),
                to: Some("thread".into()),
                files: None,
            },
            1,
        );
        db.0.execute(
            "UPDATE outbox_parts SET destination = 'thread' WHERE idx = 1",
            [],
        )
        .unwrap();
        confirm(&mut db, ("slack", "channel", "100", 0), 10);
        confirm(&mut db, ("slack", "channel", "100", 1), 11);
        let answers = db.pending_answers(10).unwrap();
        assert_eq!(answers.len(), 1);
        assert_eq!(answers[0].text.as_deref(), Some(text.as_str()));
    }

    #[test]
    fn reset_forgets_receipts_but_never_reuses_the_cutoff() {
        let mut db = db();
        let part = ("discord", "room", "42", 0);
        queued(&db, part, Some("room"), 0, false);
        let before = confirm(&mut db, part, 10);
        change(
            &mut db,
            &RelayWrite::Reset {
                relay: "discord".into(),
            },
            20,
        );
        assert_eq!(db.last_post_id().unwrap(), before);
        assert!(!db.post_exists(before).unwrap());
        assert_eq!(db.pending_posts(1).unwrap().len(), 0);
        queued(&db, part, Some("room"), 0, false);
        assert!(confirm(&mut db, part, 30) > before);
    }

    #[test]
    fn old_timer_evidence_outlives_its_outbox_but_not_the_timer() {
        let mut db = db();
        let initial = ("discord", "request", "42", 0);
        let older = ("discord", "other_request", "43", 0);
        let latest = ("discord", "other_request", "44", 0);
        queued(&db, initial, Some("thread"), 0, false);
        let cutoff = confirm(&mut db, initial, 10);
        queued(&db, older, Some("thread"), 0, false);
        let expendable = confirm(&mut db, older, 11);
        queued(&db, latest, Some("thread"), 0, false);
        let kept = confirm(&mut db, latest, 12);
        change(&mut db, &RelayWrite::PostRead { id: kept }, 12);
        db.0.execute(
            "INSERT INTO coord (kind, id, doc, version, at_ms) VALUES (?1, 'timer', ?2, 1, 1)",
            params![TIMER, r#"{"message":"discord:request/42"}"#],
        )
        .unwrap();
        let clean = |db: &mut Reads| {
            let tx = db.0.transaction().unwrap();
            relay::maintain(&tx, KEEP_MS + 20).unwrap();
            tx.commit().unwrap();
        };

        clean(&mut db);
        assert!(!db.post_exists(expendable).unwrap());
        assert!(
            db.timer_follow_up("discord", "request", "42", cutoff)
                .unwrap()
        );
        assert!(db.post_exists(kept).unwrap());
        db.0.execute("DELETE FROM coord WHERE kind = ?1", [TIMER])
            .unwrap();
        clean(&mut db);
        assert!(
            !db.timer_follow_up("discord", "request", "42", cutoff)
                .unwrap()
        );
        assert!(!db.post_exists(kept).unwrap());
        assert_eq!(db.last_post_id().unwrap(), kept);
    }

    fn words(db: &Reads, part: Part<'_>, text: &str) {
        let (relay, room, source, idx) = part;
        db.0.execute(
            "UPDATE outbox_parts SET text = ?5 WHERE relay = ?1 AND room = ?2 AND source = ?3 \
             AND idx = ?4",
            params![relay, room, source, idx, text],
        )
        .unwrap();
    }

    fn promise_read(
        db: &mut Reads,
        anchor: &PostedPart,
        watches: &[(&str, &str)],
        notice: Option<&str>,
    ) -> rusqlite::Result<bool> {
        let tx = db.0.transaction().unwrap();
        let change = RelayWrite::PromiseRead {
            anchor: anchor.clone(),
            watches: watches
                .iter()
                .map(|(id, doc)| ((*id).into(), (*doc).into()))
                .collect(),
            notice: notice.map(Into::into),
            promised: !watches.is_empty(),
        };
        let done = relay::write(&tx, &change, 20)?;
        tx.commit().unwrap();
        Ok(done == relay::RelayDone::PromiseRead(true))
    }

    fn watch(db: &Reads, id: &str) -> Option<String> {
        db.coord(PROMISE, id).unwrap().map(|d| d.body)
    }

    /// One posted single-part answer, returned as its anchor.
    fn answer(db: &mut Reads, part: Part<'_>, at: i64) -> PostedPart {
        queued(db, part, Some("thread"), 0, false);
        let id = confirm(db, part, at);
        db.pending_answers(100)
            .unwrap()
            .into_iter()
            .find(|a| a.id == id)
            .unwrap()
    }

    #[test]
    fn answers_wait_for_their_whole_turn_without_holding_back_later_ones() {
        let mut db = db();
        let first = ("slack", "channel", "100", 0);
        let caption = ("slack", "channel", "100", 1);
        let second = ("slack", "channel", "100", 2);
        let elsewhere = ("slack", "channel", "100", 3);
        let later = ("slack", "channel", "200", 0);
        queued(&db, first, Some("thread"), 0, false);
        queued(&db, caption, Some("thread"), 0, true);
        queued(&db, second, Some("thread"), 0, false);
        queued(&db, elsewhere, Some("channel"), 0, false);
        queued(&db, later, Some("thread"), 0, false);
        words(&db, first, "I will check");
        words(&db, second, "by Friday.");

        let first_id = confirm(&mut db, first, 10);
        let later_id = confirm(&mut db, later, 11);
        confirm(&mut db, second, 12);
        let last = confirm(&mut db, caption, 13);
        let pending = db.pending_answers(10).unwrap();
        assert_eq!(
            pending.iter().map(|a| a.id).collect::<Vec<_>>(),
            [later_id],
            "a part of the turn still posting elsewhere holds back only its own answer"
        );

        let other = confirm(&mut db, elsewhere, 14);
        let pending = db.pending_answers(10).unwrap();
        assert_eq!(
            pending.iter().map(|a| a.id).collect::<Vec<_>>(),
            [later_id, last, other]
        );
        assert_eq!(db.pending_answers(1).unwrap(), pending[..1]);
        assert_eq!(
            pending[1],
            PostedPart {
                id: last,
                relay: "slack".into(),
                room: "channel".into(),
                message: "100".into(),
                source: "100".into(),
                turn: 0,
                destination: "thread".into(),
                at_ms: 13,
                text: Some("I will check\nby Friday.".into()),
            },
            "the newest receipt anchors the words in part order, without the caption"
        );
        assert_eq!(pending[2].text.as_deref(), Some("words"));

        let stale = PostedPart {
            id: first_id,
            ..pending[1].clone()
        };
        assert!(!promise_read(&mut db, &stale, &[("w", "{}")], Some("noted")).unwrap());
        assert!(promise_read(&mut db, &pending[1], &[], Some("noted")).unwrap());
        assert_eq!(
            db.pending_answers(10)
                .unwrap()
                .iter()
                .map(|a| a.id)
                .collect::<Vec<_>>(),
            [later_id, other],
            "every receipt of the answer is consumed, even without a watch"
        );
        assert_eq!(watch(&db, "w"), None);
        assert_eq!(db.promise_notices("slack", 10).unwrap().len(), 0);
    }

    #[test]
    fn a_read_answer_writes_its_watches_and_one_notice_only_once() {
        let mut db = db();
        let anchor = answer(&mut db, ("discord", "request", "42", 0), 10);
        assert!(promise_read(&mut db, &anchor, &[("a", "1"), ("b", "2")], Some("noted")).unwrap());
        assert_eq!(watch(&db, "a").as_deref(), Some("1"));
        assert_eq!(watch(&db, "b").as_deref(), Some("2"));
        assert_eq!(
            db.promise_notices("discord", 10).unwrap(),
            [PromiseNotice {
                id: anchor.id,
                destination: "thread".into(),
                text: "noted".into(),
            }]
        );
        assert_eq!(db.promise_notices("slack", 10).unwrap().len(), 0);

        assert!(!promise_read(&mut db, &anchor, &[("a", "3"), ("c", "4")], Some("again")).unwrap());
        assert_eq!(watch(&db, "a").as_deref(), Some("1"));
        assert_eq!(watch(&db, "c"), None);
        assert_eq!(db.promise_notices("discord", 10).unwrap().len(), 1);

        let blank = answer(&mut db, ("discord", "request", "43", 0), 11);
        assert!(promise_read(&mut db, &blank, &[("d", "5")], Some(" \n")).unwrap());
        assert_eq!(watch(&db, "d").as_deref(), Some("5"));
        assert_eq!(db.promise_notices("discord", 10).unwrap().len(), 1);

        let reset = answer(&mut db, ("discord", "request", "44", 0), 12);
        change(
            &mut db,
            &RelayWrite::Reset {
                relay: "discord".into(),
            },
            13,
        );
        assert_eq!(db.promise_notices("discord", 10).unwrap().len(), 0);
        assert!(!promise_read(&mut db, &reset, &[("e", "6")], Some("noted")).unwrap());
        assert_eq!(watch(&db, "e"), None);
        assert_eq!(db.promise_notices("discord", 10).unwrap().len(), 0);
    }

    #[test]
    fn a_failed_read_leaves_no_watch_or_notice_and_the_answer_pending() {
        let mut db = db();
        let anchor = answer(&mut db, ("discord", "request", "42", 0), 10);
        db.0.execute_batch(
            "CREATE TEMP TRIGGER refuse BEFORE INSERT ON promise_notices \
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .unwrap();
        assert!(promise_read(&mut db, &anchor, &[("a", "1")], Some("noted")).is_err());
        assert_eq!(watch(&db, "a"), None);
        assert_eq!(db.promise_notices("discord", 10).unwrap().len(), 0);
        assert_eq!(db.pending_answers(10).unwrap(), [anchor]);
    }

    #[test]
    fn a_notice_is_claimed_once_by_its_own_relay_and_expires() {
        let mut db = db();
        let anchor = answer(&mut db, ("discord", "request", "42", 0), 10);
        assert!(promise_read(&mut db, &anchor, &[("a", "1")], Some("noted")).unwrap());
        let take = |db: &mut Reads, account: &str| {
            let tx = db.0.transaction().unwrap();
            let done = relay::write(
                &tx,
                &RelayWrite::TakePromiseNotice {
                    relay: account.into(),
                    id: anchor.id,
                },
                30,
            )
            .unwrap();
            tx.commit().unwrap();
            done
        };
        assert_eq!(
            take(&mut db, "slack"),
            relay::RelayDone::PromiseNoticeTaken(false)
        );
        assert_eq!(
            take(&mut db, "discord"),
            relay::RelayDone::PromiseNoticeTaken(true)
        );
        assert_eq!(
            take(&mut db, "discord"),
            relay::RelayDone::PromiseNoticeTaken(false)
        );
        assert_eq!(db.promise_notices("discord", 10).unwrap().len(), 0);

        let old = answer(&mut db, ("discord", "request", "43", 0), 11);
        assert!(promise_read(&mut db, &old, &[("b", "2")], Some("noted")).unwrap());
        let tx = db.0.transaction().unwrap();
        relay::maintain(&tx, 20 + KEEP_MS - 1).unwrap();
        tx.commit().unwrap();
        assert_eq!(db.promise_notices("discord", 10).unwrap().len(), 1);
        let tx = db.0.transaction().unwrap();
        relay::maintain(&tx, 20 + KEEP_MS + 1).unwrap();
        tx.commit().unwrap();
        assert_eq!(db.promise_notices("discord", 10).unwrap().len(), 0);
    }
}
