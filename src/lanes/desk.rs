//! `[cataly.categories.<id>] answer_work`: a work session that takes the owner's messages of one
//! Discord category that no work session's thread takes, instead of Cataly. Each such message is
//! kept as an ask (`meta`, `answer_work:<key>`) with its hand-off's request ID, and answered the
//! way Cataly's own answers are found ([`transcript::replies`]): the final message of the turn the
//! message is the latest request of, read whole from the session file, is posted in the message's
//! room with the usual Discord posting (split into parts). An ask leaves only after its post, so a
//! restart in between posts it then (the post's nonce keeps a repeat within minutes from showing
//! twice).
//!
//! What becomes of an ask when it is looked at, by where its hand-off stands (`written`, from the
//! session's inbox), what the session file says of its request (`reply`), and when it is looked at
//! (`moment`: as the session's watch starts, or at the end of a turn). "Earlier" is a hand-off
//! written to an earlier OMP process of the session than the one now running (one a hub restart
//! ended); "now" is one written to the current process.
//!
//! | written | reply | start | turn end at `until` |
//! |---|---|---|---|
//! | never (failed, or gone from the inbox) | any | drop | drop |
//! | any | joined (a later request in the turn takes the answer) or tool | drop | drop |
//! | queued (not written yet), or now | answer | post | post |
//! | earlier | answer | post (the turn ended before the restart; its post was cut off) | drop (a later process's turn gave it) |
//! | earlier | pending or not found | drop (its turn died with the process) | drop |
//! | now, written by `until` | pending | keep | drop (the turn took it and ended without a final message) |
//! | now, written after `until` | pending | keep | keep (a later turn has it) |
//! | queued | pending | keep | keep |
//! | queued, or now | not found | keep (not taken in yet) | keep |
//!
//! A kept ask is dropped once it is [`ASK_KEEP_MS`] old. An answer for a message from the session's
//! own thread is not posted here: the turn's words go there as any turn's do.

use std::path::Path;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::record::State;
use super::{Lanes, Posted};
use crate::host::{Control, Runtime};
use crate::omp::transcript::{self, Reply};
use crate::store::Reads;
use crate::store::lead::LeadWrite;
use crate::sys::now_ms;

/// A message no turn took this long after its hand-off is dropped.
const ASK_KEEP_MS: i64 = 24 * 3600 * 1000;

/// An owner message handed to a work session that answers a category.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Ask {
    /// The Discord room it came from.
    room: String,
    message: String,
    /// The hand-off's request ID in the session's inbox.
    request_id: String,
    /// When it was handed, on the hub's clock.
    at: i64,
}

/// Where an ask's hand-off stands in the session's inbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Written {
    /// No batch carries it yet (or its hand-off is not stored yet).
    Queued,
    /// A batch carrying it was written to the session at this time, on the hub's clock.
    Sent(i64),
    /// It will never reach the session.
    Never,
}

/// When an ask is looked at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Moment {
    /// As the session's watch starts: no turn of the running process has given a final message.
    Start,
    /// At the end of a turn of the running process, at this time on the hub's clock.
    TurnEnd(i64),
}

/// What becomes of an ask (the table above).
#[derive(Debug, Clone, PartialEq, Eq)]
enum Fate {
    Post(String),
    Drop,
    Keep,
}

/// The table above, for an ask whose hand-off stands as `written` and whose request the session
/// file shows as `reply`, looked at `moment`, the running process having started at `started`.
fn fate(written: Written, reply: &Reply, started: i64, moment: Moment) -> Fate {
    let earlier = matches!(written, Written::Sent(at) if at < started);
    match (written, reply) {
        (Written::Never, _) | (_, Reply::Joined | Reply::Tool) => Fate::Drop,
        (_, Reply::Answer { .. }) if earlier && moment != Moment::Start => Fate::Drop,
        (_, Reply::Answer { text, .. }) => Fate::Post(text.clone()),
        _ if earlier => Fate::Drop,
        (Written::Sent(at), Reply::Pending) => match moment {
            Moment::TurnEnd(until) if at <= until => Fate::Drop,
            _ => Fate::Keep,
        },
        (_, Reply::Pending | Reply::NotFound) => Fate::Keep,
    }
}

/// The `meta` key of the messages handed to work session `key`.
fn meta_key(key: &str) -> String {
    format!("answer_work:{key}")
}

/// Where the hand-off `request_id` to `target` stands: its inbox entry, then its batch.
fn written(r: &Reads, target: &str, request_id: &str) -> rusqlite::Result<Written> {
    let Some(entry) = r
        .receipt(target, request_id)?
        .and_then(|found| found.inbox_id)
        .map(|id| r.inbox_row(id))
        .transpose()?
        .flatten()
    else {
        return Ok(Written::Queued);
    };
    if entry.state == "failed" {
        return Ok(Written::Never);
    }
    let Some(delivery) = entry.delivery_id.as_deref() else {
        return Ok(Written::Queued);
    };
    Ok(match r.delivery(delivery)? {
        Some(d) if d.sent_ms > 0 => Written::Sent(d.sent_ms),
        Some(_) => Written::Queued,
        None => Written::Never,
    })
}

impl<R: Runtime> Lanes<R> {
    /// The work session that takes the owner's message in Discord `room` for its category
    /// (`answer_work`): only while it is open, not closing and on this machine, where its session
    /// file is read; else Cataly takes it (`None`).
    pub(crate) async fn answer_work_for(&self, room: &str) -> Option<String> {
        let cfg = self.cfg();
        if !cfg.answers_by_work(None) {
            return None;
        }
        let category = self.env.threads.category(room).await?;
        let key = cfg.answer_work(category)?.to_string();
        let (rec, _) = self.load(&key).await.ok()?;
        (rec.open() && rec.intent.is_none() && rec.state != State::Closing && rec.worker.is_none())
            .then_some(key)
    }

    /// Notes that the owner's `message` in Discord `room` is handed to work session `key` as
    /// `request_id`, when `key` answers a category. Noted before the hand-off is stored, once per
    /// request ID, so a restart between them keeps it.
    pub(crate) async fn asked(
        &self,
        key: &str,
        room: &str,
        message: &str,
        request_id: &str,
    ) -> Result<(), String> {
        if !self.cfg().answers_by_work(Some(key)) {
            return Ok(());
        }
        let _one = self.asks.lock().await;
        let mut asks = self.asks_of(key).await?;
        if asks.iter().any(|a| a.request_id == request_id) {
            return Ok(());
        }
        asks.push(Ask {
            room: room.to_string(),
            message: message.to_string(),
            request_id: request_id.to_string(),
            at: now_ms(),
        });
        self.keep_asks(key, &asks).await
    }

    /// Looks at work session `key`'s asks at `moment` ([`fate`]): posts each answer found in its
    /// room, then forgets the asks posted or dropped. True when an answer was posted outside the
    /// session's own thread, so the turn's words are not posted again. Asks of a session that
    /// does not answer a category, or whose file cannot be read, stay as they are.
    pub(super) async fn answer_asks(&self, key: &str, moment: Moment) -> bool {
        if !self.cfg().answers_by_work(Some(key)) {
            return false;
        }
        let _one = self.answering.lock().await;
        let Ok((rec, _)) = self.load(key).await else {
            return false;
        };
        let (Some(file), Some(session)) = (rec.session_file.clone(), self.session(key)) else {
            return false;
        };
        if crate::worker::split_remote(Path::new(&file)).is_some() {
            return false;
        }
        let started = session.snapshot().started_ms;
        let asks = {
            let _one = self.asks.lock().await;
            self.asks_of(key).await
        };
        let asks = match asks {
            Ok(asks) if !asks.is_empty() => asks,
            _ => return false,
        };
        let target = key.to_string();
        let found = asks.clone();
        let written = self
            .env
            .store
            .read(move |r| {
                found
                    .iter()
                    .map(|ask| written(r, &target, &ask.request_id))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .await;
        let relay = crate::relay::discord::intake::NAME;
        let tags = asks
            .iter()
            .map(|a| crate::relay::pipeline::tag(relay, &a.room, &a.message))
            .collect();
        let replies = transcript::read_replies(
            file.into(),
            tags,
            format!("[{relay} "),
            true,
            Arc::default(),
        )
        .await;
        let (written, replies) = match (written, replies) {
            (Ok(w), Ok(r)) => (w, r),
            (w, r) => {
                let why = w.err().map_or_else(String::new, |e| e.to_string());
                let read = r.err().map_or_else(String::new, |e| e.to_string());
                crate::log::warn(
                    "the answers to the category's messages were not read",
                    &[("lane", &key), ("store", &why), ("file", &read)],
                );
                return false;
            }
        };
        let now = now_ms();
        let mut done = Vec::new();
        let mut posted = false;
        for ((ask, written), reply) in asks.iter().zip(written).zip(&replies) {
            match fate(written, reply, started, moment) {
                Fate::Keep if now - ask.at < ASK_KEEP_MS => continue,
                Fate::Keep | Fate::Drop => {}
                Fate::Post(_) if rec.discord_thread() == Some(ask.room.as_str()) => {}
                Fate::Post(text) => {
                    posted = true;
                    let text = crate::sys::secrets::mask(&text);
                    let seed = format!("lane-answer:{key}:{}", ask.request_id);
                    if let Posted::Rejected(why) | Posted::Uncertain(why) =
                        self.env.threads.post(&ask.room, &text, &seed, &[]).await
                    {
                        self.alert_home(key, "answer not posted", &why, false).await;
                    }
                }
            }
            done.push(ask.request_id.clone());
        }
        if !done.is_empty() {
            let _one = self.asks.lock().await;
            let kept = self.asks_of(key).await.map(|mut asks| {
                asks.retain(|a| !done.contains(&a.request_id));
                asks
            });
            if let Err(why) = match kept {
                Ok(asks) => self.keep_asks(key, &asks).await,
                Err(why) => Err(why),
            } {
                crate::log::warn(
                    "answered messages not marked",
                    &[("lane", &key), ("error", &why)],
                );
            }
        }
        posted
    }

    async fn asks_of(&self, key: &str) -> Result<Vec<Ask>, String> {
        let name = meta_key(key);
        let kept = self
            .env
            .store
            .read(move |r| r.meta(&name))
            .await
            .map_err(|e| e.to_string())?;
        Ok(kept
            .and_then(|v| serde_json::from_str(&v).ok())
            .unwrap_or_default())
    }

    async fn keep_asks(&self, key: &str, asks: &[Ask]) -> Result<(), String> {
        let value = serde_json::to_string(asks).map_err(|e| e.to_string())?;
        self.env
            .store
            .lead(LeadWrite::Meta {
                key: meta_key(key),
                value,
            })
            .await
            .map(drop)
            .map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STARTED: i64 = 1_000;
    const UNTIL: i64 = 2_000;

    fn answer() -> Reply {
        Reply::Answer {
            text: "the answer".into(),
            more: Vec::new(),
            open: false,
        }
    }

    /// Every combination of hand-off, reply and moment against the table in the module comment,
    /// written out row by row rather than derived from [`fate`].
    #[test]
    fn every_ask_meets_the_fate_its_table_row_gives() {
        let writtens = [
            ("never", Written::Never),
            ("queued", Written::Queued),
            ("earlier", Written::Sent(STARTED - 1)),
            ("now, by until", Written::Sent(UNTIL)),
            ("now, after until", Written::Sent(UNTIL + 1)),
        ];
        let replies = [
            ("answer", answer()),
            ("joined", Reply::Joined),
            ("tool", Reply::Tool),
            ("pending", Reply::Pending),
            ("not found", Reply::NotFound),
        ];
        // (written, reply, at start, at turn end); P post, D drop, K keep.
        let table = [
            ("never", "answer", 'D', 'D'),
            ("never", "joined", 'D', 'D'),
            ("never", "tool", 'D', 'D'),
            ("never", "pending", 'D', 'D'),
            ("never", "not found", 'D', 'D'),
            ("queued", "answer", 'P', 'P'),
            ("queued", "joined", 'D', 'D'),
            ("queued", "tool", 'D', 'D'),
            ("queued", "pending", 'K', 'K'),
            ("queued", "not found", 'K', 'K'),
            ("earlier", "answer", 'P', 'D'),
            ("earlier", "joined", 'D', 'D'),
            ("earlier", "tool", 'D', 'D'),
            ("earlier", "pending", 'D', 'D'),
            ("earlier", "not found", 'D', 'D'),
            ("now, by until", "answer", 'P', 'P'),
            ("now, by until", "joined", 'D', 'D'),
            ("now, by until", "tool", 'D', 'D'),
            ("now, by until", "pending", 'K', 'D'),
            ("now, by until", "not found", 'K', 'K'),
            ("now, after until", "answer", 'P', 'P'),
            ("now, after until", "joined", 'D', 'D'),
            ("now, after until", "tool", 'D', 'D'),
            ("now, after until", "pending", 'K', 'K'),
            ("now, after until", "not found", 'K', 'K'),
        ];
        let of = |c: char| match c {
            'P' => Fate::Post("the answer".into()),
            'D' => Fate::Drop,
            _ => Fate::Keep,
        };
        assert_eq!(table.len(), writtens.len() * replies.len());
        for (w, r, start, end) in table {
            let written = writtens.iter().find(|(n, _)| *n == w).unwrap().1;
            let reply = &replies.iter().find(|(n, _)| *n == r).unwrap().1;
            assert_eq!(
                fate(written, reply, STARTED, Moment::Start),
                of(start),
                "{w} {r} start"
            );
            assert_eq!(
                fate(written, reply, STARTED, Moment::TurnEnd(UNTIL)),
                of(end),
                "{w} {r} turn end"
            );
        }
    }

    /// How the session file shows a batch the session took in.
    #[derive(Clone, Copy, Debug)]
    enum Shape {
        /// A user entry with the batch as written.
        Plain,
        /// Managed Superkit: the batch inside a code fence.
        Fenced,
        /// The terminal runtime's bridge: a `cataly-delivery` custom message.
        Custom,
    }

    fn input(text: &str, shape: Shape) -> serde_json::Value {
        match shape {
            Shape::Plain => serde_json::json!({ "type": "message",
                "message": { "role": "user", "content": [{ "type": "text", "text": text }] } }),
            Shape::Fenced => serde_json::json!({ "type": "message",
                "message": { "role": "user", "content": [{ "type": "text",
                    "text": crate::host::headless::literal_work(text) }] } }),
            Shape::Custom => serde_json::json!({ "type": "custom_message",
                "customType": "cataly-delivery", "content": text }),
        }
    }

    fn said(text: &str, stop: &str) -> serde_json::Value {
        serde_json::json!({ "type": "message", "message": { "role": "assistant",
            "content": [{ "type": "text", "text": text }], "stopReason": stop } })
    }

    /// The request a relay hands the work session for Discord message `message` in `room`.
    fn request(room: &str, message: &str) -> String {
        format!(
            "[cataly:abc] from owner\n{}{} (authenticated), room {room}\nThe owner wrote:\n> hi",
            crate::relay::pipeline::tag("discord", room, message),
            transcript::REQUEST_FROM_OWNER,
        )
    }

    /// What the session file says of each request, read as [`Lanes::answer_asks`] reads it.
    fn read(entries: &[serde_json::Value], asks: &[(&str, &str)]) -> Vec<Reply> {
        let dir = crate::sys::fs::tests::scratch("desk-replies");
        let file = dir.join("session.jsonl");
        let lines: Vec<String> = entries.iter().map(ToString::to_string).collect();
        std::fs::write(&file, lines.join("\n") + "\n").unwrap();
        let tags: Vec<String> = asks
            .iter()
            .map(|(room, message)| crate::relay::pipeline::tag("discord", room, message))
            .collect();
        transcript::replies(
            &file,
            &tags,
            "[discord ",
            true,
            &mut transcript::ReplyOffsets::default(),
        )
        .unwrap()
    }

    /// The session file's cases, each read and judged at a turn's end of the running process:
    /// a long answer comes whole (the session event keeps only its last 1,536 characters), in each
    /// way an input shows (plain, Superkit fence, Tern custom delivery); a turn that ended
    /// without a final message answers nothing (and leaves no claim to a later turn's answer);
    /// a later request in the turn takes the answer; a message not taken in yet waits.
    #[test]
    fn the_session_file_decides_which_answer_a_message_gets() {
        let long = (0..900)
            .map(|n| format!("W{n:04}"))
            .collect::<Vec<_>>()
            .join(" ");
        let sent = Written::Sent(UNTIL - 10);
        let at = Moment::TurnEnd(UNTIL);
        for shape in [Shape::Plain, Shape::Fenced, Shape::Custom] {
            let entries = [input(&request("10", "1"), shape), said(&long, "stop")];
            let got = read(&entries, &[("10", "1")]);
            assert_eq!(
                fate(sent, &got[0], STARTED, at),
                Fate::Post(long.clone()),
                "{shape:?}"
            );
        }
        let silent = [
            input(&request("10", "1"), Shape::Plain),
            said("", "aborted"),
            input("[cataly:def] from cataly\nsomething else", Shape::Plain),
            said("an unrelated answer", "stop"),
        ];
        let got = read(&silent[..2], &[("10", "1")]);
        assert_eq!(fate(sent, &got[0], STARTED, at), Fate::Drop, "silent turn");
        let joined = [
            input(&request("10", "1"), Shape::Plain),
            input(&request("11", "2"), Shape::Plain),
            said("for both", "stop"),
        ];
        let got = read(&joined, &[("10", "1"), ("11", "2")]);
        assert_eq!(fate(sent, &got[0], STARTED, at), Fate::Drop);
        assert_eq!(
            fate(sent, &got[1], STARTED, at),
            Fate::Post("for both".into())
        );
        let got = read(&[said("before", "stop")], &[("10", "1")]);
        assert_eq!(
            fate(Written::Sent(UNTIL - 5), &got[0], STARTED, at),
            Fate::Keep
        );
    }
}
