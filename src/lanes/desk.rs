//! `[cataly.categories.<id>] answer_work`: a work session that takes the owner's messages of one
//! Discord category that no work session's thread takes, instead of Cataly. The last words of the
//! turn that took such a message answer it in the room it came from: of the messages written to
//! the session during the turn, the newest one's room. Those messages are kept in the store
//! (`meta`) with their inbox request IDs; a turn takes those whose delivery's marker it took in
//! (a turn that began before a hub restart: those written by its end), so a turn that ends after a
//! restart still answers in their room and a message waiting for a later turn is left to it.

use serde::{Deserialize, Serialize};

use super::Lanes;
use super::life::Turn;
use super::record::State;
use crate::host::Runtime;
use crate::store::Reads;
use crate::store::lead::LeadWrite;
use crate::sys::now_ms;

/// Messages kept per work session; older ones are dropped first.
const ASKS_MAX: usize = 16;
/// A message no turn took in this long after its hand-off is dropped.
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

/// Where an ask's delivery stands, read from the session's inbox.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Written {
    /// Not written to the session yet (or its hand-off not stored yet): a later turn takes it.
    Waiting,
    /// Written as this delivery, at this time on the hub's clock.
    Sent(String, i64),
    /// It will never reach the session.
    Never,
}

/// The `meta` key of the messages handed to work session `key`.
fn meta_key(key: &str) -> String {
    format!("answer_work:{key}")
}

/// The room the turn answers in: the newest (by hand-off) of the asks whose delivery it took in,
/// or, for the first turn the watch read (which may have begun before the watch), of those written
/// by its end. Returns it with the asks still to come; asks that will never arrive, or that no
/// turn took within [`ASK_KEEP_MS`] of `now`, are dropped.
fn answered(asks: Vec<(Ask, Written)>, turn: &Turn, now: i64) -> (Option<String>, Vec<Ask>) {
    let mut taken: Option<Ask> = None;
    let mut later = Vec::new();
    for (ask, written) in asks {
        let took = match &written {
            Written::Sent(id, at) => {
                turn.taken.iter().any(|t| t == id) || (turn.first && *at <= turn.until)
            }
            Written::Waiting | Written::Never => false,
        };
        if took {
            if taken.as_ref().is_none_or(|t| ask.at >= t.at) {
                taken = Some(ask);
            }
        } else if written != Written::Never && now - ask.at < ASK_KEEP_MS {
            later.push(ask);
        }
    }
    (taken.map(|a| a.room), later)
}

/// Where the hand-off `request_id` to `target` stands: its inbox entry, then that entry's delivery.
fn written(r: &Reads, target: &str, request_id: &str) -> rusqlite::Result<Written> {
    let Some(entry) = r
        .receipt(target, request_id)?
        .and_then(|found| found.inbox_id)
        .map(|id| r.inbox_row(id))
        .transpose()?
        .flatten()
    else {
        return Ok(Written::Waiting);
    };
    if entry.state == "failed" {
        return Ok(Written::Never);
    }
    let Some(delivery) = entry.delivery_id.as_deref() else {
        return Ok(Written::Waiting);
    };
    Ok(match r.delivery(delivery)? {
        Some(d) => Written::Sent(d.id, d.sent_ms),
        None => Written::Never,
    })
}

impl<R: Runtime> Lanes<R> {
    /// The work session that takes the owner's message in Discord `room` for its category
    /// (`answer_work`): only while it is open and not closing; else Cataly takes it (`None`).
    pub(crate) async fn answer_work_for(&self, room: &str) -> Option<String> {
        let cfg = self.cfg();
        if !cfg.answers_by_work(None) {
            return None;
        }
        let category = self.env.threads.category(room).await?;
        let key = cfg.answer_work(category)?.to_string();
        let (rec, _) = self.load(&key).await.ok()?;
        (rec.open() && rec.intent.is_none() && rec.state != State::Closing).then_some(key)
    }

    /// Notes that the owner's `message` in Discord `room` is handed to work session `key` as
    /// `request_id`, when `key` answers a category: the turn the session takes it in answers in
    /// `room` (or in the room of a newer message it takes in, its own thread included). Noted
    /// before the hand-off is stored, once per request ID, so a restart between them keeps it.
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
        let over = asks.len().saturating_sub(ASKS_MAX);
        asks.drain(..over);
        self.keep_asks(key, &asks).await
    }

    /// The room where the last words of `key`'s `turn` answer the owner ([`answered`]), when that
    /// is not its own thread. The asks the turn took are spent either way. `None`: it took none,
    /// or the newest came in its thread; the words go where a turn's words go.
    pub(super) async fn answer_room(
        &self,
        key: &str,
        thread: Option<&str>,
        turn: &Turn,
    ) -> Option<String> {
        let _one = self.asks.lock().await;
        let asks = self.asks_of(key).await.ok()?;
        if asks.is_empty() {
            return None;
        }
        let target = key.to_string();
        let read = self
            .env
            .store
            .read(move |r| {
                asks.into_iter()
                    .map(|ask| {
                        let state = written(r, &target, &ask.request_id)?;
                        Ok((ask, state))
                    })
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .await;
        let asks = match read {
            Ok(asks) => asks,
            Err(why) => {
                crate::log::warn(
                    "the rooms to answer in were not read",
                    &[("lane", &key), ("error", &why.to_string())],
                );
                return None;
            }
        };
        let before = asks.len();
        let (room, later) = answered(asks, turn, now_ms());
        if later.len() != before
            && let Err(why) = self.keep_asks(key, &later).await
        {
            crate::log::warn(
                "answered messages not marked",
                &[("lane", &key), ("error", &why)],
            );
        }
        room.filter(|r| Some(r.as_str()) != thread)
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

    fn ask(room: &str, at: i64) -> Ask {
        Ask {
            room: room.into(),
            message: format!("m{at}"),
            request_id: format!("r{at}"),
            at,
        }
    }

    fn turn(until: i64, first: bool, taken: &[&str]) -> Turn {
        Turn {
            after: 0,
            until,
            words: None,
            first,
            taken: taken.iter().map(ToString::to_string).collect(),
        }
    }

    fn sent(id: &str, at: i64) -> Written {
        Written::Sent(id.into(), at)
    }

    /// A turn answers in the room of the newest message whose delivery it took in; one waiting,
    /// or written but taken in by no turn yet, waits for a later turn; one that will never arrive
    /// or was kept a day is dropped. The first turn a watch reads also takes what was written by
    /// its end, as it may have begun before the watch.
    #[test]
    fn a_turn_answers_in_the_room_of_the_newest_message_it_took() {
        let day = ASK_KEEP_MS;
        let asks = vec![
            (ask("a", day + 10), sent("d1", day + 15)),
            (ask("b", day + 30), sent("d2", day + 31)),
            (ask("c", day + 20), sent("d3", day + 25)),
            (ask("queued", day + 35), Written::Waiting),
            (ask("unread", day + 36), sent("d4", day + 37)),
            (ask("lost", day + 41), Written::Never),
            (ask("stale", 5), sent("d5", 6)),
        ];
        let now = day + 50;
        let (room, later) = answered(
            asks.clone(),
            &turn(day + 50, false, &["d1", "d2", "d3"]),
            now,
        );
        assert_eq!(room.as_deref(), Some("b"));
        assert_eq!(
            later,
            vec![ask("queued", day + 35), ask("unread", day + 36)]
        );
        let (room, _) = answered(asks.clone(), &turn(day + 50, false, &[]), now);
        assert_eq!(room, None, "nothing taken in");
        let (room, later) = answered(asks, &turn(day + 36, true, &[]), now);
        assert_eq!(room.as_deref(), Some("b"), "the first turn read");
        assert_eq!(
            later,
            vec![ask("queued", day + 35), ask("unread", day + 36)]
        );
        assert_eq!(
            answered(Vec::new(), &turn(1, true, &[]), 1),
            (None, Vec::new())
        );
    }
}
