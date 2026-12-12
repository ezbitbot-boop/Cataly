//! `[cataly.categories.<id>] answer_work`: a work session that takes the owner's messages of one
//! Discord category that no work session's thread takes, instead of Cataly. The last words of the
//! turn that took such a message answer it in the room it came from: the room of the newest
//! message handed to the work session by the turn's end. Those messages are kept in the store
//! (`meta`), so a turn that ends after a hub restart still answers in their room.

use serde::{Deserialize, Serialize};

use super::Lanes;
use super::record::State;
use crate::host::Runtime;
use crate::store::lead::LeadWrite;
use crate::sys::now_ms;

/// Messages kept per work session; older ones are dropped first.
const ASKS_MAX: usize = 16;

/// An owner message handed to a work session that answers a category.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Ask {
    /// The Discord room it came from.
    room: String,
    message: String,
    /// When it was handed, on the hub's clock (as a turn's end is).
    at: i64,
}

/// The `meta` key of the messages handed to work session `key`.
fn meta_key(key: &str) -> String {
    format!("answer_work:{key}")
}

/// The room the turn ending at `until` answers in: the newest of `asks` handed by then, with the
/// asks still to come after it. `None` when none was handed by then.
fn answered(mut asks: Vec<Ask>, until: i64) -> (Option<String>, Vec<Ask>) {
    let later = asks.iter().filter(|a| a.at > until).cloned().collect();
    asks.retain(|a| a.at <= until);
    let room = asks.into_iter().max_by_key(|a| a.at).map(|a| a.room);
    (room, later)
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
        (rec.intent.is_none() && rec.state != State::Closing).then_some(key)
    }

    /// Notes that the owner's `message` in Discord `room` was handed to work session `key`, when
    /// `key` answers a category: the turn that takes it answers in `room` (or in the room of a
    /// newer message handed by its end, its own thread included).
    pub(crate) async fn asked(&self, key: &str, room: &str, message: &str) -> Result<(), String> {
        if !self.cfg().answers_by_work(Some(key)) {
            return Ok(());
        }
        let _one = self.asks.lock().await;
        let mut asks = self.asks_of(key).await?;
        asks.push(Ask {
            room: room.to_string(),
            message: message.to_string(),
            at: now_ms(),
        });
        let over = asks.len().saturating_sub(ASKS_MAX);
        asks.drain(..over);
        self.keep_asks(key, &asks).await
    }

    /// The room where the last words of `key`'s turn ending at `until` answer the owner: the room of
    /// the newest message handed to it by then, when that is not its own thread. The messages
    /// handed by then are spent either way. `None`: none was handed, or the newest came in its
    /// thread; the words go where a turn's words go.
    pub(super) async fn answer_room(
        &self,
        key: &str,
        thread: Option<&str>,
        until: i64,
    ) -> Option<String> {
        let _one = self.asks.lock().await;
        let asks = self.asks_of(key).await.ok()?;
        if asks.is_empty() {
            return None;
        }
        let (room, later) = answered(asks, until);
        room.as_ref()?;
        if let Err(why) = self.keep_asks(key, &later).await {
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
            at,
        }
    }

    /// A turn answers in the room of the newest message handed by its end; later ones wait for
    /// the next turn, and a turn with none handed answers nowhere.
    #[test]
    fn a_turn_answers_in_the_room_of_its_newest_message() {
        let asks = vec![ask("a", 10), ask("b", 30), ask("c", 20), ask("d", 40)];
        let (room, later) = answered(asks, 30);
        assert_eq!(room.as_deref(), Some("b"));
        assert_eq!(later, vec![ask("d", 40)]);
        let (room, later) = answered(later, 35);
        assert_eq!(room, None);
        assert_eq!(later, vec![ask("d", 40)]);
        assert_eq!(answered(Vec::new(), 1), (None, Vec::new()));
    }
}
