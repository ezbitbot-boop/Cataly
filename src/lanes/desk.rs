//! `[cataly.categories.<id>] answer_work`: a work session that takes the owner's messages of one
//! Discord category that no work session's thread takes, instead of Cataly. They are answered the
//! way Cataly's are: the relay reads the final message of the turn that took one from the work
//! session's file and posts it as the reply ([`crate::relay::pipeline`]). This module picks the
//! work session and keeps the turn's words out of its own thread when the relay posts them.

use std::path::Path;

use super::Lanes;
use super::record::{Record, State};
use crate::host::{Control, Runtime};
use crate::relay::discord::intake::NAME;

impl<R: Runtime> Lanes<R> {
    /// The work session that takes the owner's message in Discord `room` for its category
    /// (`answer_work`): only while it is open, not closing and on this machine, where its session
    /// file is read; else Cataly takes it (`None`).
    pub(crate) async fn answer_work_for(&self, room: &str) -> Result<Option<String>, String> {
        if !self.cfg().answers_by_work() {
            return Ok(None);
        }
        let Some(category) = self.env.threads.category(room).await else {
            return Ok(None);
        };
        // A config reload can finish during the Discord lookup.
        let Some(key) = self.cfg().answer_work(category).map(str::to_owned) else {
            return Ok(None);
        };
        let record = self.open_row(&key).await?;
        if self.cfg().answer_work(category) != Some(key.as_str()) {
            return Err("the category's work assignment changed during lookup".into());
        }
        Ok(record.filter(|(rec, _)| answers(rec)).map(|_| key))
    }

    /// Reconstruct the original hand-off when a restart left it without an inbox receipt.
    /// A work session's own thread needs no instruction to answer in another room.
    pub(crate) async fn external_handoff(
        &self,
        key: &str,
        room: &str,
    ) -> Result<Option<bool>, String> {
        let Some((rec, _)) = self.open_row(key).await? else {
            return Ok(None);
        };
        let external = rec.discord_thread() != Some(room);
        if !rec.open() || (external && !answers(&rec)) {
            return Ok(None);
        }
        Ok(Some(external))
    }

    /// Closing prevents new hand-offs, not the readback of an answer already written.
    pub(crate) async fn answering(&self, key: &str) -> Result<Option<Record>, String> {
        Ok(self.open_row(key).await?.map(|(rec, _)| rec).filter(|rec| {
            rec.worker.is_none() && rec.runtime == crate::config::session::RuntimeKind::Headless
        }))
    }

    /// The live session of work session `key`, as it stands now.
    pub(crate) fn snapshot(&self, key: &str) -> Option<std::sync::Arc<crate::host::Snapshot>> {
        self.session(key).map(|s| s.snapshot())
    }

    /// Whether the turn of `rec` containing this event answers a category's message, so the
    /// relay posts those words as the message's reply and the work session's thread does not get
    /// them too. An unreadable file answers none.
    pub(super) async fn relay_answers(
        &self,
        rec: &Record,
        after: i64,
        message: Option<crate::host::AssistantMessage>,
    ) -> bool {
        if rec.worker.is_some() || rec.runtime != crate::config::session::RuntimeKind::Headless {
            return false;
        }
        let (Some(file), Some(message)) = (rec.session_file.clone(), message) else {
            return false;
        };
        let key = rec.key.clone();
        let own = rec.discord_thread().map(str::to_owned);
        let Ok(true) = self
            .env
            .store
            .read(move |r| r.has_external_handoff(NAME, &key, own.as_deref(), after))
            .await
        else {
            return false;
        };
        let Ok(bounds) = self.env.store.answer_bounds(file.clone()).await else {
            return false;
        };
        let Ok(Ok(Some(tag))) = tokio::task::spawn_blocking(move || {
            crate::omp::transcript::reply_request(
                Path::new(&file),
                &message,
                &format!("[{NAME} "),
                &bounds,
            )
        })
        .await
        else {
            return false;
        };
        let Some((_, room, message)) = crate::hub::owner::cited(&tag) else {
            return false;
        };
        if rec.discord_thread() == Some(room) {
            return false;
        }
        // The relay may already have posted this answer. Check the hand-off, not its progress.
        let (room, message) = (room.to_owned(), message.to_owned());
        self.env
            .store
            .read(move |r| r.handoff(NAME, &room, &message))
            .await
            .is_ok_and(|h| h.is_some_and(|h| h.target == rec.key))
    }
}

/// Whether `rec` can answer a category's messages: open, not closing, and on this machine.
fn answers(rec: &Record) -> bool {
    rec.open()
        && rec.intent.is_none()
        && rec.state != State::Closing
        && rec.worker.is_none()
        && rec.runtime == crate::config::session::RuntimeKind::Headless
}
