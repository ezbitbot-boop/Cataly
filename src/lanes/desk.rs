//! `[cataly.categories.<id>] answer_work`: a work session that takes the owner's messages of one
//! Discord category that no work session's thread takes, instead of Cataly. They are answered the
//! way Cataly's are: the relay reads the final message of the turn that took one from the work
//! session's file and posts it as the reply ([`crate::relay::pipeline`]). This module picks the
//! work session and keeps the turn's words out of its own thread when the relay posts them.

use std::path::Path;
use std::sync::Arc;

use super::record::{self, OpenInput, Record, State};
use super::{Lanes, Opening};
use crate::config::session::RuntimeKind;
use crate::host::dialogs::GoalStatus;
use crate::host::{Control, Runtime, Snapshot};
use crate::relay::discord::Snowflake;
use crate::relay::discord::intake::NAME;
use crate::store::lanes::Revision;

fn bound(rec: &Record, snap: &Snapshot) -> bool {
    rec.handle.as_ref() == Some(&snap.handle)
        && rec.session_id.is_some()
        && rec.session_id == snap.session_id
        && rec.session_file.is_some()
        && rec.session_file == snap.session_file
}

impl Record {
    pub(super) fn desk_matches(&self, snap: &Snapshot) -> bool {
        snap.stop.is_none()
            && snap.fallback.is_none()
            && snap.reason.is_none()
            && (snap.model.as_ref() == Some(&self.model)
                || snap.routed_model().as_ref() == Some(&self.model))
    }
}

impl<R: Runtime> Lanes<R> {
    /// Caller holds `desk_change` until the route is published or the new session retired.
    /// A different selection gets a new conversation, never a model change on the old one.
    pub(crate) async fn ensure_desk(
        self: &Arc<Self>,
        category: Snowflake,
        model: &str,
    ) -> Result<String, String> {
        let config = self.cfg();
        if let Some(key) = config.answer_work(category)
            && self.desk_model(key).await.as_deref() == Some(model)
        {
            return Ok(key.into());
        }
        let key = format!("desk-{category}-{}", crate::host::random_hex(8));
        let _opening = Opening::enter(&self.opening, &key)?;
        let _turn = self.turn(&key).await?;
        let exe = self.admission(&config, None, false).await?;
        let cwd = if config.lanes.cwd.is_none() {
            let path = self.env.state_dir.join(&key);
            crate::sys::fs::ensure_private_dir(&path).map_err(|e| e.to_string())?;
            Some(path.display().to_string())
        } else {
            None
        };
        let input = OpenInput {
            key: key.clone(),
            title: format!("Discord category {category}"),
            brief: Some("Answer messages from this category.".into()),
            checks: serde_json::json!([{"kind":"owner","text":"End this assignment"}]),
            model: Some(model.into()),
            cwd,
            ..OpenInput::default()
        };
        let valid = record::validate(&input, &config.lanes)?;
        let mut rec = Self::build(&valid, &config, crate::host::random_hex(8));
        rec.runtime = RuntimeKind::Headless;
        rec.desk_draft = Some(true);
        rec.startup_cleanup = Some(crate::host::startup::Cleanup::NotSpawned);
        let (rev, _) = self
            .allocate_workspace(&mut rec, &valid, None, None)
            .await?;
        let result = Box::pin(self.start(
            rec,
            rev,
            exe,
            &config,
            super::startup::Ownership::FreshAttempt,
            &mut super::replies::Reply::default(),
        ))
        .await;
        if result != "started" {
            return Err(result);
        }
        Ok(key)
    }

    fn desk_live(&self, rec: &Record) -> bool {
        answers(rec)
            && rec.state == State::Running
            && rec.lost.is_none()
            && self.snapshot(&rec.key).is_some_and(|s| {
                // An owner's next prompt can clear a past quota warning. On a non-limit
                // fallback the headless host restores the pin before sending that prompt.
                bound(rec, &s)
                    && (rec.desk_matches(&s)
                        || (s.fallback.as_ref().is_some_and(|f| !f.limit)
                            && s.idle_for_memory()
                            && s.requested_model == rec.model))
            })
    }

    pub(crate) async fn desk_model(&self, key: &str) -> Option<String> {
        let (rec, _) = self.load(key).await.ok()?;
        if !self.desk_live(&rec) {
            return None;
        }
        Some(match rec.thinking {
            Some(level) => format!("{}:{level}", rec.model),
            None => rec.model,
        })
    }

    /// Called under the lane turn, before either a relay or work.send can write the first input.
    pub(super) async fn desk_input(&self, rec: &mut Record, rev: Revision) -> Result<(), String> {
        if rec.desk_draft.is_some() {
            if !self.desk_live(rec) {
                return Err("the category session or model cannot be verified".into());
            }
            if rec.desk_draft == Some(true) {
                rec.desk_draft = Some(false);
                self.save(rec, Some(rev), None).await?;
            }
        }
        Ok(())
    }

    pub(super) fn assigned(&self, key: &str) -> bool {
        self.cfg().lead.as_ref().is_some_and(|lead| {
            lead.categories
                .values()
                .any(|c| c.answer_work.as_deref() == Some(key))
        })
    }

    pub(super) fn unassigned_desk(&self, rec: &Record) -> bool {
        rec.desk_draft.is_some()
            && matches!(rec.state, State::Starting | State::Running)
            && rec.intent.is_none()
            && rec.pending_reopen.is_none()
            && rec.worktrees.is_empty()
            && rec.doubt.is_none()
            && !self.assigned(&rec.key)
    }

    /// The assignment changed, not the destination of work already handed off. Oversight
    /// retries after the final turn and its relay reply have both settled.
    pub(crate) async fn retire_desk(self: &Arc<Self>, key: &str) {
        let Ok(_turn) = super::turn_lock(&self.turns, key).try_lock_owned() else {
            return;
        };
        if let Ok((rec, rev)) = self.load(key).await
            && self.unassigned_desk(&rec)
        {
            self.retire_unused(rec, rev).await;
        }
    }

    pub(super) async fn retire_unused(&self, mut rec: Record, rev: Revision) -> bool {
        let key = rec.key.clone();
        let clear = self
            .env
            .store
            .read(move |r| {
                Ok(r.inbox_open(&key)?.is_empty()
                    && !r.work_answers_open(NAME)?.iter().any(|h| h.target == key))
            })
            .await;
        if !matches!(clear, Ok(true)) || self.assigned(&rec.key) {
            return false;
        }
        if let Some(session) = self.session(&rec.key) {
            let snap = session.snapshot();
            if !bound(&rec, &snap)
                || !snap.idle_for_memory()
                || snap
                    .goal
                    .as_ref()
                    .is_some_and(|g| g.status == GoalStatus::Active)
            {
                return false;
            }
            // A new readback inside close(false) can still veto retirement. Never force a turn.
            let Ok(stopped) = session.close(false).await else {
                return false;
            };
            if session.alive() || !stopped.cleanup.confirmed() {
                return false;
            }
            rec.startup_cleanup = Some(stopped.cleanup);
        } else if !matches!(self.previous_exit(&rec).await, Ok(Some(exit)) if exit.confirmed()) {
            return false;
        }
        if let Err(error) = self
            .commit_close(rec, rev, "category unassigned", Vec::new())
            .await
        {
            crate::log::warn("category session close held", &[("error", &error)]);
        }
        true
    }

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
        let config = self.cfg();
        if config.answer_work(category) != Some(key.as_str()) {
            return Err("the category's work assignment changed during lookup".into());
        }
        if let Some((rec, _)) = &record
            && rec.desk_draft.is_some()
            && (config
                .discord
                .home()
                .is_some_and(|home| Snowflake::parse(room) == Some(home))
                || (self.resumed.get().is_some() || self.session(&key).is_some())
                    && !self.desk_live(rec))
        {
            return Ok(None);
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
