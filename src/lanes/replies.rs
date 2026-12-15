//! A lifecycle request owns only its first answer; the lane actor owns continuing recovery.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;

use super::{Lanes, Posted};
use crate::host::Runtime;
use crate::store::host::episode::Episode;

#[derive(Default)]
pub(super) struct Reply {
    first: Option<oneshot::Sender<String>>,
    continuing: bool,
    pub(super) begun: bool,
}

impl Reply {
    pub(super) fn new(first: oneshot::Sender<String>) -> Self {
        Self {
            first: Some(first),
            ..Self::default()
        }
    }

    pub(super) fn pending(&self) -> bool {
        self.first.is_some()
    }

    /// A separate terminal result is owed only until an ordinary hold notice carries it.
    pub(super) fn take_recovery_result(&mut self) -> bool {
        std::mem::take(&mut self.continuing)
    }

    fn send(&mut self, text: String) -> bool {
        self.first
            .take()
            .is_some_and(|first| first.send(text).is_ok())
    }

    pub(super) fn recovering(
        &mut self,
        key: &str,
        episode: &Episode,
        delay: Duration,
    ) -> Result<(), String> {
        let deadline =
            jiff::Timestamp::from_millisecond(episode.deadline_ms).map_err(|e| e.to_string())?;
        let text = format!(
            "recovering: retry attempt {} of ≤5, next retry in {} s, episode ends by {deadline}; the work and worktree are kept. Watch cataly status work {key} and the work session's thread",
            episode.retries,
            delay.as_millis().div_ceil(1000)
        );
        self.continuing = true;
        self.send(text);
        Ok(())
    }

    pub(super) async fn finish<R: Runtime>(
        &mut self,
        lanes: &Lanes<R>,
        key: &str,
        result: Result<String, String>,
    ) {
        let text = match result {
            Ok(text) => text,
            Err(why) => {
                if self.begun
                    && !lanes
                        .starts
                        .stopping
                        .load(std::sync::atomic::Ordering::Acquire)
                {
                    lanes.reopen_refused(key, &why, self).await;
                }
                format!("held: {why}; the work and worktree are kept")
            }
        };
        if self.continuing {
            lanes.reopen_finished(key, &text).await;
        } else if self.pending() {
            self.send(text);
        }
    }
}

impl<R: Runtime> Lanes<R> {
    pub(super) async fn reopen(
        self: &Arc<Self>,
        key: &str,
        note: Option<&str>,
        owner: Option<crate::hub::owner::Word>,
    ) -> Result<String, String> {
        let (first, answer) = oneshot::channel();
        let mut reply = Reply::new(first);
        let lanes = Arc::clone(self);
        let key = key.to_string();
        let note = match &owner {
            Some(word) => Some(format!(
                "{}; owner {}: {}",
                note.unwrap_or("restart now"),
                word.tag(),
                word.text
            )),
            None => note.map(str::to_string),
        };
        crate::sys::spawn_detached(async move {
            let result = lanes
                .reopen_task(&key, note.as_deref(), owner, &mut reply)
                .await;
            reply.finish(&lanes, &key, result).await;
            lanes.prune_attempts().await;
        });
        answer
            .await
            .map_err(|_| "the lifecycle request ended without an answer; work is retained".into())
    }

    async fn reopen_refused(&self, key: &str, why: &str, reply: &mut Reply) {
        let Ok(_turn) = self.turn(key).await else {
            return;
        };
        self.hold_reopen_locked(key, why, Some(reply)).await;
    }

    pub(super) async fn reopen_failed_locked(&self, key: &str, why: &str) {
        self.hold_reopen_locked(key, why, None).await;
    }

    async fn hold_reopen_locked(&self, key: &str, why: &str, reply: Option<&mut Reply>) {
        let Ok((mut rec, rev)) = self.load(key).await else {
            return;
        };
        if rec.state == super::record::State::Closed
            || matches!(
                rec.start_note.as_deref(),
                Some("start failed; work retained" | "start held: model")
            )
        {
            return;
        }
        if let Some(session) = self.session(key) {
            let stopped = super::supervisor::stop(&*session).await;
            rec.startup_cleanup = Some(stopped.cleanup);
            self.drop_session(key);
        }
        if self
            .starts
            .stopping
            .load(std::sync::atomic::Ordering::Acquire)
        {
            if let Err(error) = self.save(&rec, Some(rev), None).await {
                crate::log::warn(
                    "interrupted reopen cleanup not saved",
                    &[("lane", &key), ("error", &error)],
                );
            }
            return;
        }
        let target = format!("lane:{key}");
        if let Err(error) = self
            .hold_episode(
                &crate::host::startup::Recovery {
                    store: &self.env.store,
                    target: &target,
                },
                why,
            )
            .await
        {
            rec.receipt
                .push(format!("recovery hold not recorded: {error}"));
        }
        super::cleanup::hold_failed(&mut rec, why);
        let reply = reply.filter(|_| {
            rec.startup_cleanup
                .is_some_and(crate::host::startup::Cleanup::confirmed)
        });
        self.announce_hold_result(&rec, rev, why, reply).await;
    }

    async fn reopen_finished(&self, key: &str, text: &str) {
        let rec = match self.load(key).await {
            Ok((rec, _)) => rec,
            Err(why) => {
                self.alert_home(
                    key,
                    "recovery result thread unavailable",
                    &format!("{text}; {why}"),
                    true,
                )
                .await;
                return;
            }
        };
        let Some(thread) = rec
            .thread
            .as_deref()
            .and_then(|thread| thread.strip_prefix("discord:"))
        else {
            return;
        };
        let seed = format!(
            "lane-recovery:{key}:{}:{}",
            rec.run_id,
            crate::sys::now_ms()
        );
        match self.env.threads.post(thread, text, &seed, &[]).await {
            Posted::Confirmed => {}
            Posted::Rejected(why) | Posted::Uncertain(why) => {
                self.alert_home(key, "recovery result not posted", &why, true)
                    .await;
            }
        }
    }
}
