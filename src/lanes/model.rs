//! Live lane model controls and their saved pins.

use std::sync::Arc;

use super::{Lanes, record};
use crate::host::model::{ChangeTarget, Recovery};
use crate::host::{Control, Runtime, Snapshot};

enum Change<'a> {
    Lane(Option<&'a str>, Option<String>),
    Panel {
        handle: &'a str,
        target: ChangeTarget<'a>,
    },
}

impl<R: Runtime> Lanes<R> {
    /// The live processes the ops panel can select, with each lane's key and process handle.
    pub(crate) fn live_model_sessions(&self) -> Vec<(String, Arc<Snapshot>)> {
        self.live_map()
            .iter()
            .filter(|(_, session)| session.alive())
            .map(|(key, session)| (key.clone(), session.snapshot()))
            .collect()
    }

    /// The running process for this lane, if there is one.
    pub(crate) fn live_model_session(&self, key: &str) -> Option<Arc<R::Session>> {
        self.session(key)
    }

    pub(super) async fn set_model(
        self: &Arc<Self>,
        key: &str,
        revision: Option<&str>,
        selector: &str,
        caller: super::Caller,
    ) -> Result<String, String> {
        // An owner can correct a clamped selection with a different exact model.
        // Bind that choice before waiting for the turn, never to a later failure.
        let correction = if caller == super::Caller::Owner && !selector.starts_with("recover:") {
            self.session(key)
                .and_then(|s| s.model_recovery())
                .filter(|r| r.persist)
                .map(|r| r.id)
        } else {
            None
        };
        let (model, _) = self
            .change_model(key, selector, Change::Lane(revision, correction))
            .await?;
        Ok(model)
    }

    /// Changes the live conversation the owner selected and saves its verified pin for restarts.
    pub(crate) async fn change_panel_model(
        self: &Arc<Self>,
        key: &str,
        handle: &str,
        session_id: &str,
        selector: &str,
        authorized: impl Fn() -> bool + Send + Sync,
    ) -> Result<String, String> {
        let target = ChangeTarget {
            session_id,
            authorized: &authorized,
        };
        let (model, thinking) = self
            .change_model(key, selector, Change::Panel { handle, target })
            .await?;
        Ok(match thinking {
            Some(level) => format!("{model}:{level}"),
            None => model,
        })
    }

    /// Keeps the lane turn from the binding check through the verified live change and pin write.
    async fn change_model(
        self: &Arc<Self>,
        key: &str,
        selector: &str,
        change: Change<'_>,
    ) -> Result<(String, Option<String>), String> {
        if Recovery::parse(selector).is_none()
            && let Some(error) = record::model_error(selector)
        {
            return Err(error);
        }
        let turn = self.turn(key).await?;
        let (revision, panel, correction) = match change {
            Change::Lane(revision, correction) => (revision, None, correction),
            Change::Panel { handle, target } => {
                target.authorize()?;
                (None, Some((handle, target)), None)
            }
        };
        let (mut rec, rev, session) = self.control_session(key, revision).await?;
        if panel.is_some_and(|(handle, _)| session.snapshot().handle != handle) {
            return Err("the work session changed".into());
        }
        if !selector.starts_with("recover:") && session.model_recovery().map(|r| r.id) != correction
        {
            return Err("model change pending or moved on; check the work session".into());
        }
        let persist = session.persist_model(selector)?;
        let resolved = session
            .set_model_for(selector, panel.map(|(_, target)| target))
            .await?;
        if let Some((_, target)) = panel {
            target.authorize()?;
        }
        if !persist {
            return Ok((resolved.model(), resolved.requested));
        }
        if !session.alive() || session.snapshot().session_id != rec.session_id {
            return Err(crate::store::lanes::MOVED_ON.into());
        }
        rec.model = resolved.model();
        rec.thinking = resolved.requested;
        let journaled = resolved.change.is_some();
        let lanes = Arc::clone(self);
        let commit = async move {
            let _turn = turn;
            let receipt = resolved.change.as_deref();
            lanes
                .write_record(&rec, Some(rev), None, None, receipt)
                .await
                .map_err(|error| {
                    format!(
                        "Live work session model changed to {}. Saving the work session model pin failed ({error}).",
                        rec.model
                    )
                })?;
            if let Some(change) = receipt {
                session.finish_model(change).await?;
            }
            Ok((rec.model, rec.thinking))
        };
        // ModelSave may commit even if the caller goes away. Keep the turn until its
        // result reaches the in-memory guard, without detaching any live model RPC.
        if journaled {
            tokio::spawn(commit).await.map_err(|e| e.to_string())?
        } else {
            commit.await
        }
    }
}
