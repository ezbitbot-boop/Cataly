//! Read-only model choices for the selected live OMP conversation.

use std::path::Path;
use std::sync::Arc;

use serde_json::Value;

use super::{Config, Intake, LEAD, Language, ui};
use crate::config::session::LeadSettings;
use crate::host::{Control, Runtime, Snapshot};
use crate::omp::usage::model_suggestions;
use crate::worker::Place;

fn selected(target: &ui::Target, snapshot: &Snapshot) -> bool {
    snapshot.stop.is_none()
        && snapshot.handle == target.handle
        && snapshot.session_id.as_deref() == Some(target.session_id.as_str())
}

async fn configured_lead(session: &impl Control, lead: &LeadSettings) -> Result<String, String> {
    let Some(level) = lead.thinking.as_deref() else {
        return Ok(lead.model.clone());
    };
    let resolved = session.resolve_model(&lead.model, Some(level)).await?;
    let model = resolved.model();
    let selector = format!("{model}:{level}");
    // A literal ID can also match the new spelling. Offer it only if it keeps both fields.
    let choice = session.resolve_model(&selector, None).await?;
    if choice.model() != model || choice.requested.as_deref() != Some(level) {
        return Err(format!(
            "{selector} does not select {model} with thinking {level}"
        ));
    }
    Ok(selector)
}

impl<T: Runtime> Intake<T> {
    fn picker_session(&self, key: &str) -> Option<Arc<T::Session>> {
        if key == LEAD {
            self.lead.live().ok()
        } else {
            self.lanes.live_model_session(key)
        }
    }

    /// Use the scope of the interrupted change, not that of the picker used to recover it.
    pub(super) fn recovery_for_target(&self, target: &ui::Target, selector: &str) -> Option<bool> {
        self.picker_session(&target.key)
            .filter(|session| selected(target, &session.snapshot()))?
            .persist_model(selector)
            .ok()
    }

    pub(super) async fn choices_for_target(
        &self,
        config: &Config,
        targets: &[ui::Target],
        chosen: &ui::Target,
        lang: Language,
    ) -> Result<Value, String> {
        let changed = match lang {
            Language::Korean => {
                "선택한 세션이 종료되었거나 변경됐어요. 모델 버튼에서 다시 선택해 주세요."
            }
            Language::English => {
                "This session has stopped or changed. Choose it again from Models."
            }
        };
        let session = self.picker_session(&chosen.key).ok_or(changed)?;
        let snapshot = session.snapshot();
        if !selected(chosen, &snapshot) {
            return Err(changed.into());
        }
        // A pending switch has its own verified choices. It must not depend on discovery
        // or a fresh model readback to offer the target and any known previous model.
        if let Some(pending) = session.model_recovery() {
            return Ok(ui::recovery(chosen, &pending, lang));
        }
        let place = session.place();
        let omp = match &place {
            Place::Local => self.jobs.ctx().omp.path(),
            Place::Worker(_) => Some("omp".into()),
        };
        let (lead, omp_models, picker) = tokio::join!(
            async {
                match &config.lead {
                    Some(lead) => configured_lead(session.as_ref(), lead).await.map(Some),
                    None => Ok(None),
                }
            },
            async {
                match omp.as_deref() {
                    Some(omp) => model_suggestions(omp, &place, Path::new(&snapshot.cwd)).await,
                    None => Vec::new(),
                }
            },
            session.model_picker(super::render::PICKER_MAX + 1)
        );
        let mut suggestions = Vec::new();
        match lead {
            Ok(lead) => suggestions.extend(lead),
            Err(why) => {
                crate::log::debug(
                    "configured lead suggestion unavailable",
                    &[("reason", &why)],
                );
            }
        }
        suggestions.extend(config.lanes.model.iter().cloned());
        suggestions.extend(omp_models);

        // Tern may change model locally without publishing a new snapshot. Read back after all
        // discovery and check that both the process and conversation still match the menu.
        session.refresh().await?;
        let current = self.picker_session(&chosen.key).ok_or(changed)?;
        let snapshot = current.snapshot();
        if !Arc::ptr_eq(&session, &current) || !selected(chosen, &snapshot) {
            return Err(changed.into());
        }
        if let Some(pending) = current.model_recovery() {
            return Ok(ui::recovery(chosen, &pending, lang));
        }
        if !snapshot.fresh {
            return Err("the selected session's current model is unavailable".into());
        }
        let current = super::target(chosen.key.clone(), &snapshot).ok_or(changed)?;
        suggestions.extend(targets.iter().filter_map(|target| {
            let other = self.picker_session(&target.key)?;
            let snapshot = other.snapshot();
            if other.place() == place && selected(target, &snapshot) {
                snapshot.routed_model()
            } else {
                None
            }
        }));
        Ok(ui::choices(&current, &suggestions, &picker, lang))
    }
}
