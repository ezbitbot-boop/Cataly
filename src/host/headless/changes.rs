//! A switch is not complete at the RPC boundary: a caller may still owe a durable pin.
//! Only the intent survives a crash. In particular we never replay an RPC from this log.

use std::sync::{Arc, Weak};

use serde::{Deserialize, Serialize};

use super::{Inner, ModelState, Proof, ReadState, Resolution, Role, StartSpec, State};
use crate::host::model::{ChangeReceipt, Recovery};

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
struct Pin {
    model: String,
    upstream: Option<String>,
    thinking: Option<String>,
}

impl Pin {
    fn resolved(r: &Resolution) -> Self {
        Self {
            model: format!("{}/{}", r.provider, r.id),
            upstream: r.upstream.clone(),
            thinking: r.requested.clone(),
        }
    }

    fn observed(live: ModelState<'_>) -> Option<Self> {
        // A concrete effective level alone is not evidence of a fixed setting.
        let thinking = live.configured?;
        let effective = live.effective?;
        if thinking != "auto" && thinking != effective {
            return None;
        }
        Some(Self {
            model: live.model?.into(),
            upstream: live.upstream.map(str::to_owned),
            thinking: Some(thinking.into()),
        })
    }

    fn selector(&self) -> String {
        let mut text = self.model.clone();
        if let Some(route) = &self.upstream {
            text.push('@');
            text.push_str(route);
        }
        if let Some(level) = &self.thinking {
            text.push(':');
            text.push_str(level);
        }
        text
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Intent {
    file: String,
    previous: Option<Pin>,
    effective: Option<String>,
    target: Pin,
    persist: bool,
    fallback: bool,
}

pub(super) struct Pending {
    id: String,
    intent: Intent,
    lease: Weak<()>,
    pub(super) confirmed: Option<Resolution>,
}

impl Pending {
    pub(super) fn targets(&self, live: ModelState<'_>) -> bool {
        let pin = &self.intent.target;
        live.model == Some(pin.model.as_str()) && live.upstream == pin.upstream.as_deref()
    }

    pub(super) fn reason(&self, st: &State) -> String {
        let options = self.options(st);
        let scope = if options.persist {
            "saved pin"
        } else {
            "live only"
        };
        let mut text = format!(
            "model change pending ({scope}); recover:{}:target ({})",
            self.id, options.target
        );
        for (name, selector) in [("previous", options.previous), ("current", options.current)] {
            if let Some(selector) = selector {
                use std::fmt::Write as _;
                let _ = write!(text, ", recover:{}:{name} ({selector})", self.id);
            }
        }
        text
    }

    fn options(&self, st: &State) -> Recovery {
        let current = st
            .latest
            .as_ref()
            .filter(|_| {
                st.fresh
                    && !self.intent.fallback
                    && st.fallback.is_none()
                    && st.fallback_report.is_none()
            })
            .and_then(|s| Pin::observed(s.model_state()));
        Recovery {
            id: self.id.clone(),
            previous: self.intent.previous.as_ref().map(Pin::selector),
            target: self.intent.target.selector(),
            current: current.as_ref().map(Pin::selector),
            persist: self.intent.persist,
        }
    }
}

pub(super) enum Switch {
    Explicit,
    Fallback,
    Recover {
        id: String,
        action: String,
        selector: String,
    },
}

impl Switch {
    pub(super) fn selector<'a>(&'a self, input: &'a str) -> &'a str {
        match self {
            Self::Recover { selector, .. } => selector,
            _ => input,
        }
    }

    pub(super) fn accepting(&self) -> bool {
        matches!(self, Self::Recover { action, .. } if action == "current")
    }
}

impl State {
    pub(super) fn recovery(&self) -> Option<Recovery> {
        self.pending.as_ref().map(|p| p.options(self))
    }

    pub(super) fn switch(&self, input: &str, lane: bool) -> Result<Switch, String> {
        let Some(pending) = &self.pending else {
            return if input.starts_with("recover:") {
                Err("this recovery is no longer pending".into())
            } else {
                Ok(Switch::Explicit)
            };
        };
        if pending.lease.upgrade().is_some() {
            return Err(crate::host::CHANGE_IN_FLIGHT.into());
        }
        // Lanes checked the owner's operation ID under its turn lock. This is a
        // replacement, not permission to retire the previous hold on refusal.
        if lane && pending.intent.persist && !input.starts_with("recover:") {
            return Ok(Switch::Recover {
                id: pending.id.clone(),
                action: "replace".into(),
                selector: input.into(),
            });
        }
        let (id, action) = Recovery::parse(input)
            .filter(|(id, _)| *id == pending.id)
            .ok_or("model change pending; owner recovery required")?;
        let options = pending.options(self);
        let selector = match action {
            "previous" => options.previous,
            "current" => options.current,
            _ => Some(options.target),
        }
        .ok_or("this model setting cannot be verified")?;
        Ok(Switch::Recover {
            id: id.into(),
            action: action.into(),
            selector,
        })
    }
}

fn key(inner: &Inner, session_id: &str) -> String {
    serde_json::json!(["headless", inner.worker, session_id]).to_string()
}

impl Inner {
    pub(super) async fn pending_at_start(
        &self,
        spec: &StartSpec,
        first: &ReadState,
        proof: &Proof,
    ) -> Result<Option<Pending>, String> {
        let Some(store) = &self.settings.model_store else {
            return Ok(None);
        };
        let key = key(self, &first.session_id);
        let lookup = key.clone();
        let Some((id, data)) = store
            .read(move |r| r.model_change(&lookup))
            .await
            .map_err(|e| e.to_string())?
        else {
            return Ok(None);
        };
        let intent: Intent =
            serde_json::from_str(&data).map_err(|e| format!("unreadable model change: {e}"))?;
        if self.recorded(&first.session_file) != intent.file
            || spec.expected_id.as_ref() != Some(&first.session_id)
        {
            return Err("pending model change belongs to another transcript".into());
        }
        // The start spec comes from the saved pin, not from this intent. Both startup
        // readbacks and the session's own catalog must agree with the same endpoint.
        let live = first.model_state();
        if let Proof::Resolved(r) = proof
            && r.reports_facts()
            && r.judge(live).is_none()
            && let Some(observed) = Pin::observed(live)
            && observed.model == format!("{}/{}", r.provider, r.id)
            && observed.upstream == r.upstream
            && (Pin::resolved(r) == intent.target
                || (intent.previous.as_ref() == Some(&observed)
                    && live.effective == intent.effective.as_deref()
                    && r.requested == observed.thinking))
        {
            store
                .finish_model_change(&key, &id)
                .await
                .map_err(|e| e.to_string())?;
            return Ok(None);
        }
        Ok(Some(Pending {
            id,
            intent,
            lease: Weak::new(),
            confirmed: None,
        }))
    }

    pub(super) async fn journal(
        self: &Arc<Self>,
        current: &ReadState,
        r: &Resolution,
        switch: &Switch,
        panel: bool,
    ) -> Result<Option<ChangeReceipt>, String> {
        let Some(store) = self.settings.model_store.clone() else {
            return Ok(None);
        };
        let (intent, replace) = {
            let st = self.lock();
            match (switch, &st.pending) {
                (
                    Switch::Recover {
                        id,
                        action,
                        selector,
                    },
                    Some(p),
                ) if *id == p.id && p.lease.upgrade().is_none() => {
                    let mut intent = p.intent.clone();
                    if self.role == Role::Lead && intent.persist && !panel {
                        return Err("this recovery requires the configuration writer".into());
                    }
                    let selected = match action.as_str() {
                        "current" if p.options(&st).current.as_ref() == Some(selector) => {
                            Pin::observed(current.model_state())
                        }
                        "previous" => intent.previous.clone(),
                        "target" => Some(intent.target.clone()),
                        "replace" => Some(Pin::resolved(r)),
                        _ => None,
                    };
                    if selected.as_ref() != Some(&Pin::resolved(r)) {
                        return Err(
                            "the selected model or route changed; inspect the session again".into(),
                        );
                    }
                    intent.target = Pin::resolved(r);
                    (intent, Some(id.clone()))
                }
                (Switch::Explicit | Switch::Fallback, None) => {
                    let fallback = matches!(switch, Switch::Fallback)
                        || st.fallback.is_some()
                        || st.fallback_report.is_some();
                    let live = current.model_state();
                    (
                        Intent {
                            file: self.recorded(&current.session_file),
                            previous: Pin::observed(live).filter(|_| !fallback),
                            effective: live.effective.map(str::to_owned),
                            target: Pin::resolved(r),
                            persist: !matches!(switch, Switch::Fallback)
                                && (panel || self.role == Role::Lane),
                            fallback,
                        },
                        None,
                    )
                }
                _ => return Err("the pending model change moved on".into()),
            }
        };
        let data = serde_json::to_string(&intent).map_err(|e| e.to_string())?;
        let change = ChangeReceipt {
            key: key(self, &current.session_id),
            id: crate::host::random_hex(16),
            persist: intent.persist,
            lease: Arc::new(()),
        };
        let old = {
            let mut st = self.lock();
            let old = st.pending.replace(Pending {
                id: change.id.clone(),
                intent,
                lease: Arc::downgrade(&change.lease),
                confirmed: None,
            });
            self.publish(&mut st);
            old
        };
        // The writer may commit even after its waiter was cancelled. Keep the lease until
        // its result has been reflected in the input barrier. Never detach a model RPC.
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            if let Err(e) = store
                .begin_model_change(&change.key, &change.id, &data, replace.as_deref())
                .await
            {
                let mut st = inner.lock();
                st.pending = old;
                inner.publish(&mut st);
                return Err(format!("model change not started: {e}"));
            }
            Ok(Some(change))
        })
        .await
        .map_err(|e| e.to_string())?
    }

    pub(super) async fn complete(
        self: &Arc<Self>,
        change: &ChangeReceipt,
        refused: bool,
    ) -> Result<(), String> {
        let inner = Arc::clone(self);
        let receipt = change.clone();
        tokio::spawn(async move {
            let _gate = inner.readback_gate.lock().await;
            let committed = receipt.persist && inner.role == Role::Lane && !refused;
            {
                let mut st = inner.lock();
                let p = st
                    .pending
                    .as_ref()
                    .filter(|p| {
                        p.id == receipt.id && p.lease.ptr_eq(&Arc::downgrade(&receipt.lease))
                    })
                    .ok_or("the model change is no longer current")?;
                if !refused {
                    let r = p.confirmed.as_ref().ok_or("no confirmed model readback")?;
                    if !st.idle_for_model(None).is_ok_and(|s| {
                        let live = s.model_state();
                        r.judge(live).is_none() && r.configured.as_deref() == live.configured
                    }) {
                        let why = "the model changed before the pin was saved";
                        if committed {
                            // There is no longer a journal row to recover. Fence this process
                            // rather than inviting an impossible CAS on a committed lane.
                            inner.fault_locked(&mut st, why);
                        }
                        return Err(why.to_owned());
                    }
                }
            }
            // ModelSave already retired its operation in the pin transaction.
            if !committed {
                inner
                    .settings
                    .model_store
                    .as_ref()
                    .ok_or("missing model store")?
                    .finish_model_change(&receipt.key, &receipt.id)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            let mut st = inner.lock();
            if let Some(p) = st.pending.take()
                && let Some(r) = p.confirmed
            {
                inner.install_model(&mut st, r);
                inner.settle_fallback(&mut st);
            }
            inner.publish(&mut st);
            Ok(())
        })
        .await
        .map_err(|e| e.to_string())?
    }
}

/// A dropped RPC waiter does not cancel a line already written to OMP. Never allow a
/// recovery on that process to race a late model or effort write.
pub(super) struct InFlight<'a>(pub(super) Option<&'a Inner>);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        if let Some(inner) = self.0 {
            inner.fault("model change interrupted before acknowledgement");
        }
    }
}
