//! The hub prepares a lane workspace and saves its placement before OMP can start.

use std::path::Path;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::json;

use super::record::Validated;
use super::{Lanes, Record, docs, git};
use crate::host::Runtime;
use crate::host::startup::Cleanup;
use crate::store::lanes::Revision;
use crate::worker::{link::Link, method};

pub(super) const RESERVATION: &str = "empty_workspace";

#[derive(Serialize, Deserialize)]
pub(super) struct Reservation {
    worker: String,
    digest: String,
    pub(super) token: String,
    /// Once set, allocation may have reached this specific worker state root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) root_id: Option<String>,
}

#[derive(Deserialize)]
struct Location {
    cwd: String,
}

#[derive(Deserialize)]
struct RootIdentity {
    root_id: String,
}

pub(super) fn empty_workspace_note(worker: &str) -> String {
    format!("{worker} · empty workspace and session file are on the worker")
}

async fn workspace(link: &Link, key: &str, token: &str, root_id: &str) -> Result<String, String> {
    let answer = link
        .call(
            method::WORKSPACE,
            json!({ "key": key, "token": token, "create": true, "root_id": root_id }),
            Duration::from_secs(12),
        )
        .await?;
    let location: Location = serde_json::from_value(answer)
        .map_err(|e| format!("invalid worker workspace reply: {e}"))?;
    if !link.path_is_absolute(&location.cwd) {
        return Err("the worker did not return an absolute workspace path".into());
    }
    Ok(location.cwd)
}

impl<R: Runtime> Lanes<R> {
    /// A pending allocation fences its key, including opens that would not use the worker.
    pub(super) async fn workspace_reservation(
        &self,
        valid: &Validated,
        digest: &str,
    ) -> Result<Option<(Reservation, i64)>, String> {
        let Some((saved, version)) =
            docs::get::<Reservation>(&self.env.store, RESERVATION, &valid.key).await?
        else {
            return Ok(None);
        };
        if valid.checkout.is_none()
            && valid.worker.as_deref() == Some(saved.worker.as_str())
            && saved.digest == digest
        {
            return Ok(Some((saved, version)));
        }
        Err(format!(
            "the key {} has a pending empty workspace for another open; use its original inputs or another key",
            valid.key
        ))
    }

    pub(super) async fn allocate_workspace(
        &self,
        rec: &mut Record,
        valid: &Validated,
        reserved: Option<(Reservation, i64)>,
        worker_link: Option<&Link>,
    ) -> Result<(Revision, Option<String>), String> {
        let _worktree_use = self.worktree_use.read().await;
        let note = match (valid.checkout.as_ref(), rec.worker.clone()) {
            (None, Some(worker)) => {
                let reserved = reserved.ok_or("missing empty workspace reservation")?;
                let link = worker_link.ok_or("empty workspace worker is unavailable")?;
                let note = self
                    .prepare_empty_workspace(rec, &worker, link, reserved)
                    .await?;
                rec.startup_cleanup = Some(Cleanup::NotSpawned);
                Some(note)
            }
            (Some(checkout), Some(worker)) => {
                let prepared = self.prepare_checkout(checkout, &rec.key, &worker).await?;
                rec.cwd.clone_from(&prepared.cwd);
                rec.worktrees.push(prepared.cwd.clone());
                if !rec.look_only {
                    rec.memory_origin.clone_from(&prepared.memory_origin);
                }
                Some(prepared.note())
            }
            (Some(checkout), None) => {
                // Validation preceded the lock; a close may have removed this directory since.
                if !checkout.cwd.is_dir() {
                    return Err(format!("{} is not a directory", checkout.cwd.display()));
                }
                if let Some(w) = &checkout.worktree {
                    git::add_worktree(&checkout.cwd, &w.path, &w.branch, &w.base).await?;
                    rec.worktrees.push(w.path.clone());
                    let path = w.path.clone();
                    if let Ok(Ok(real)) =
                        tokio::task::spawn_blocking(move || std::fs::canonicalize(path)).await
                    {
                        rec.cwd = real.display().to_string();
                    }
                }
                None
            }
            (None, None) => return Err("workspace empty requires a named worker".into()),
        };
        let owner = valid
            .owner_word
            .as_ref()
            .filter(|_| rec.empty_workspace.is_some());
        let owner = owner.map(|word| word.admission(&format!("lane.open:{}", rec.key)));
        rec.empty_owner_admitted = owner.is_some();
        let rev = self
            .save_record(rec, None, Some("opened".into()), owner)
            .await
            .map_err(|e| {
                if rec.empty_workspace.is_some() {
                    format!("{e}; empty workspace retained: {}", rec.cwd)
                } else {
                    format!("{e}; worktrees retained: {}", rec.worktrees.join(", "))
                }
            })?;
        #[cfg(debug_assertions)]
        if rec.empty_workspace.is_some() {
            crate::sys::fault::point("lane_after_empty_workspace_save");
        }
        Ok((rev, note))
    }

    /// Reserve the original request before it can create a thread or a directory.
    pub(super) async fn reserve_workspace(
        &self,
        valid: &Validated,
        digest: &str,
        saved: Option<(Reservation, i64)>,
    ) -> Result<Option<(Reservation, i64)>, String> {
        if valid.checkout.is_some() || saved.is_some() {
            return Ok(saved);
        }
        let worker = valid
            .worker
            .as_deref()
            .ok_or("empty workspace needs a named worker")?;
        let pending = Reservation {
            worker: worker.into(),
            digest: digest.into(),
            token: crate::host::random_hex(16),
            root_id: None,
        };
        let version =
            docs::put(&self.env.store, RESERVATION, &valid.key, &pending, Some(0)).await?;
        Ok(Some((pending, version)))
    }

    pub(super) async fn empty_worker(&self, worker: &str) -> Result<std::sync::Arc<Link>, String> {
        let link = self.worker_up(worker).await?;
        if !link.hello.empty_workspace {
            return Err(format!(
                "{worker} does not support empty workspaces; run cataly update on {worker}"
            ));
        }
        Ok(link)
    }

    async fn prepare_empty_workspace(
        &self,
        rec: &mut Record,
        worker: &str,
        link: &Link,
        (mut reservation, version): (Reservation, i64),
    ) -> Result<String, String> {
        if reservation.root_id.is_none() {
            let answer = link
                .call(
                    method::WORKSPACE,
                    json!({ "identity_only": true }),
                    Duration::from_secs(12),
                )
                .await?;
            let identity: RootIdentity = serde_json::from_value(answer)
                .map_err(|e| format!("invalid worker workspace root identity: {e}"))?;
            reservation.root_id = Some(identity.root_id);
            docs::put(
                &self.env.store,
                RESERVATION,
                &rec.key,
                &reservation,
                Some(version),
            )
            .await?;
        }
        rec.cwd = workspace(
            link,
            &rec.key,
            &reservation.token,
            reservation
                .root_id
                .as_deref()
                .ok_or("missing worker workspace root identity")?,
        )
        .await?;
        rec.empty_workspace = Some(reservation.token);
        Ok(empty_workspace_note(worker))
    }

    pub(super) async fn verify_empty_workspace(&self, rec: &Record) -> Result<(), String> {
        let Some(token) = &rec.empty_workspace else {
            return Ok(());
        };
        let worker = rec
            .worker
            .as_deref()
            .ok_or("empty workspace has no worker")?;
        let link = self.worker_up(worker).await?;
        link.verify_workspace(
            &crate::worker::WorkspaceIdentity {
                key: rec.key.clone(),
                token: token.clone(),
            },
            Path::new(&rec.cwd),
        )
        .await
    }
}
