//! Read one owner's selected OMP journal tail, never a directory of sessions. Recheck the
//! current state on each read: there may be no new bytes after a disconnect during a question.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::watch;

use super::{Filter, Spec, Streams};
use crate::host::inbox;
use crate::jobs::event::{self, EventKind};
use crate::sys::{backoff::Backoff, command, now_ms};

const EVERY: Duration = Duration::from_secs(10);
const CAP: u64 = 64 * 1024;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct Watch {
    pub(super) message: String,
    last: Option<String>,
    offline: bool,
}

/// Only completed records at the tip can establish a pending question. A byte tail may
/// start inside a record. Never forward the form, tool arguments, answers or partial text.
fn pending(bytes: &[u8]) -> Result<Option<String>, ()> {
    let Some(end) = bytes.iter().rposition(|b| *b == b'\n') else {
        return Err(());
    };
    let mut results = Vec::new();
    let mut lines = bytes
        .get(..end)
        .ok_or(())?
        .rsplit(|b| *b == b'\n')
        .peekable();
    while let Some(line) = lines.next() {
        let entry = match serde_json::from_slice::<Value>(line) {
            Ok(entry) => entry,
            Err(_) if lines.peek().is_none() && line.len() < end => break,
            Err(_) => return Err(()),
        };
        if entry
            .get("activeLeafId")
            .is_some_and(|leaf| Some(leaf) != entry.get("id"))
        {
            return Ok(None);
        }
        match entry.get("type").and_then(Value::as_str) {
            Some("custom")
                if entry.get("customType").and_then(Value::as_str)
                    == Some("tool_execution_start") =>
            {
                let data = entry.get("data").ok_or(())?;
                if data["toolName"] == "ask" {
                    return question(&data["toolCallId"], &results);
                }
            }
            Some("message") => {
                let message = entry.get("message").ok_or(())?;
                match message["role"].as_str() {
                    Some("toolResult") => {
                        if let Some(id) = message["toolCallId"].as_str() {
                            results.push(id.to_owned());
                        }
                    }
                    Some("assistant") => {
                        for call in message["content"].as_array().into_iter().flatten() {
                            if call["type"] == "toolCall" && call["name"] == "ask" {
                                return question(&call["id"], &results);
                            }
                        }
                        return Ok(None);
                    }
                    Some("user") => return Ok(None),
                    _ => {}
                }
            }
            Some("custom_message")
                if entry.get("customType").and_then(Value::as_str) == Some("session-transfer") =>
            {
                return Ok(None);
            }
            Some("session" | "compaction" | "branch_summary") => return Ok(None),
            Some(_) => {}
            None => return Err(()),
        }
    }
    Ok(None)
}

fn question(id: &Value, results: &[String]) -> Result<Option<String>, ()> {
    let id = id.as_str().filter(|id| !id.is_empty()).ok_or(())?;
    Ok((!results.iter().any(|done| done == id)).then(|| inbox::digest("ask", id)))
}

impl Watch {
    /// Remember the last alert even over a failed or empty read. The same call can still be open.
    fn observe(&mut self, state: Result<Option<String>, ()>) -> Option<String> {
        let offline = state.is_err();
        let changed = self.offline != offline;
        self.offline = offline;
        let status = match state {
            Ok(Some(key)) if self.last.as_ref() != Some(&key) => {
                self.last = Some(key);
                "OMP question pending. Check the terminal and relay the unresolved decision now"
            }
            Err(()) if changed => "OMP question watch unavailable. Check the source. Retrying",
            Ok(_) if changed => "OMP question watch reconnected",
            _ => return None,
        };
        Some(format!("{status}. Owner request: {}", self.message))
    }
}

impl Streams {
    pub(super) async fn watch_questions(&self, mut spec: Spec, mut stopped: watch::Receiver<bool>) {
        let mut backoff = Backoff::new(EVERY, Duration::from_secs(60));
        let mut shutdown = self.shutdown.clone();
        while !self.stopping(&stopped) {
            let command = command::Spec {
                argv: &spec.argv,
                cwd: Some(&self.cwd),
                env: &[],
                timeout: EVERY,
                kill_grace: command::KILL_GRACE,
                output_cap: CAP,
                output: command::Output::Capture,
            };
            let read = match command::spawn(&command) {
                Ok(child) => {
                    let output = child.wait(Some(stopped.clone())).await;
                    if output.success() && !output.truncated && !output.pipes_held {
                        pending(&output.stdout)
                    } else {
                        Err(())
                    }
                }
                Err(_) => Err(()),
            };
            let delay = if read.is_err() {
                backoff.next_delay()
            } else {
                backoff.reset();
                EVERY
            };
            self.observe(&mut spec, read).await;
            tokio::select! {
                () = tokio::time::sleep(delay) => {}
                _ = stopped.changed() => break,
                _ = shutdown.changed() => break,
            }
        }
    }

    async fn observe(&self, spec: &mut Spec, read: Result<Option<String>, ()>) {
        let Filter::Questions(watch) = &spec.filter else {
            return;
        };
        let mut next = watch.clone();
        let Some(text) = next.observe(read) else {
            return;
        };
        let _registry = self.registry.read().await;
        if !self.owns(spec) || *self.shutdown.borrow() {
            return;
        }
        let emit = Self::event(EventKind::StreamLine, spec, true, &text);
        let notice = event::hub_post(emit, &self.jobs.ctx().config(), now_ms());
        let mut updated = spec.clone();
        updated.filter = Filter::Questions(next);
        if self.save_progress(&updated, Some(notice)).await {
            *spec = updated;
            self.jobs.stream().wake_after_commit();
        }
    }
}

#[cfg(test)]
mod tests;
