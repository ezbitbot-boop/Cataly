//! Read one owner's selected OMP journal tail, never a directory of sessions. Recheck the
//! current state on each read: there may be no new bytes after a disconnect during a question.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::watch;

use super::{Filter, Spec, Streams};
use crate::config::{Config, journals::Source};
use crate::host::{dialogs, inbox};
use crate::jobs::event::{self, EventKind};
use crate::relay::discord::form;
use crate::sys::{backoff::Backoff, command, now_ms, secrets};

const EVERY: Duration = Duration::from_secs(10);
const CAP: u64 = 64 * 1024;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct Watch {
    message: String,
    pub(super) binding: String,
    last: Option<String>,
    offline: bool,
}

/// Background reads keep only a digest. Never put tool arguments in notices or saved jobs.
fn pending(bytes: &[u8]) -> Result<Option<String>, ()> {
    Ok(open_ask(bytes)?.map(|ask| ask.key))
}

struct Pending {
    key: String,
    arguments: Option<Value>,
}

/// Only complete records at the tip can establish a pending question. A start
/// marker can fit when the call does not. Join it only to the matching call in
/// this turn, never a previous one, even if a call ID is reused.
fn open_ask(bytes: &[u8]) -> Result<Option<Pending>, ()> {
    let Some(end) = bytes.iter().rposition(|b| *b == b'\n') else {
        return Err(());
    };
    let mut results = Vec::new();
    let mut marker = None;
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
            break;
        }
        match entry.get("type").and_then(Value::as_str) {
            Some("custom")
                if entry.get("customType").and_then(Value::as_str)
                    == Some("tool_execution_start") =>
            {
                let data = entry.get("data").ok_or(())?;
                if data["toolName"] == "ask" && marker.is_none() {
                    let Some(key) = question(&data["toolCallId"], &results)? else {
                        return Ok(None);
                    };
                    marker = Some(Pending {
                        key,
                        arguments: None,
                    });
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
                            if call["type"] == "toolCall"
                                && call["name"] == "ask"
                                && let Some(key) = question(&call["id"], &results)?
                                && marker.as_ref().is_none_or(|m| m.key == key)
                            {
                                return Ok(Some(Pending {
                                    key,
                                    arguments: call.get("arguments").cloned(),
                                }));
                            }
                        }
                        break;
                    }
                    Some("user") => break,
                    _ => {}
                }
            }
            Some("custom_message")
                if entry.get("customType").and_then(Value::as_str) == Some("session-transfer") =>
            {
                break;
            }
            Some("session" | "compaction" | "branch_summary") => break,
            Some(_) => {}
            None => return Err(()),
        }
    }
    Ok(marker)
}

fn question(id: &Value, results: &[String]) -> Result<Option<String>, ()> {
    let id = id.as_str().filter(|id| !id.is_empty()).ok_or(())?;
    Ok((!results.iter().any(|done| done == id)).then(|| inbox::digest("ask", id)))
}

/// Only visible wording and choices leave the reader, never defaults, hidden
/// values, raw markup, other tool arguments or results.
fn visible(args: &Value) -> Option<String> {
    let clean = |s: &str| secrets::mask_all(&dialogs::clean(s));
    let field = |text: &str, choices: Vec<String>, multi: bool| json!({"question":clean(text), "options":choices, "multi":multi});
    let mut questions = Vec::new();
    let mut context = String::new();
    if let Some(html) = args["html"].as_str() {
        let form = form::read(html).ok()?;
        context = clean(&form.text);
        for f in form.editable() {
            let labels = f.choices.iter().map(|c| clean(&c.label)).collect();
            questions.push(field(&f.label, labels, f.kind == form::FieldKind::Many));
        }
    } else {
        for item in args["questions"].as_array()? {
            let q = dialogs::question_of(item)?;
            let labels = q.options.iter().map(|s| clean(s)).collect();
            questions.push(field(&q.text, labels, q.multi));
        }
    }
    if questions.is_empty() {
        return None;
    }
    Some(json!({"untrusted":true,"context":context,"questions":questions}).to_string())
}

impl Watch {
    pub(super) fn authorize(
        &mut self,
        cfg: &Config,
        name: &str,
        message: String,
    ) -> Result<(), String> {
        let grant = cfg
            .omp
            .journals
            .get(name)
            .filter(|grant| grant.message == message)
            .ok_or("no OMP journal configured for this name and owner message")?;
        self.message = message;
        self.binding.clone_from(&grant.binding);
        Ok(())
    }

    fn source<'a>(&self, cfg: &'a Config, name: &str) -> Option<&'a Source> {
        let grant = cfg.omp.journals.get(name)?;
        (grant.message == self.message && grant.binding == self.binding).then_some(&grant.source)
    }

    /// Remember the last alert even over a failed or empty read. The same call can still be open.
    fn observe(&mut self, state: Result<Option<String>, ()>) -> Option<String> {
        let offline = state.is_err();
        let changed = self.offline != offline;
        self.offline = offline;
        let status = match state {
            Ok(Some(key)) if self.last.as_ref() != Some(&key) => {
                self.last = Some(key);
                "OMP question pending. Recheck with job.question before relaying the decision"
            }
            Err(()) if changed => "OMP question watch unavailable. Check the source. Retrying",
            Ok(_) if changed => "OMP question watch reconnected",
            _ => return None,
        };
        Some(format!("{status}. Owner request: {}", self.message))
    }
}

async fn snapshot(source: &Source, stopped: &watch::Receiver<bool>) -> Result<Vec<u8>, ()> {
    match source {
        Source::Local(path) => {
            let path = path.clone();
            tokio::task::spawn_blocking(move || {
                crate::omp::transcript::question_tail(&path, CAP).map_err(|_| ())
            })
            .await
            .map_err(|_| ())?
        }
        Source::Remote(argv) => {
            let command = command::Spec {
                argv,
                cwd: None,
                env: &[],
                timeout: EVERY,
                kill_grace: command::KILL_GRACE,
                output_cap: CAP,
                output: command::Output::Capture,
            };
            let output = command::spawn(&command)
                .map_err(|_| ())?
                .wait(Some(stopped.clone()))
                .await;
            if !output.success() || output.truncated || output.pipes_held {
                return Err(());
            }
            Ok(output.stdout)
        }
    }
}

impl Streams {
    /// Resolve the grant again on every read, including the first read after a restart.
    /// A renamed or replaced source must never redirect an existing watch.
    async fn read_question(
        &self,
        spec: &Spec,
        stopped: &watch::Receiver<bool>,
    ) -> Result<Vec<u8>, ()> {
        let Filter::Questions(watch) = &spec.filter else {
            return Err(());
        };
        let cfg = self.jobs.ctx().config();
        let source = watch.source(&cfg, &spec.name).ok_or(())?;
        let result = snapshot(source, stopped).await;
        watch
            .source(&self.jobs.ctx().config(), &spec.name)
            .ok_or(())?;
        result
    }

    /// Use the saved binding, not just the newly authorized configuration. Do
    /// not hold the registry across SSH or let a stopped/replaced run reply.
    pub(super) async fn current_question(&self, spec: &Spec) -> Result<String, String> {
        let Filter::Questions(watch) = &spec.filter else {
            return Err("not a question watch".into());
        };
        let stopped = self
            .lock()
            .get(&spec.name)
            .filter(|s| s.binding.as_ref() == Some(&watch.binding))
            .ok_or("no active question watch for this grant")?
            .stop
            .subscribe();
        let bytes = self
            .read_question(spec, &stopped)
            .await
            .map_err(|()| "question watch unavailable")?;
        if self.stopping(&stopped) {
            return Err("question watch stopped".into());
        }
        let Some(ask) = open_ask(&bytes).map_err(|()| "question watch unavailable")? else {
            return Ok("no pending question".into());
        };
        ask.arguments
            .as_ref()
            .and_then(visible)
            .ok_or_else(|| "pending question details unavailable; check the terminal".into())
    }

    pub(super) async fn watch_questions(&self, mut spec: Spec, mut stopped: watch::Receiver<bool>) {
        let mut backoff = Backoff::new(EVERY, Duration::from_secs(60));
        let mut shutdown = self.shutdown.clone();
        while !self.stopping(&stopped) {
            let read = self
                .read_question(&spec, &stopped)
                .await
                .and_then(|b| pending(&b));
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
