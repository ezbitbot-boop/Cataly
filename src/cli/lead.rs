//! `cataly chat ...` (COORD-01, COORD-13, COORD-18; HOST-14, HOST-17, HOST-18).

use std::time::Duration;

use serde::Deserialize as _;
use serde_json::{Value, json};

use super::client::Client;
use super::{CALL_TIMEOUT, Failure, exit, out, show};
use crate::cli::args::Parsed;
use crate::proto::method;

/// A start binds within 30 s and a stop ends within 22 s (DESIGN 9.4); both with margin.
pub(super) const LIFECYCLE_TIMEOUT: Duration = Duration::from_secs(75);
/// A Slack upload: ticket and completion calls plus the 60 s transfer.
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(150);

pub(super) fn text(v: &Value, key: &str) -> String {
    match v.get(key) {
        Some(Value::String(s)) => clean_line(s),
        Some(Value::Null) | None => "-".into(),
        Some(other) => other.to_string(),
    }
}

fn clean_line(s: &str) -> String {
    s.replace(char::is_control, " ")
}

/// A session's todo progress and context use, as OMP last reported them (`todos 2/5 (Write the
/// parser), context 41%`); `None` when OMP reported neither.
pub(super) fn progress_text(progress: &Value) -> Option<String> {
    let todos = progress.get("todos").filter(|t| t.is_object()).map(|t| {
        let current = t
            .get("current")
            .and_then(Value::as_str)
            .map_or_else(String::new, |c| format!(" ({})", clean_line(c)));
        format!("todos {}/{}{current}", text(t, "done"), text(t, "total"))
    });
    let context = progress
        .get("context_percent")
        .and_then(Value::as_u64)
        .map(|p| format!("context {p}%"));
    match (todos, context) {
        (Some(todos), Some(context)) => Some(format!("{todos}, {context}")),
        (todos, context) => todos.or(context),
    }
}

pub(super) fn print_view(v: &Value) {
    for line in view_lines(v) {
        out::line(&line);
    }
}

fn view_lines(v: &Value) -> Vec<String> {
    let mut lines = Vec::new();
    let held = v.get("phase").and_then(Value::as_str) == Some("held");
    let reason = v
        .get("reason")
        .and_then(Value::as_str)
        .map_or_else(String::new, |r| {
            // A hold says why in plain words, as its notice does; the raw reason is in `--json`.
            let r = if held {
                crate::host::lead::notice::Cause::of(r)
                    .text(crate::config::Language::English)
                    .0
            } else {
                r
            };
            format!(" ({})", clean_line(r))
        });
    match v.get("asleep").filter(|a| a.is_object()) {
        Some(a) => lines.push(format!(
            "Cataly   asleep since {}, session {}; it wakes when a message needs it",
            a.get("since_ms")
                .and_then(Value::as_i64)
                .map_or_else(|| "-".into(), crate::jobs::instant_text),
            text(a, "session_id")
        )),
        None => lines.push(format!("Cataly   {}{reason}", text(v, "phase"))),
    }
    if let Some(s) = v.get("session").filter(|s| s.is_object()) {
        // On a fallback the configured model leads, then the fallback and its cause.
        let fallback = s
            .get("fallback")
            .filter(|f| f.is_object())
            .map(|f| (f, f.get("limit") == Some(&Value::Bool(true))));
        let model = match fallback {
            Some((f, limit)) => {
                let reason = text(f, "reason");
                let cause = if limit {
                    "usage or rate limit"
                } else {
                    crate::host::fallback_cause(&reason)
                };
                format!(
                    "{} (on fallback: {}, {cause})",
                    text(s, "requested_model"),
                    text(f, "model")
                )
            }
            None => text(s, "model"),
        };
        lines.push(format!(
            "session  {} {} on {model}, status {}",
            text(s, "session_id"),
            text(s, "session_file"),
            text(s, "status")
        ));
        if let Some((f, limit)) = fallback {
            let back = if limit {
                "OMP controls the return under your retry settings"
            } else {
                "back at its next turn"
            };
            lines.push(format!("fallback {}; {back}", text(f, "reason")));
        }
        if let Some(q) = s.get("quota_blocked").and_then(Value::as_str) {
            lines.push(format!("quota    blocked: {}", clean_line(q)));
        }
        if s.get("background_pending") == Some(&Value::Bool(true)) {
            lines.push(
                "background  a job the interrupted turn started still runs; stop, update, \
                 sleep and close wait for OMP to settle"
                    .into(),
            );
        }
        let dialogs = s
            .get("dialogs")
            .and_then(Value::as_array)
            .map_or(0, Vec::len);
        if dialogs > 0 {
            lines.push(format!("dialogs  {dialogs} pending"));
        }
        if let Some(progress) = s.get("progress").and_then(progress_text) {
            lines.push(format!("progress {progress}"));
        }
    }
    if let Some(reports) = v.get("tools").and_then(Value::as_array) {
        for report in reports {
            if let Ok(report) = crate::proto::ToolCapabilities::deserialize(report) {
                lines.push(tools_line(&report));
            }
        }
    }
    lines.push(format!(
        "inbox    {} waiting, {} notes for the next wake, {} sent, {} in doubt",
        text(v, "waiting"),
        text(v, "notes"),
        text(v, "sent"),
        text(v, "in_doubt")
    ));
    startup_lines(v, &mut lines);
    lines
}

/// The model recovery or check, startup evidence and, while held, what the owner was told.
fn startup_lines(v: &Value, lines: &mut Vec<String>) {
    if let Some(reason) = v
        .get("session")
        .and_then(|s| s.get("reason"))
        .and_then(Value::as_str)
        && reason
            .split_whitespace()
            .any(|word| crate::host::model::Recovery::parse(word).is_some())
    {
        lines.push(format!("model    {}", clean_line(reason)));
        lines.push("         Use: cataly chat model <recovery-selector>".into());
    } else if let Some(check) = v.get("model_check").and_then(Value::as_str) {
        lines.push(format!(
            "model    check: {}; it keeps working",
            clean_line(check)
        ));
    }
    for line in v
        .get("startup")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        lines.push(clean_line(line));
    }
    if let Some(notice) = v.get("notice").and_then(Value::as_str) {
        lines.push(String::new());
        for line in notice.lines() {
            lines.push(clean_line(line));
        }
    }
}

fn tools_line(report: &crate::proto::ToolCapabilities) -> String {
    let names = report.nonstock.join(", ");
    let names = if names.is_empty() { "none" } else { &names };
    clean_line(&format!("tools    {}: non-stock {names}", report.session))
}

/// The same session inventory line in both `status` and `chat status`.
pub(super) fn print_tools(report: &crate::proto::ToolCapabilities) {
    out::line(&tools_line(report));
}

fn simple(hub: &mut Client, name: &str, params: Value, as_json: bool) -> Result<(), Failure> {
    // A model switch can wait for the current turn before resolving and verifying the model.
    let timeout = if name == method::LEAD_MODEL {
        LIFECYCLE_TIMEOUT
    } else {
        CALL_TIMEOUT
    };
    let reply = hub.call(name, params, timeout)?;
    show(reply, as_json, |v: Value| match v {
        Value::String(s) => out::line(&s),
        Value::Object(m) if m.is_empty() => out::line("done"),
        other => out::line(&other.to_string()),
    })
}

pub(super) fn print_relay(relay: &str, v: &Value) {
    for line in relay_lines(relay, v) {
        out::line(&line);
    }
}

fn relay_lines(relay: &str, v: &Value) -> Vec<String> {
    let mut lines = Vec::new();
    let h = v.get("health").unwrap_or(&Value::Null);
    let reason = h
        .get("reason")
        .and_then(Value::as_str)
        .map_or_else(String::new, |r| format!(" ({})", clean_line(r)));
    lines.push(format!(
        "{relay:<8} {}{reason}, {}",
        text(h, "state"),
        if v.get("healthy") == Some(&Value::Bool(true)) {
            "healthy"
        } else {
            "not healthy"
        }
    ));
    lines.push(format!(
        "bot      {} for owner {}, buttons {}",
        text(h, "bot"),
        text(h, "owner"),
        if h.get("buttons") == Some(&Value::Bool(true)) {
            "on"
        } else {
            "off"
        }
    ));
    let c = v.get("counts").unwrap_or(&Value::Null);
    lines.push(format!(
        "rooms    {} watched, {} followed threads, {} held",
        if h["watched_channels"].is_number() {
            text(h, "watched_channels")
        } else {
            text(c, "rooms")
        },
        text(h, "followed_threads"),
        text(c, "held")
    ));
    lines.push(format!(
        "queue    {} waiting, {} answers to post, {} owed replies open",
        text(c, "queued"),
        text(c, "answers_waiting"),
        text(c, "owed_open")
    ));
    for held in v
        .get("held")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        lines.push(format!(
            "held     room {}: {}",
            text(held, "room"),
            text(held, "reason")
        ));
        if let Some(message) = held.get("failed_message").and_then(Value::as_str) {
            lines.push(format!(
                "         To give up this message without resending it: cataly relay release {relay}:{}/{}",
                text(held, "room"),
                clean_line(message)
            ));
        }
    }
    if let Some(lag) = v.get("receive_lag").filter(|l| !l.is_null()) {
        let ms = |k: &str| lag.get(k).and_then(Value::as_u64).unwrap_or(0) / 1000;
        lines.push(format!(
            "lag      p50 {} ms, p90 {} ms, p99 {} ms, max {} ms ({} readings)",
            ms("p50_us"),
            ms("p90_us"),
            ms("p99_us"),
            ms("max_us"),
            text(lag, "count")
        ));
    }
    if let Some(e) = h.get("last_error").and_then(Value::as_str) {
        lines.push(format!("last     {}", clean_line(e)));
    }
    lines
}

/// `relay`, `discord`, `telegram` and `slack` verbs; `None` for anything else.
pub(super) fn relay_verbs(
    p: &Parsed,
    hub: &mut Client,
    as_json: bool,
) -> Option<Result<(), Failure>> {
    let [relay, verb] = p.spec.path else {
        return None;
    };
    if p.is(&["relay", "release"]) {
        return Some(simple(
            hub,
            method::RELAY_RELEASE,
            json!({ "message": p.args.first() }),
            as_json,
        ));
    }
    let reset = match *relay {
        "discord" => method::DISCORD_RESET,
        "telegram" => method::TELEGRAM_RESET,
        "slack" => method::SLACK_RESET,
        _ => return None,
    };
    let result = match *verb {
        "reset" => simple(hub, reset, json!({}), as_json),
        "upload" if *relay == "slack" => {
            let file = p.args.get(1).map(|f| {
                let path = std::path::Path::new(f);
                std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf())
            });
            hub.call(
                method::SLACK_UPLOAD,
                json!({
                    "channel": p.args.first(),
                    "file": file.map(|f| f.display().to_string()),
                    "thread": p.value("--thread"),
                }),
                UPLOAD_TIMEOUT,
            )
            .map_err(Failure::from)
            .and_then(|v| {
                show(v, as_json, |v: Value| {
                    out::line(&format!("uploaded {}", text(&v, "file")));
                })
            })
        }
        _ => return None,
    };
    Some(result)
}

fn parse_after(raw: Option<&str>) -> Result<u64, Failure> {
    raw.map_or(Ok(0), |a| a.trim().parse::<u64>())
        .map_err(|_| Failure::Usage("--after takes a sequence number".into()))
}

fn model_arg(raw: &str) -> Result<&str, Failure> {
    let model = raw.trim();
    if model.is_empty() {
        return Err(Failure::Usage("expected a model name".into()));
    }
    Ok(model)
}

/// `chat` verbs; `None` for anything else.
pub(super) fn verbs(p: &Parsed, hub: &mut Client, as_json: bool) -> Option<Result<(), Failure>> {
    let arg = |n: usize| p.args.get(n).cloned().unwrap_or_default();
    let result = match p.spec.path {
        ["chat", verb @ ("start" | "stop")] => {
            let (m, params) = if *verb == "start" {
                (method::LEAD_START, json!({ "fresh": p.flag("--fresh") }))
            } else {
                (method::LEAD_STOP, json!({ "force": p.flag("--force") }))
            };
            hub.call(m, params, LIFECYCLE_TIMEOUT)
                .map_err(Failure::from)
                .and_then(|v| show(v, as_json, |v: Value| print_view(&v)))
        }
        ["chat", "send"] => send(p, hub, as_json),
        ["chat", "inbox"] => hub
            .call(method::LEAD_INBOX, json!({}), CALL_TIMEOUT)
            .map_err(Failure::from)
            .and_then(|v| {
                show(v, as_json, |v: Value| {
                    let rows = v.as_array().cloned().unwrap_or_default();
                    if rows.is_empty() {
                        out::line("Cataly's inbox is empty");
                    }
                    for r in &rows {
                        let at = r
                            .get("queued_ms")
                            .and_then(Value::as_i64)
                            .map_or_else(String::new, crate::jobs::instant_text);
                        let mut state = text(r, "state");
                        if state == "pending" && r.get("wakes") == Some(&Value::Bool(false)) {
                            state = "note".into();
                        }
                        out::line(&format!(
                            "{:>3}  {state:<9} {:<12} {at}  {}",
                            text(r, "index"),
                            text(r, "sender"),
                            text(r, "preview")
                        ));
                    }
                })
            }),
        ["chat", "interrupt"] => simple(hub, method::LEAD_INTERRUPT, json!({}), as_json),
        ["chat", "model"] => match model_arg(&arg(0)) {
            Ok(model) => simple(hub, method::LEAD_MODEL, json!({ "model": model }), as_json),
            Err(e) => Err(e),
        },
        ["chat", "accept-model"] => simple(hub, method::LEAD_ACCEPT_MODEL, json!({}), as_json),
        ["chat", "answer"] => match serde_json::from_str::<Value>(&arg(1)) {
            Ok(answer) => simple(
                hub,
                method::LEAD_ANSWER,
                json!({ "dialog": arg(0), "answer": answer }),
                as_json,
            ),
            Err(e) => Err(Failure::Usage(format!("the answer is not JSON: {e}"))),
        },
        ["chat", "events"] => match parse_after(p.value("--after")) {
            Ok(after) => hub
                .call(method::LEAD_EVENTS, json!({ "after": after }), CALL_TIMEOUT)
                .map_err(Failure::from)
                .and_then(|v| {
                    show(v, as_json, |v: Value| {
                        if v.get("missed") == Some(&Value::Bool(true)) {
                            out::line("(older events were missed)");
                        }
                        for e in v
                            .get("events")
                            .and_then(Value::as_array)
                            .into_iter()
                            .flatten()
                        {
                            out::line(&format!(
                                "{:>5}  {}",
                                e.get(0).map_or_else(String::new, Value::to_string),
                                e.get(1).map_or_else(String::new, Value::to_string)
                            ));
                        }
                    })
                }),
            Err(e) => Err(e),
        },
        _ => return None,
    };
    Some(result)
}

/// Send results: delivered or waiting exit 0; in doubt exits 5 (COORD req. 25).
fn send(p: &Parsed, hub: &mut Client, as_json: bool) -> Result<(), Failure> {
    let params = json!({
        "text": p.args.first(),
        "request_id": p.value("--request-id"),
        "quiet": p.flag("--quiet"),
    });
    let receipt = hub.call(method::LEAD_SEND, params, CALL_TIMEOUT)?;
    let state = text(&receipt, "state");
    if as_json {
        out::json(&receipt);
    } else {
        let line = match state.as_str() {
            "sent" => "sent to Cataly; the transcript entry is not confirmed yet".to_string(),
            "delivered" => "delivered to Cataly".into(),
            "waiting" => "waiting in Cataly's inbox; it goes out when Cataly can read".into(),
            "duplicate" => "an identical message is pending or was delivered".into(),
            other => other.to_string(),
        };
        out::line(&line);
    }
    match state.as_str() {
        "in_doubt" => Err(Failure::Status(
            exit::IN_DOUBT,
            "delivery is uncertain; it will not be sent again, and later messages can continue"
                .into(),
        )),
        "failed" => Err(Failure::Refused(
            "the message could not be delivered".into(),
        )),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn after_and_model_arguments_trim_and_reject_blank_models() {
        assert_eq!(parse_after(Some(" 42 ")).ok(), Some(42));
        assert_eq!(parse_after(None).ok(), Some(0));
        assert!(matches!(parse_after(Some("   ")), Err(Failure::Usage(_))));
        assert_eq!(model_arg("  gpt-5  ").ok(), Some("gpt-5"));
        assert!(matches!(model_arg("   "), Err(Failure::Usage(_))));
    }

    #[test]
    fn view_and_relay_lines_sanitize_control_characters() {
        let view = view_lines(&json!({
            "phase": "idle",
            "reason": "line1\n\x1b[31mfake",
            "waiting": 0,
            "notes": 0,
            "sent": 0,
            "in_doubt": 0,
            "model_check": "ok\r\nforged",
            "startup": ["boot\x1b[2Jline"],
            "session": {
                "session_id": "s1",
                "session_file": "f1\n\x1b[2J",
                "status": "ready",
                "model": "gpt-5",
                "quota_blocked": "limit\nnewline",
                "fallback": {
                    "model": "gpt-4o",
                    "limit": true,
                    "reason": "rate\rlimit\x1b"
                }
            }
        }));
        for line in &view {
            assert!(
                !line.chars().any(char::is_control),
                "control char in {line:?}"
            );
        }

        let relay = relay_lines(
            "discord",
            &json!({
                "healthy": false,
                "health": {
                    "state": "down",
                    "reason": "bad\ntoken\x1b",
                    "bot": "cataly\x1b[31m",
                    "owner": "me",
                    "buttons": true,
                    "followed_threads": 0,
                    "last_error": "boom\r\nline"
                },
                "counts": {
                    "rooms": 1,
                    "held": 1,
                    "queued": 0,
                    "answers_waiting": 0,
                    "owed_open": 0
                },
                "held": [
                    { "room": "r1", "reason": "wait\n\x1b" }
                ]
            }),
        );
        for line in &relay {
            assert!(
                !line.chars().any(char::is_control),
                "control char in {line:?}"
            );
        }
    }
}
