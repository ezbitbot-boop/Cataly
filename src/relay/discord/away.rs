//! The away digest (OJ-20, OJ req. 51): since a start time, per watched room the counts and messages
//! from others and from the owner, then the GitHub events, session status changes and warnings from
//! the event log. Built from records and bot-readable rooms; it posts nothing itself.

use std::fmt::Write as _;
use std::sync::Arc;

use serde_json::Value;

use super::{Rest, Snowflake};
use crate::config::Config;
use crate::store::{EventSummary, Store};

/// Messages listed per room (OJ req. 51a).
const ROOM_MAX: usize = 500;
const PAGE: u8 = 100;
/// Event log records inspected, before filtering into digest sections.
const EVENT_MAX: u32 = 2000;
const TEXT_CUT: usize = 160;
const DISCORD_EPOCH_MS: i64 = 1_420_070_400_000;

/// One digest section: its title and the events it takes.
type Section = (&'static str, fn(&EventSummary) -> bool);

fn session_status(e: &EventSummary) -> bool {
    // Archived chat events still use the lead namespace.
    e.kind.starts_with("chat.") || e.kind.starts_with("lead.") || e.kind.starts_with("session.")
}

fn snowflake_ms(id: &str) -> Option<i64> {
    Snowflake::parse(id).map(|s| (s.seq() >> 22) + DISCORD_EPOCH_MS)
}

fn local(ms: i64) -> String {
    jiff::Timestamp::from_millisecond(ms).map_or_else(
        |_| ms.to_string(),
        |t| {
            t.to_zoned(jiff::tz::TimeZone::system())
                .strftime("%Y-%m-%d %H:%M")
                .to_string()
        },
    )
}

/// One room's messages since `since_ms`, oldest first, at most 500.
async fn room(rest: &Rest, channel: Snowflake, since_ms: i64) -> Result<Vec<Value>, String> {
    let mut found = Vec::new();
    let mut before = None;
    loop {
        let page = rest
            .messages(channel, before, PAGE)
            .await
            .map_err(|e| e.to_string())?;
        let full = page.len() == usize::from(PAGE);
        for m in page {
            let id = m
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            if snowflake_ms(&id).is_some_and(|at| at < since_ms) {
                found.reverse();
                return Ok(found);
            }
            before = Snowflake::parse(&id);
            found.push(m);
            if found.len() >= ROOM_MAX {
                found.reverse();
                return Ok(found);
            }
        }
        if !full || before.is_none() {
            found.reverse();
            return Ok(found);
        }
    }
}

fn message_line(m: &Value) -> String {
    let id = m.get("id").and_then(Value::as_str).unwrap_or_default();
    let author = m.get("author");
    let name = author
        .and_then(|a| {
            a.get("global_name")
                .and_then(Value::as_str)
                .or_else(|| a.get("username").and_then(Value::as_str))
        })
        .unwrap_or("someone");
    let text: String = m
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .chars()
        .take(TEXT_CUT)
        .collect();
    let files: Vec<&str> = m
        .get("attachments")
        .and_then(Value::as_array)
        .map_or_default(|a| {
            a.iter()
                .filter_map(|f| f.get("filename").and_then(Value::as_str))
                .collect()
        });
    let mut line = format!(
        "  {} {}: {}",
        snowflake_ms(id).map_or_default(local),
        name,
        text.replace('\n', " ")
    );
    if !files.is_empty() {
        let _ = write!(line, " [files: {}]", files.join(", "));
    }
    line
}

/// The digest text and its counts (rooms read, events listed).
pub(crate) async fn build(
    store: Store,
    rest: Option<Arc<Rest>>,
    config: &Config,
    since_ms: i64,
) -> (String, usize, Option<usize>) {
    let mut out = format!("[digest] Since {}:\n", local(since_ms));
    let owners = config.discord.owners();
    let mut rooms = 0;
    for channel in &config.discord.channels {
        let Some(rest) = rest.as_deref() else {
            let _ = writeln!(
                out,
                "Room {channel}: could not be read (Discord unavailable)"
            );
            continue;
        };
        match room(rest, *channel, since_ms).await {
            Ok(messages) => {
                rooms += 1;
                let mine = messages
                    .iter()
                    .filter(|m| {
                        m.get("author")
                            .and_then(|a| a.get("id"))
                            .and_then(Value::as_str)
                            .and_then(Snowflake::parse)
                            .is_some_and(|id| owners.contains(&id))
                    })
                    .count();
                let _ = write!(out, "Room {channel}: ");
                if messages.len() == ROOM_MAX {
                    // We stopped paging at the cap, so the full room count is unknown.
                    let _ = write!(out, "showing latest {ROOM_MAX} messages; ");
                }
                let _ = writeln!(
                    out,
                    "{} from others, {mine} from the owner",
                    messages.len() - mine
                );
                for m in &messages {
                    out.push_str(&message_line(m));
                    out.push('\n');
                }
            }
            Err(e) => {
                let _ = writeln!(out, "Room {channel}: could not be read ({e})");
            }
        }
    }
    let events = match store
        .read(move |r| r.event_summaries_since(since_ms, EVENT_MAX + 1))
        .await
    {
        Ok(events) => events,
        Err(e) => {
            let _ = writeln!(out, "Event log: could not be read ({e})");
            return (out, rooms, None);
        }
    };
    // The extra record proves there are more; only the first EVENT_MAX records contribute.
    let partial = events.len() > EVENT_MAX as usize;
    if partial {
        let _ = writeln!(
            out,
            "Event log: showing matches from the first {EVENT_MAX} records; more records exist"
        );
    }
    let mut count = 0;
    let sections: [Section; 3] = [
        ("GitHub", |e| {
            e.kind.starts_with("github.") || e.kind.starts_with("pr.")
        }),
        ("Sessions", session_status),
        ("Warnings and errors", |e| {
            matches!(e.severity.as_str(), "warning" | "error")
                && !e.kind.starts_with("github.")
                && !e.kind.starts_with("pr.")
                && !session_status(e)
        }),
    ];
    for (title, pick) in sections {
        let picked: Vec<&EventSummary> = events
            .iter()
            .take(EVENT_MAX as usize)
            .filter(|e| pick(e))
            .collect();
        let suffix = if partial { " listed" } else { "" };
        let _ = writeln!(out, "{title}: {}{suffix}", picked.len());
        for e in &picked {
            let _ = writeln!(out, "  {} {}", local(e.at_ms), e.text);
        }
        count += picked.len();
    }
    (out, rooms, Some(count))
}

impl<T: crate::host::Runtime> super::intake::Intake<T> {
    /// The owner is back after a long silence: the digest goes to the lead as one urgent event
    /// (OJ req. 50-52, acceptance check 10).
    pub(super) fn digest(self: &Arc<Self>, since_ms: i64) {
        use crate::jobs::event::{Emit, EventKind, Severity};
        let me = Arc::clone(self);
        crate::sys::spawn_detached(async move {
            let config = Config {
                discord: me.settings().clone(),
                ..Config::default()
            };
            let (text, rooms, events) = build(
                me.store.clone(),
                Some(Arc::clone(&me.rest)),
                &config,
                since_ms,
            )
            .await;
            let mut emit = Emit::new(EventKind::Digest, Severity::Info, true, "owner")
                .with("since", crate::jobs::instant_text(since_ms))
                .with("rooms", rooms)
                .with(
                    "events",
                    events.map_or_else(|| "unknown".into(), |n| n.to_string()),
                );
            emit.body = Some(text);
            (me.events)(emit);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::relay::http::tests::canned;
    use crate::store::tests::{event, open_temp};
    use serde_json::json;

    #[tokio::test]
    async fn missing_inputs_are_not_rendered_as_empty_history() {
        let mut config = Config::default();
        let room = Snowflake::parse("100000000000001234").unwrap();
        config.discord.channels.push(room);
        let (store, writer, dir) = crate::store::tests::open_temp("away-inputs");
        let (text, rooms, events) = build(store, None, &config, 0).await;
        assert!(
            text.contains(&format!("Room {room}: could not be read")),
            "{text}"
        );
        assert!(text.contains("GitHub: 0"), "{text}");
        assert_eq!((rooms, events), (0, Some(0)));
        writer.join().unwrap().unwrap();
        let db = dir.join("cataly.db");
        let (store, writer) = Store::open_in_scratch(&dir, &db, &dir.join("backup")).unwrap();
        // An unreadable event log is not an empty one. Do not replace the open, pinned database.
        rusqlite::Connection::open(&db)
            .unwrap()
            .execute_batch("DROP TABLE events")
            .unwrap();
        let (text, _, events) = build(store, None, &config, 0).await;
        assert!(text.contains("Event log: could not be read"), "{text}");
        assert!(!text.contains("GitHub: 0"), "{text}");
        assert_eq!(events, None);
        writer.join().unwrap().unwrap();
    }

    #[tokio::test]
    async fn event_counts_are_partial_only_past_the_record_cap() {
        let (store, _writer, _dir) = open_temp("digest-event-cap");
        let mut outside = event("outside-window", "github.update", &[]);
        outside.at_ms = 0;
        let mut warning = event("warning-kept", "health.low", &[]);
        warning.severity = "warning";
        let mut seed = vec![outside, event("session-kept", "session.done", &[]), warning];
        seed.extend((0..EVENT_MAX - 3).map(|_| event("noise", "stream.line", &[])));
        let mut last = event("last-kept", "github.update", &[]);
        last.at_ms = 2;
        seed.push(last);
        store.append_events(seed).await.unwrap();

        let config = Config::default();
        for partial in [false, true] {
            if partial {
                // The next ID has an earlier timestamp than the last kept row. The bound uses
                // event ID order, not timestamp order, and this matching sentinel stays out.
                store
                    .append_events(vec![event("overflow-sentinel", "github.update", &[])])
                    .await
                    .unwrap();
            }
            let (text, _, count) = build(store.clone(), None, &config, 1).await;
            assert_eq!(count, Some(3), "{text}");
            assert_eq!(
                text.contains("Event log: showing matches from the first 2000 records"),
                partial,
                "{text}"
            );
            let suffix = if partial { " listed" } else { "" };
            for title in ["GitHub", "Sessions", "Warnings and errors"] {
                assert!(text.contains(&format!("{title}: 1{suffix}\n")), "{text}");
            }
            for marker in ["last-kept", "session-kept", "warning-kept"] {
                assert!(text.contains(marker), "{text}");
            }
            for marker in ["outside-window", "overflow-sentinel", "noise"] {
                assert!(!text.contains(marker), "{text}");
            }
        }
    }

    #[tokio::test]
    async fn room_counts_at_the_cap_are_only_for_listed_messages() {
        let (store, _writer, _dir) = open_temp("digest-room-cap");
        let mut config = Config::default();
        let channel = Snowflake::parse("10").unwrap();
        config.discord.channels = vec![channel];
        config.discord.owner = Snowflake::parse("2");

        for (total, heading) in [
            (ROOM_MAX - 1, "250 from others, 249 from the owner"),
            (
                ROOM_MAX,
                "showing latest 500 messages; 250 from others, 250 from the owner",
            ),
            (
                ROOM_MAX + 1,
                "showing latest 500 messages; 250 from others, 250 from the owner",
            ),
        ] {
            let history: Vec<Value> = (1..=total)
                .rev()
                .map(|n| {
                    json!({
                        "id": n.to_string(),
                        "author": { "id": if n % 2 == 0 { "2" } else { "3" } },
                        "content": format!("message-{n}")
                    })
                })
                .collect();
            let mut responses: Vec<String> = history
                .chunks(usize::from(PAGE))
                .map(|page| {
                    let body = serde_json::to_string(page).unwrap();
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    )
                })
                .collect();
            // At the exact bound an empty next page could prove completeness, but the digest
            // deliberately avoids fetching it (and likewise the extra row in the over-bound case).
            if total == ROOM_MAX {
                responses.push(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n[]".into(),
                );
            }
            let (base, seen) = canned(responses).await;
            let rest = Arc::new(Rest::new(base, "t", None).unwrap());
            let (text, rooms, events) =
                build(store.clone(), Some(rest), &config, DISCORD_EPOCH_MS).await;
            assert_eq!((rooms, events), (1, Some(0)));
            assert!(text.contains(&format!("Room {channel}: {heading}\n")));
            let lines: Vec<&str> = text.lines().filter(|line| line.starts_with("  ")).collect();
            assert_eq!(lines.len(), total.min(ROOM_MAX));
            let oldest = total.saturating_sub(ROOM_MAX) + 1;
            assert!(
                lines
                    .first()
                    .unwrap()
                    .ends_with(&format!("message-{oldest}"))
            );
            assert!(lines.last().unwrap().ends_with(&format!("message-{total}")));
            assert_eq!(seen.lock().unwrap().len(), ROOM_MAX / usize::from(PAGE));
        }
    }
}
