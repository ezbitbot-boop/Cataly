//! The Discord room of a run's dialog: the lane's thread or source room, or the room of the lane
//! events that woke the lead. Callers fall back to the home channel when none is known.

use serde_json::Value;

use super::Snowflake;
use crate::host::inbox::LEAD;
use crate::lanes::record::Record;
use crate::store::host::LATEST_PREFIX;
use crate::store::{Reads, Store};

/// A lane's room ([`Record::room`]).
pub(crate) fn of_record(rec: &Record) -> Option<Snowflake> {
    rec.room().and_then(Snowflake::parse)
}

fn lane(r: &Reads, key: &str) -> rusqlite::Result<Option<Snowflake>> {
    Ok(r.lane(key)?
        .and_then(|row| serde_json::from_str::<Record>(&row.record).ok())
        .as_ref()
        .and_then(of_record))
}

/// What one message handed to the lead is about.
enum About {
    /// No event: a hub note or a reminder.
    Note,
    /// A work event about this lane: its `lane` field, else its subject.
    Lane(String),
    /// An event of another kind.
    Other,
}

fn about(r: &Reads, identity: Option<&str>) -> rusqlite::Result<About> {
    let Some(i) = identity else {
        return Ok(About::Note);
    };
    let (kind, key) = if let Some(rest) = i.strip_prefix("event:") {
        let Some(e) = rest
            .trim()
            .parse()
            .ok()
            .map(|id| r.event(id))
            .transpose()?
            .flatten()
        else {
            return Ok(About::Other);
        };
        let field = e
            .fields
            .as_deref()
            .and_then(|f| serde_json::from_str::<Value>(f).ok())
            .and_then(|f| {
                f.get("lane")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            });
        let key = field.unwrap_or_else(|| e.subject.trim().to_string());
        if key.is_empty() {
            return Ok(About::Other);
        }
        (e.kind, key)
    } else if let Some(rest) = i.strip_prefix(LATEST_PREFIX) {
        let Some((kind, subject)) = rest.split_once(':') else {
            return Ok(About::Other);
        };
        let (kind, subject) = (kind.trim(), subject.trim());
        if kind.is_empty() || subject.is_empty() {
            return Ok(About::Other);
        }
        (kind.to_string(), subject.to_string())
    } else {
        return Ok(About::Note);
    };
    Ok(
        if kind == crate::jobs::event::EventKind::HubResumed.name() {
            About::Note
        } else if kind.starts_with("work.") || kind.starts_with("lane.") {
            About::Lane(key)
        } else {
            About::Other
        },
    )
}

fn run(r: &Reads) -> rusqlite::Result<Option<Snowflake>> {
    let mut room = None;
    for row in r.newest_delivery_rows(LEAD)? {
        if row.owner {
            return Ok(None);
        }
        let here = match about(r, row.identity.as_deref())? {
            About::Note => continue,
            About::Lane(key) => lane(r, &key)?,
            About::Other => None,
        };
        match (here, room) {
            (Some(here), None) => room = Some(here),
            (Some(here), Some(was)) if here == was => {}
            _ => return Ok(None),
        }
    }
    Ok(room)
}

/// The room of the lead's run when hub events alone woke it: the newest batch delivered to the
/// lead holds no owner message, and every event in it is about a lane with a room, the same one.
/// Other hub notes in the batch name no room and are passed over; an event of
/// another kind, a lane without a room, or two rooms leave it unknown (`None`).
pub(crate) async fn of_run(store: &Store) -> Option<Snowflake> {
    store.read(run).await.ok().flatten()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::store::NewEvent;
    use crate::store::host::{Admit, DeliveryRow, HostWrite};
    use crate::store::lanes::LaneWrite;
    use crate::store::tests::open_temp;

    async fn seed_lane(store: &Store, key: &str, room: &str) {
        let record = json!({
            "key": key,
            "title": "Fix it",
            "brief": "Do the thing",
            "checks": [{ "kind": "command", "argv": ["true"] }],
            "thread": format!("discord:{room}"),
            "cwd": "/tmp",
            "model": "p/m",
            "thinking": null,
            "origin": null,
            "look_only": false,
            "worktrees": [],
            "state": "running",
            "prev": null,
            "outcome": null,
            "opened_ms": 1,
            "closed_ms": null,
            "run_id": "r1",
            "handle": null,
            "session_id": null,
            "session_file": null,
            "earlier_ids": [],
            "pid": null,
            "start_note": null,
            "held_by": null,
            "hold_reason": null,
            "claim": null,
            "objection": [],
            "intent": null,
            "receipt": [],
            "lost": null,
            "last_block": null,
            "doubt": null,
            "watch": {
                "ceiling": null,
                "dialogs": [],
                "active_noticed": false,
                "thread_post_ms": null
            },
            "spend": null
        })
        .to_string();
        store
            .lanes(LaneWrite::Save {
                key: key.into(),
                state: "running".into(),
                outcome: None,
                thread: Some(format!("discord:{room}")),
                opened_ms: 1,
                closed_ms: None,
                record,
                expect: None,
                note: None,
                owner: None,
            })
            .await
            .unwrap();
    }

    async fn deliver(store: &Store, delivery_id: &str, sent_ms: i64, identity: Option<&str>) {
        store
            .host(HostWrite::AdmitSend {
                admit: Admit {
                    target: LEAD.into(),
                    request_id: None,
                    digest: format!("digest-{delivery_id}"),
                    sender: "hub".into(),
                    text: "wake".into(),
                    urgent: false,
                    owner: false,
                    identity: identity.map(str::to_string),
                },
                delivery: DeliveryRow {
                    id: delivery_id.into(),
                    target: LEAD.into(),
                    handle: "h1".into(),
                    session_id: "s1".into(),
                    session_file: "/f".into(),
                    kind: "wake".into(),
                    text: "[cataly]".into(),
                    state: "sent".into(),
                    resent: false,
                    created_ms: sent_ms,
                    sent_ms,
                    detail: None,
                },
                inbox: Vec::new(),
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn blank_lane_field_falls_back_to_event_subject() {
        let (store, _writer, _dir) = open_temp("discord-rooms-event");
        let room = "123456789012345678";
        seed_lane(&store, "web-1", room).await;
        let events = store
            .append_events(vec![NewEvent {
                at_ms: 10,
                job: "watch".into(),
                subject: "web-1".into(),
                kind: "lane.held",
                severity: "attention",
                text: "held".into(),
                body: None,
                body_path: None,
                fields: Some(r#"{"lane":"   "}"#.into()),
                urgent: false,
                dry: false,
                destinations: vec!["lead".into()],
            }])
            .await
            .unwrap();
        let identity = format!("event:{}", events[0].id);
        deliver(&store, "d1", 10, Some(&identity)).await;

        assert_eq!(of_run(&store).await, Snowflake::parse(room));
    }

    #[tokio::test]
    async fn latest_prefix_trims_subject_and_rejects_blank_subject() {
        let (store, _writer, _dir) = open_temp("discord-rooms-latest");
        let room = "123456789012345678";
        seed_lane(&store, "web-1", room).await;
        deliver(&store, "d1", 10, Some("latest:work.tick: web-1 ")).await;
        assert_eq!(of_run(&store).await, Snowflake::parse(room));

        deliver(&store, "d2", 20, Some("latest:work.tick:   ")).await;
        assert_eq!(of_run(&store).await, None);
        let parsed = store
            .read(|r| about(r, Some("latest:work.tick:   ")))
            .await
            .unwrap();
        assert!(matches!(parsed, About::Other));
    }
}
