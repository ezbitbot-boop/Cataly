use super::*;
use rusqlite::OptionalExtension;

fn delivered(hub: &TestHub, room: &str, id: u64) {
    let db = rusqlite::Connection::open(hub.state().join("cataly.db")).unwrap();
    hub.until(WAIT, || {
        db.query_row(
            "SELECT 1 FROM handoffs WHERE relay='discord' AND room=?1 AND message=?2
             AND target='w-3' AND state='delivered'",
            [room, &id.to_string()],
            |_| Ok(()),
        )
        .optional()
        .unwrap()
    });
}

#[test]
fn thread_owner_requires_a_real_thread_when_the_room_is_listed() {
    for kind in [0, 10, 11, 12] {
        let fake = FakeDiscord::start();
        let mut hub = relay_hub(&fake, &["ask"], "");
        fake.channel(CH, kind, Some("600000000000000155"));
        let cwd = hub.root.join("work");
        let config = std::fs::read_to_string(hub.config_path()).unwrap();
        hub.write_config(&format!(
            "{config}[lanes]\nmodel = \"fake/primary\"\ncwd = \"{}\"\n",
            cwd.display()
        ));
        hub.start();
        ready(&hub);
        let (mut lead, _) = LeadBridge::connect(&hub);
        let (why, error) = lead.tool(&json!({
            "op":"work.open", "key":"w-3", "title":"Work w-3", "brief":"Do the work.",
            "thread":format!("discord:{CH}"), "cwd":cwd,
            "checks":[{"kind":"owner", "text":"inspect the work"}],
        }));
        assert!(!error, "{why}");
        let id = now_id();
        fake.say(FakeDiscord::message(CH, id, OWNER, "close this session"));
        delivered(&hub, CH, id);
        let (why, error) = lead.tool(&json!({
            "op":"work.close", "key":"w-3", "message":format!("discord:{CH}/{id}")
        }));
        if kind == 0 {
            assert!(
                error && why.contains("not a confirmed owner message"),
                "channel: {why}"
            );
        } else {
            assert!(
                !error && why.contains("closed completed"),
                "thread {kind}: {why}"
            );
        }
        assert!(hub.stop().success());
    }
}

#[test]
fn thread_owner_controls_only_the_receiving_work_session() {
    let fake = FakeDiscord::start();
    let room = "800000000000000196";
    let (mut hub, file, id) = lane_thread_to_lead(
        &fake,
        room,
        "lane_threads = \"cataly\"\n",
        &format!(
            "[lead.categories.{DESK_CATEGORY}]\nwork_threads = \"work\"\nanswer_work = \"w-3\"\n"
        ),
        Some(DESK_CATEGORY),
    );
    let text = "Take this paused project off the dashboard";
    fake.say(FakeDiscord::message(CH, id, OWNER, text));
    delivered(&hub, CH, id);
    let mut attachment = FakeDiscord::message(room, id + 1, OWNER, "");
    attachment["attachments"] =
        json!([{"filename":"stop.txt", "url":"https://cdn.example/a", "size":1}]);
    fake.say(attachment);
    delivered(&hub, room, id + 1);
    fake.say(FakeDiscord::message(room, id + 2, OWNER, text));
    delivered(&hub, room, id + 2);
    assert!(std::fs::read_to_string(&file).unwrap().contains(text));
    assert!(!requests(&hub).iter().any(|r| r.contains(text)));
    let (mut lead, _) = LeadBridge::connect(&hub);
    let direct = format!("discord:{room}/{}", id + 2);
    for message in [
        format!("discord:{CH}/{id}"),
        format!("discord:{room}/{}", id + 1),
    ] {
        let (why, error) = lead.tool(&json!({"op":"work.stop","key":"w-3","message":message}));
        assert!(
            error
                && (why.contains("not a confirmed owner message")
                    || why.contains("holds no words")),
            "{why}"
        );
    }
    for op in ["work.stop", "work.close", "work.reopen"] {
        let (why, error) = lead.tool(&json!({"op":op,"key":"w-4","message":direct}));
        assert!(
            error && why.contains("not a confirmed owner message"),
            "{why}"
        );
    }
    for op in ["work.clean", "config.reload"] {
        let (why, error) = lead.tool(&json!({"op":op,"key":"w-3","message":direct}));
        assert!(error && why.contains("not an owner message"), "{why}");
    }
    let stop = json!({"op":"work.stop","key":"w-3","message":direct});
    let (said, error) = lead.tool(&stop);
    assert!(!error && said.contains("closed parked"), "{said}");
    let (said, error) = lead.tool(&stop);
    assert!(error && said.contains("once per owner message"), "{said}");
    assert_eq!(
        hub.json(&["status", "work", "--all", "--json"])[0]["state"],
        "closed"
    );
    assert!(hub.stop().success());
}

#[test]
fn thread_owner_reopens_live_once_and_can_waive_close_checks() {
    let fake = FakeDiscord::start();
    let room = "800000000000000197";
    let (mut hub, _, id) = lane_thread_to_lead(&fake, room, "", "", None);
    let (mut lead, _) = LeadBridge::connect(&hub);
    let record = || {
        let db = rusqlite::Connection::open(hub.state().join("cataly.db")).unwrap();
        let saved: String = db
            .query_row("SELECT record FROM lanes WHERE key='w-3'", [], |r| r.get(0))
            .unwrap();
        serde_json::from_str::<Value>(&saved).unwrap()
    };
    let before = record();
    fake.say(FakeDiscord::message(
        room,
        id,
        OWNER,
        "restart this work session now",
    ));
    delivered(&hub, room, id);
    let reopen = json!({"op":"work.reopen","key":"w-3","message":format!("[discord {room}/{id}]")});
    let (said, error) = lead.tool(&reopen);
    assert!(!error && said.contains("resumed on session"), "{said}");
    let after = record();
    assert_eq!(before["session_id"], after["session_id"]);
    assert_ne!(before["run_id"], after["run_id"]);
    let (said, _) = lead.tool(&reopen);
    assert!(said.contains("once per owner message"), "{said}");
    assert_eq!(record()["run_id"], after["run_id"]);
    fake.say(FakeDiscord::message(
        room,
        id + 1,
        OWNER,
        "close this work session",
    ));
    delivered(&hub, room, id + 1);
    let (said, error) = lead
        .tool(&json!({"op":"lane.close","key":"w-3","message":format!("discord:{room}/{}",id+1)}));
    assert!(!error && said.contains("closed completed"), "{said}");
    assert!(record()["receipt"].to_string().contains("checks waived"));
    assert!(hub.stop().success());
}
