//! A category's messages a work session answers (`answer_work`) across hub restarts: a message the
//! stopped process never took in is sent again and answered in its own room, and messages are told
//! apart by their Discord IDs, not by their words.

use super::*;

/// A second watched channel, in the category of `CH`.
const CH2: &str = "600000000000000002";

/// Part of every hand-off of a category's message to its work session, and of no other prompt.
const HANDED: &str = "a room your category hands you";

/// The words two different messages share.
const BODY: &str = "SAME_BODY what did the run show";

/// Has work session `w-3` run a turn started by `work.send` whose answer is `marker`, and waits
/// until it is posted in one of `rooms`. The work session's thread gets its turns' words in turn
/// order, so words of an earlier turn wrongly sent there are there once these are.
fn local_turn(hub: &TestHub, fake: &FakeDiscord, rooms: &[&str], marker: &str) {
    hub.fixture("omp", "lane-answer.json", Some(&json!(marker).to_string()));
    hub.call(
        "lane",
        json!({ "op": "send", "key": "w-3", "text": "an unrelated request" }),
    )
    .unwrap();
    fake.wait(WAIT, |f| {
        rooms
            .iter()
            .any(|room| !posts_with(f, room, marker).is_empty())
            .then_some(())
    });
    desk_idle(hub);
}

/// The messages the bot's posts in `room` that carry `marker` reply to, in posting order.
fn replies_to(fake: &FakeDiscord, room: &str, marker: &str) -> Vec<String> {
    fake.bot_messages(room)
        .into_iter()
        .filter(|m| m["content"].as_str().is_some_and(|c| c.contains(marker)))
        .map(|m| {
            m["message_reference"]["message_id"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

fn watch_both(hub: &mut TestHub, fake: &FakeDiscord) {
    fake.channel(CH2, 0, Some(DESK_CATEGORY));
    assert!(hub.stop().success());
    let config = std::fs::read_to_string(hub.config_path()).unwrap();
    let with_two = config.replace(
        &format!("channels = [\"{CH}\"]"),
        &format!("channels = [\"{CH}\", \"{CH2}\"]"),
    );
    assert_ne!(config, with_two);
    hub.write_config(&with_two);
    hub.start();
    ready(hub);
    desk_idle(hub);
}

fn desk_working(hub: &TestHub) {
    hub.until(WAIT, || {
        let lanes = hub.json(&["status", "work", "--all", "--json"]);
        (lanes[0]["agent"] == "working").then_some(())
    });
}

pub(super) fn set_desk(hub: &TestHub, key: Option<&str>) {
    let config = std::fs::read_to_string(hub.config_path()).unwrap();
    let old = "answer_work = \"w-3\"";
    assert!(config.contains(old));
    let new = key.map_or_else(String::new, |k| format!("answer_work = \"{k}\""));
    hub.write_config(&config.replace(old, &new));
}

/// Hold the answer across a real reload. Even with two live work sessions, the old request
/// belongs to the first one and only the next request follows the new setting.
#[test]
fn a_reload_changes_only_the_next_category_handoff() {
    for next in [None, Some("w-4"), Some("w-3")] {
        let fake = FakeDiscord::start();
        let thread = "800000000000000304";
        let other = "800000000000000305";
        let (mut hub, file, first) = desk_hub(&fake, thread);
        desk_idle(&hub);
        fake.put(FakeDiscord::message(
            CH,
            other.parse().unwrap(),
            OWNER,
            "second",
        ));
        fake.start_thread(CH, other, BOT);
        hub.call(
            "lane",
            json!({"op":"open", "key":"w-4", "title":"Second desk", "request":"Take questions.",
                "checks":[{"kind":"command","argv":["true"]}], "cwd":hub.root.join("work"),
                "thread":format!("discord:{other}")}),
        )
        .unwrap();
        let lanes = hub.json(&["status", "work", "--all", "--json"]);
        let second = lanes
            .as_array()
            .unwrap()
            .iter()
            .find(|l| l["key"] == "w-4")
            .unwrap();
        let other_file = second["session_file"].as_str().unwrap();
        in_file(&hub, other_file, "\"assistant\"");

        hub.fixture("omp", "hold", Some("BEFORE_RELOAD"));
        hub.fixture("omp", "hold-busy", Some(""));
        hub.fixture("omp", "lane-answer.json", Some("\"FIRST_REPLY\""));
        fake.say(FakeDiscord::message(CH, first, OWNER, "BEFORE_RELOAD"));
        in_file(&hub, &file, "BEFORE_RELOAD");
        desk_working(&hub);
        set_desk(&hub, next);
        assert!(hub.cli(&["config", "reload"]).status.success());
        hub.fixture("omp", "release", Some(""));
        fake.wait(WAIT, |f| {
            [CH, thread, other]
                .iter()
                .find_map(|room| posts_with(f, room, "FIRST_REPLY").pop())
        });
        assert_eq!(
            replies_to(&fake, CH, "FIRST_REPLY"),
            [first.to_string()],
            "{next:?}"
        );
        desk_idle(&hub);

        hub.fixture("omp", "lane-answer.json", Some("\"NEXT_REPLY\""));
        let id = now_id();
        fake.say(FakeDiscord::message(CH, id, OWNER, "AFTER_RELOAD"));
        let reply = if next.is_some() {
            "NEXT_REPLY"
        } else {
            "lead answer"
        };
        fake.wait(WAIT, |f| posts_with(f, CH, reply).pop());
        assert_eq!(replies_to(&fake, CH, reply), [id.to_string()]);
        for (who, path) in [
            (Some("w-3"), PathBuf::from(&file)),
            (Some("w-4"), PathBuf::from(other_file)),
            (None, session_file(&hub)),
        ] {
            let inputs = requests_in(&path);
            assert_eq!(
                inputs.iter().any(|t| t.contains("BEFORE_RELOAD")),
                who == Some("w-3")
            );
            assert_eq!(
                inputs.iter().any(|t| t.contains("AFTER_RELOAD")),
                who == next
            );
        }
        local_turn(&hub, &fake, &[thread], "BACK_IN_THREAD");
        assert!(hub.stop().success());
        for room in [thread, other] {
            assert_eq!(posts_with(&fake, room, "FIRST_REPLY"), Vec::<String>::new());
            assert_eq!(posts_with(&fake, room, reply), Vec::<String>::new());
        }
        assert_eq!(replies_to(&fake, CH, "FIRST_REPLY"), [first.to_string()]);
        assert_eq!(
            posts_with(&fake, CH, "BACK_IN_THREAD"),
            Vec::<String>::new()
        );
    }
}

/// A stop between recording the hand-off and admitting it to the inbox leaves a queued
/// message with a target but no receipt. A new setting must not redirect the retry.
#[test]
fn a_restart_before_the_inbox_receipt_keeps_the_original_desk() {
    let fake = FakeDiscord::start();
    let thread = "800000000000000306";
    let (mut hub, file, first) = desk_hub(&fake, thread);
    desk_idle(&hub);
    fake.say(FakeDiscord::message(CH, first, OWNER, BODY));
    fake.wait(WAIT, |f| posts_with(f, CH, "lane words").pop());
    hub.until(WAIT, || {
        (answer_state(&hub, &first.to_string()) == "posted").then_some(())
    });
    assert!(hub.stop().success());

    // Same body, different message: use the digest of the real hand-off above.
    let id = now_id();
    let pending = FakeDiscord::message(CH, id, OWNER, BODY);
    let raw = pending.to_string();
    fake.put(pending);
    let db = rusqlite::Connection::open(hub.state().join("cataly.db")).unwrap();
    db.execute(
        "INSERT INTO arrival_queue (relay, room, message, seq, position_at, raw, bytes, created_ms)
         VALUES ('discord', ?1, ?2, ?2, ?3, ?4, length(?4), unixepoch() * 1000)",
        rusqlite::params![CH, id.to_string(), first.to_string(), raw],
    )
    .unwrap();
    assert_eq!(
        db.execute(
            "INSERT INTO handoffs (relay, room, message, seq, target, request_id, digest, state,
             answer, created_ms, updated_ms) SELECT relay, room, ?1, ?1, target, ?2, digest,
             'handed', 'waiting', created_ms, updated_ms FROM handoffs
             WHERE relay = 'discord' AND room = ?3 AND message = ?4",
            rusqlite::params![
                id.to_string(),
                format!("discord:{CH}:{id}"),
                CH,
                first.to_string()
            ],
        )
        .unwrap(),
        1
    );
    drop(db);
    set_desk(&hub, None);
    hub.fixture("omp", "lane-answer.json", Some("\"RESUMED_REPLY\""));
    hub.start();
    ready(&hub);
    let tag = format!("[discord {CH}/{id}]");
    hub.until(WAIT, || (queued(&hub, id) == 0).then_some(()));
    assert!(!requests(&hub).iter().any(|r| r.contains(&tag)));
    assert_eq!(
        requests_in(file.as_ref())
            .iter()
            .filter(|r| r.contains(&tag))
            .count(),
        1
    );
    fake.wait(WAIT, |f| posts_with(f, CH, "RESUMED_REPLY").pop());
    assert!(hub.stop().success());
    assert_eq!(replies_to(&fake, CH, "RESUMED_REPLY"), [id.to_string()]);
    assert_eq!(
        posts_with(&fake, thread, "RESUMED_REPLY"),
        Vec::<String>::new()
    );
}

/// Only the answer to the category request goes back to its room. Once that turn ends, OMP's
/// background results belong to the work thread, including after the same session resumes.
#[test]
fn a_work_sessions_background_results_go_to_its_thread_after_a_category_reply() {
    for (source, results, restart) in [
        ("kickoff", &["BG_KICKOFF"][..], false),
        ("work.send", &["BG_LOCAL"][..], false),
        ("category", &["BG_CATEGORY"][..], false),
        ("category", &["BG_AFTER_CATEGORY"][..], false),
        (
            "category",
            &["BG_CATEGORY_ONE", "BG_CATEGORY_TWO"][..],
            false,
        ),
        (
            "category",
            &["BG_CATEGORY_ONE", "BG_CATEGORY_TWO"][..],
            true,
        ),
    ] {
        let fake = FakeDiscord::start();
        let thread = "800000000000000301";
        let (mut hub, file, asked) = desk_hub(&fake, thread);
        desk_idle(&hub);
        match source {
            "category" => {
                hub.fixture(
                    "omp",
                    "lane-answer.json",
                    Some(&json!("DESK_FIRST").to_string()),
                );
                fake.say(FakeDiscord::message(CH, asked, OWNER, "start the backup"));
                fake.wait(WAIT, |f| posts_with(f, CH, "DESK_FIRST").pop());
                desk_idle(&hub);
                assert_eq!(replies_to(&fake, CH, "DESK_FIRST"), [asked.to_string()]);
            }
            "work.send" => local_turn(&hub, &fake, &[thread], "WS_FIRST"),
            _ => {}
        }

        let key = hub.json(&["status", "work", "--all", "--json"])[0]["session_id"]
            .as_str()
            .unwrap()
            .to_owned();
        for (index, &result) in results.iter().enumerate() {
            if restart && index == 1 {
                assert!(hub.stop().success());
                hub.start();
                ready(&hub);
                desk_idle(&hub);
            }
            hub.fixture(
                "omp",
                &format!("background-{key}"),
                Some(&json!(result).to_string()),
            );
            in_file(&hub, &file, result);
            fake.wait(WAIT, |f| {
                f.bot_messages(thread)
                    .into_iter()
                    .find(|m| m["content"] == result)
            });
            desk_idle(&hub);
        }
        assert!(hub.stop().success());
        for &result in results {
            assert_eq!(posts_with(&fake, CH, result), Vec::<String>::new());
            assert_eq!(
                posts_with(&fake, thread, result),
                [result],
                "{source}, restart={restart}"
            );
        }
        assert_eq!(
            posts_with(&fake, thread, "DESK_FIRST"),
            Vec::<String>::new()
        );
    }
}

/// An untagged lead steer doesn't take the category's reply or make a duplicate in the work thread.
#[test]
fn a_category_answer_with_a_work_send_steer_is_only_posted_to_its_request() {
    let fake = FakeDiscord::start();
    let thread = "800000000000000303";
    let (mut hub, file, asked) = desk_hub(&fake, thread);
    desk_idle(&hub);
    hub.fixture(
        "omp",
        "lane-answer.json",
        Some(&json!("ONE_RESPONSE").to_string()),
    );
    hub.fixture("omp", "hold", Some("DESK_HOLD"));
    hub.fixture("omp", "hold-busy", Some(""));
    fake.say(FakeDiscord::message(CH, asked, OWNER, "DESK_HOLD question"));
    in_file(&hub, &file, "DESK_HOLD");
    desk_working(&hub);
    let detail = "Please include one more detail please";
    hub.call(
        "lane",
        json!({"op": "send", "key": "w-3", "text": detail,
        "steer": true, "id": "review-steer"}),
    )
    .unwrap();
    in_file(&hub, &file, detail);
    hub.fixture("omp", "release", Some(""));
    fake.wait(WAIT, |f| posts_with(f, CH, "ONE_RESPONSE").pop());
    desk_idle(&hub);
    local_turn(&hub, &fake, &[thread], "AFTER_MIXED_TURN");
    assert!(hub.stop().success());
    assert_eq!(replies_to(&fake, CH, "ONE_RESPONSE"), [asked.to_string()]);
    assert_eq!(
        posts_with(&fake, thread, "ONE_RESPONSE"),
        Vec::<String>::new()
    );
}

/// A steer that enters a running turn is answered as before: the final message replies to the
/// last request, not twice or against a boundary that doesn't exist.
#[test]
fn a_running_category_steer_joins_the_turn_and_takes_its_reply() {
    let fake = FakeDiscord::start();
    let thread = "800000000000000207";
    let (mut hub, file, first) = desk_hub(&fake, thread);
    desk_idle(&hub);
    for (name, text) in [("hold", "JOIN_FIRST"), ("hold-busy", "")] {
        hub.fixture("omp", name, Some(text));
    }
    hub.fixture(
        "omp",
        "lane-answer.json",
        Some(&json!("JOIN_RESULT").to_string()),
    );
    fake.say(FakeDiscord::message(CH, first, OWNER, "JOIN_FIRST"));
    in_file(&hub, &file, "JOIN_FIRST");
    desk_working(&hub);
    let second = now_id();
    fake.say(FakeDiscord::message(CH, second, OWNER, "JOIN_SECOND"));
    in_file(&hub, &file, "JOIN_SECOND");
    hub.fixture("omp", "release", Some(""));
    fake.wait(WAIT, |f| posts_with(f, CH, "JOIN_RESULT").pop());
    assert!(hub.stop().success());
    assert_eq!(replies_to(&fake, CH, "JOIN_RESULT"), [second.to_string()]);
    assert_eq!(
        posts_with(&fake, thread, "JOIN_RESULT"),
        Vec::<String>::new()
    );
}

/// A lead's running steer has the same joining semantics as before.
#[test]
fn a_running_lead_steer_takes_the_reply_without_a_restart() {
    let fake = FakeDiscord::start();
    let mut hub = relay_hub(&fake, &[], "");
    hub.fixture("omp", "hold", Some("LEAD_JOIN_FIRST"));
    hub.fixture("omp", "hold-busy", Some(""));
    hub.fixture(
        "omp",
        "answer.json",
        Some(&json!("LEAD_JOIN_RESULT").to_string()),
    );
    hub.start();
    ready(&hub);
    let file = session_file(&hub);
    let first = now_id();
    fake.say(FakeDiscord::message(CH, first, OWNER, "LEAD_JOIN_FIRST"));
    in_file(&hub, file.to_str().unwrap(), "LEAD_JOIN_FIRST");
    hub.until(WAIT, || {
        let lead = hub.json(&["chat", "status", "--json"]);
        (lead["session"]["status"] == "working").then_some(())
    });
    let second = now_id();
    fake.say(FakeDiscord::message(CH, second, OWNER, "LEAD_JOIN_SECOND"));
    in_file(&hub, file.to_str().unwrap(), "LEAD_JOIN_SECOND");
    hub.fixture("omp", "release", Some(""));
    fake.wait(WAIT, |f| posts_with(f, CH, "LEAD_JOIN_RESULT").pop());
    assert!(hub.stop().success());
    assert_eq!(
        replies_to(&fake, CH, "LEAD_JOIN_RESULT"),
        [second.to_string()]
    );
    assert_eq!(answer_state(&hub, &first.to_string()), "posted");
}

/// A resume must not join the lead's earlier open request to a later, unrelated turn.
#[test]
fn a_restarted_lead_does_not_answer_an_old_request_with_its_next_turn() {
    let fake = FakeDiscord::start();
    let mut hub = relay_hub(&fake, &[], "");
    hub.fixture("omp", "hold", Some("LEAD_CUT_FIRST"));
    hub.fixture("omp", "hold-busy", Some(""));
    hub.start();
    ready(&hub);
    let file = session_file(&hub);
    let first = now_id();
    fake.say(FakeDiscord::message(CH, first, OWNER, "LEAD_CUT_FIRST"));
    in_file(&hub, file.to_str().unwrap(), "LEAD_CUT_FIRST");
    assert!(hub.stop().success());
    for name in ["hold", "hold-busy", "busy"] {
        hub.fixture("omp", name, None);
    }
    hub.fixture(
        "omp",
        "answer.json",
        Some(&json!("LEAD_LOCAL_RESULT").to_string()),
    );
    hub.start();
    ready(&hub);
    assert!(
        hub.cli(&["chat", "send", "a local request"])
            .status
            .success()
    );
    in_file(&hub, file.to_str().unwrap(), "LEAD_LOCAL_RESULT");
    hub.until(WAIT, || {
        (answer_state(&hub, &first.to_string()) == "abandoned").then_some(())
    });
    assert!(hub.stop().success());
    assert_eq!(
        posts_with(&fake, CH, "LEAD_LOCAL_RESULT"),
        Vec::<String>::new()
    );
}

/// A terminal abort's recorded journal boundary survives a hub crash.
#[test]
fn a_work_abort_boundary_survives_the_hub_crashing() {
    let fake = FakeDiscord::start();
    let thread = "800000000000000208";
    let (mut hub, file, first) = desk_hub(&fake, thread);
    desk_idle(&hub);
    hub.fixture("omp", "hold", Some("ABORT_BOUNDARY"));
    hub.fixture("omp", "abort-entry", Some(""));
    fake.say(FakeDiscord::message(CH, first, OWNER, "ABORT_BOUNDARY"));
    in_file(&hub, &file, "ABORT_BOUNDARY");
    let interrupted = hub.cli(&["work", "interrupt", "w-3"]);
    assert!(interrupted.status.success(), "{interrupted:?}");
    let db_path = hub.state().join("cataly.db");
    let boundary = || -> Option<String> {
        let db = rusqlite::Connection::open_with_flags(
            &db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        db.query_row(
            "SELECT value FROM meta WHERE key = ?1",
            [format!("turn_ends:{file}")],
            |r| r.get::<_, String>(0),
        )
        .ok()
        .filter(|s| s.contains("ended_without_answer"))
    };
    let recorded = hub.until(WAIT, boundary);
    hub.crash();
    assert_eq!(boundary(), Some(recorded));
    for name in ["hold", "abort-entry", "busy"] {
        hub.fixture("omp", name, None);
    }
    hub.start();
    desk_idle(&hub);
    local_turn(&hub, &fake, &[thread], "AFTER_ABORT");
    assert!(hub.stop().success());
    assert_eq!(posts_with(&fake, CH, "AFTER_ABORT"), Vec::<String>::new());
    assert_eq!(posts_with(&fake, thread, "AFTER_ABORT").len(), 1);
}

/// A hub that died after recording the pre-spawn boundary leaves one boundary, not a new one,
/// when the same saved journal is resumed again.
#[test]
fn retrying_a_recorded_process_start_preserves_its_single_boundary() {
    let fake = FakeDiscord::start();
    let thread = "800000000000000209";
    let (mut hub, file, _) = desk_hub(&fake, thread);
    desk_idle(&hub);
    assert!(hub.stop().success());
    let journal = std::fs::read_to_string(&file).unwrap();
    let entry = journal
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .rfind(|e| e["type"] == "message")
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let key = format!("process_starts:{file}");
    let retained = json!([entry]).to_string();
    // The state left between committing the boundary and spawning the new process.
    let db_path = hub.state().join("cataly.db");
    let db = rusqlite::Connection::open(&db_path).unwrap();
    db.execute(
        "INSERT INTO meta (key, value) VALUES (?1, ?2)",
        [&key, &retained],
    )
    .unwrap();
    drop(db);
    hub.start();
    desk_idle(&hub);
    hub.fixture(
        "omp",
        "lane-answer.json",
        Some(&json!("AFTER_START_RETRY").to_string()),
    );
    let id = now_id();
    fake.say(FakeDiscord::message(CH, id, OWNER, "after restart"));
    fake.wait(WAIT, |f| posts_with(f, CH, "AFTER_START_RETRY").pop());
    assert!(hub.stop().success());
    let db =
        rusqlite::Connection::open_with_flags(db_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let row: String = db
        .query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0))
        .unwrap();
    assert_eq!(row, retained);
    assert_eq!(replies_to(&fake, CH, "AFTER_START_RETRY"), [id.to_string()]);
}

/// A message handed to the busy work session as a steer, still in OMP's queue when the hub died
/// (the held turn reached no tool boundary), never got into the session file: after the restart
/// the hub sends it again, and the turn that takes it in answers it once, as its reply in its own
/// room; not in the room of the message whose turn the stop cut, nor in the work session's thread.
/// That message, which the stopped process took in, is not sent again, and a later `work.send`
/// turn answers in the thread only.
#[test]
fn a_steer_the_stop_left_queued_is_sent_again_and_answered_in_its_room() {
    let fake = FakeDiscord::start();
    let source = "800000000000000204";
    let (mut hub, file, _) = desk_hub(&fake, source);
    watch_both(&mut hub, &fake);
    for (name, text) in [("hold", "A_HOLD"), ("hold-busy", ""), ("no-boundary", "")] {
        hub.fixture("omp", name, Some(text));
    }
    hub.fixture(
        "omp",
        "lane-answer.json",
        Some(&json!("OLD_TURN").to_string()),
    );
    let first = now_id();
    fake.say(FakeDiscord::message(CH, first, OWNER, "A_HOLD"));
    in_file(&hub, &file, "A_HOLD");
    desk_working(&hub);
    // The RPC log precedes queue admission. Crash only after the fake has actually
    // queued the steer for this work session, not mid-command.
    let lanes = hub.json(&["status", "work", "--all", "--json"]);
    let session = lanes[0]["session_id"].as_str().unwrap();
    let steer = hub
        .root
        .join(format!("bin/omp-data/steer-{session}.000001"));
    let queued = now_id();
    fake.say(FakeDiscord::message(CH2, queued, OWNER, "B_QUEUE"));
    hub.until(WAIT, || {
        let held = std::fs::read_to_string(&steer).ok()?;
        (held.contains("B_QUEUE") && held.contains(HANDED)).then_some(())
    });
    assert_eq!(
        prompts_with(&hub, &["B_QUEUE", HANDED, "\"type\":\"steer\""]),
        1
    );
    hub.crash();
    assert!(
        !std::fs::read_to_string(&file).unwrap().contains("B_QUEUE"),
        "the stopped process never took the steer in"
    );
    // Killing the hub does not join the held turn's polling child. Never give that
    // child a boundary at which it could append the old steer during recovery.
    for name in ["busy", "hold", "hold-busy"] {
        hub.fixture("omp", name, None);
    }
    hub.fixture(
        "omp",
        "lane-answer.json",
        Some(&json!("RESENT_ANSWER").to_string()),
    );
    hub.start();
    fake.wait(WAIT, |f| posts_with(f, CH2, "RESENT_ANSWER").pop());
    local_turn(&hub, &fake, &[source, CH, CH2], "LATER_TURN");
    assert_eq!(
        prompts_with(&hub, &["B_QUEUE", HANDED]),
        2,
        "the steer, then its one resend"
    );
    assert_eq!(
        prompts_with(&hub, &["A_HOLD", HANDED]),
        1,
        "the message the stopped process took in is not sent again"
    );
    assert_eq!(
        replies_to(&fake, CH2, "RESENT_ANSWER"),
        [queued.to_string()]
    );
    for room in [CH, source] {
        assert!(
            posts_with(&fake, room, "RESENT_ANSWER").is_empty(),
            "not in {room}: {:?}",
            fake.bot_messages(room)
        );
    }
    assert_eq!(posts_with(&fake, source, "LATER_TURN").len(), 1);
    for room in [CH, CH2] {
        assert!(
            posts_with(&fake, room, "LATER_TURN").is_empty(),
            "not in {room}: {:?}",
            fake.bot_messages(room)
        );
    }
    for room in [CH, CH2, source] {
        assert!(posts_with(&fake, room, "OLD_TURN").is_empty(), "{room}");
    }
    assert!(hub.stop().success());
    assert_eq!(answer_state(&hub, &first.to_string()), "abandoned");
    assert_eq!(answer_state(&hub, &queued.to_string()), "posted");
    let taken = requests_in(file.as_ref());
    for (room, message) in [(CH, first), (CH2, queued)] {
        let tag = format!("[discord {room}/{message}]");
        assert_eq!(
            taken.iter().filter(|r| r.contains(&tag)).count(),
            1,
            "{tag}"
        );
    }
}

/// While a post is stuck the work session can take new requests. Its answers must stay with
/// their own requests, not with whichever room's post became unstuck first.
#[test]
fn a_category_answer_backlog_keeps_each_room_and_request() {
    let fake = FakeDiscord::start();
    let thread = "800000000000000206";
    let (mut hub, file, _) = desk_hub(&fake, thread);
    watch_both(&mut hub, &fake);
    let route = format!("/channels/{CH}/messages");
    fake.script_in(CH, &[400; 32]);
    let mut asked = Vec::new();
    for (input, room, answer) in [
        ("a first question", CH, "BACKLOG_FIRST"),
        ("a second question", CH2, "BACKLOG_SECOND"),
        ("a third question", CH, "BACKLOG_THIRD"),
    ] {
        hub.fixture("omp", "lane-answer.json", Some(&json!(answer).to_string()));
        let id = now_id();
        asked.push((room, answer, id));
        fake.say(FakeDiscord::message(room, id, OWNER, input));
        in_file(&hub, &file, answer);
        desk_idle(&hub);
    }
    fake.wait(WAIT, |f| {
        (!f.calls("POST", &route).is_empty()).then_some(())
    });
    assert_eq!(fake.bot_messages(CH), Vec::<Value>::new());
    assert_eq!(fake.bot_messages(CH2), Vec::<Value>::new());
    fake.unscript_in(CH);
    for &(room, marker, _) in &asked {
        fake.wait(WAIT, |f| posts_with(f, room, marker).pop());
    }
    assert!(hub.stop().success());
    for (room, marker, id) in asked {
        assert_eq!(replies_to(&fake, room, marker), [id.to_string()]);
        for other in [CH, CH2, thread].into_iter().filter(|p| *p != room) {
            assert!(
                posts_with(&fake, other, marker).is_empty(),
                "{other}: {marker}"
            );
        }
    }
}

/// Two messages with the same words are two requests, told apart by their Discord IDs: each is
/// taken in once and answered once, as the reply to itself, with the words of the turn that took
/// it in, the earlier one before a hub restart and the later one after it. Neither answer reaches
/// the work session's thread.
#[test]
fn the_same_words_under_two_message_ids_are_answered_once_each() {
    let fake = FakeDiscord::start();
    let source = "800000000000000205";
    let (mut hub, file, first) = desk_hub(&fake, source);
    hub.fixture(
        "omp",
        "lane-answer.json",
        Some(&json!("FIRST_REPLY").to_string()),
    );
    fake.say(FakeDiscord::message(CH, first, OWNER, BODY));
    fake.wait(WAIT, |f| posts_with(f, CH, "FIRST_REPLY").pop());
    desk_idle(&hub);
    assert!(hub.stop().success());
    hub.fixture(
        "omp",
        "lane-answer.json",
        Some(&json!("SECOND_REPLY").to_string()),
    );
    hub.start();
    desk_idle(&hub);
    let second = now_id();
    fake.say(FakeDiscord::message(CH, second, OWNER, BODY));
    fake.wait(WAIT, |f| posts_with(f, CH, "SECOND_REPLY").pop());
    local_turn(&hub, &fake, &[source, CH], "LATER_TURN");
    let taken = std::fs::read_to_string(&file)
        .unwrap()
        .lines()
        .filter(|l| l.contains(BODY))
        .count();
    assert_eq!(taken, 2, "each message is taken in once");
    for id in [first, second] {
        assert_eq!(
            prompts_with(&hub, &[&format!("{CH}/{id}]"), HANDED]),
            1,
            "{id} is handed once"
        );
    }
    assert_eq!(replies_to(&fake, CH, "FIRST_REPLY"), [first.to_string()]);
    assert_eq!(replies_to(&fake, CH, "SECOND_REPLY"), [second.to_string()]);
    for marker in ["FIRST_REPLY", "SECOND_REPLY"] {
        assert!(
            posts_with(&fake, source, marker).is_empty(),
            "{marker} not in the thread"
        );
    }
    assert_eq!(posts_with(&fake, CH, "LATER_TURN"), Vec::<String>::new());
    assert!(hub.stop().success());
}
