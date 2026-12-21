use std::path::Path;

use serde_json::{Value, json};

use super::{
    BOT, CH, FakeDiscord, OTHER, OWNER, TestHub, WAIT, button, callback, lane_hub, now_id, ready,
};

fn open(hub: &TestHub, fake: &FakeDiscord, work: &Path, key: &str, checks: &Value) -> String {
    let source = now_id();
    let thread = source.to_string();
    fake.put(FakeDiscord::message(CH, source, OWNER, "start work"));
    fake.start_thread(CH, &thread, BOT);
    let params = json!({
        "op": "open", "key": key, "title": key, "brief": "Do the work.", "checks": checks,
        "thread": format!("discord:{thread}"), "cwd": work,
    });
    hub.call("lane", params).unwrap();
    thread
}

fn submit(hub: &TestHub, key: &str, evidence: &str) {
    hub.call(
        "lane",
        json!({ "op": "submit", "key": key, "evidence": evidence }),
    )
    .unwrap();
}

fn contains(message: &Value, needle: &str) -> bool {
    message["content"]
        .as_str()
        .is_some_and(|s| s.contains(needle))
}

fn card(fake: &FakeDiscord, thread: &str, needle: &str) -> Value {
    fake.wait(WAIT, |f| {
        f.bot_messages(thread)
            .into_iter()
            .find(|m| contains(m, needle))
    })
}

/// A review card once its buttons are shown: they are added only after the hub registered the
/// card, so a press on them is never refused as unknown.
fn review_card(fake: &FakeDiscord, thread: &str, needle: &str) -> Value {
    fake.wait(WAIT, |f| {
        f.bot_messages(thread).into_iter().find(|m| {
            contains(m, needle) && m["components"].as_array().is_some_and(|c| !c.is_empty())
        })
    })
}

fn creates(fake: &FakeDiscord, thread: &str, needle: &str) -> usize {
    let path = format!("/channels/{thread}/messages");
    fake.creates()
        .iter()
        .filter(|r| r.path == path && contains(&r.body, needle))
        .count()
}

#[test]
fn command_proof_results_are_posted_in_the_threads_without_owner_actions() {
    let fake = FakeDiscord::start();
    let (mut hub, work) = lane_hub(&fake, &[], "fake/primary");
    let good = open(
        &hub,
        &fake,
        &work,
        "good",
        &json!([{
            "kind": "command", "argv": ["printf", "verified-output"], "pattern": "verified-output"
        }]),
    );
    let bad = open(
        &hub,
        &fake,
        &work,
        "bad",
        &json!([{
            "kind": "command", "argv": ["printf", "mismatched-output"], "pattern": "not matched"
        }]),
    );
    submit(&hub, "good", "");
    submit(&hub, "bad", "");

    for (thread, output, status) in [
        (&good, "verified-output", "끝남"),
        (&bad, "mismatched-output", "진행"),
    ] {
        let posted = fake.wait(WAIT, |f| {
            f.bot_messages(thread)
                .into_iter()
                .find(|m| contains(m, output) && contains(m, status))
        });
        assert!(contains(&posted, status), "{posted}");
        assert_eq!(posted["components"], json!([]), "{posted}");
        assert_eq!(creates(&fake, thread, output), 1);
    }
    assert!(hub.stop().success());
}

fn category_hub(fake: &FakeDiscord) -> (TestHub, impl Fn(&str, &str) -> String) {
    let hub = super::relay_hub(fake, &[], "");
    let work = hub.root.join("work");
    let category = now_id().to_string();
    fake.channel(CH, 0, Some(&category));
    let base = std::fs::read_to_string(hub.config_path()).unwrap();
    let config = move |global: &str, local: &str| {
        let base = base.replace(
            "[lead]\n",
            &format!("[lead]\nlane_threads = \"{global}\"\n"),
        );
        format!(
            "{base}[lead.categories.{category}]\nwork_threads = \"{local}\"\n\
                 [lanes]\nmodel = \"fake/primary\"\ncwd = \"{}\"\n",
            work.display()
        )
    };
    (hub, config)
}

#[test]
fn a_cold_category_failure_keeps_proof_private_until_and_after_recovery() {
    let fake = FakeDiscord::start();
    let (mut hub, config) = category_hub(&fake);
    let work = hub.root.join("work");
    hub.write_config(&config("work", "cataly"));
    hub.start();
    ready(&hub);
    let path = format!("/channels/{CH}");
    fake.fail_reads(&path, 403);
    let pass = open(
        &hub,
        &fake,
        &work,
        "pass",
        &json!([
            { "kind": "command", "argv": ["true"] }
        ]),
    );
    submit(&hub, "pass", "private result");
    hub.until(WAIT, || {
        (lane_status(&hub, "pass")["state"] == "closed").then_some(())
    });
    let review = open(
        &hub,
        &fake,
        &work,
        "review",
        &json!([
            { "kind": "command", "argv": ["printf", "private-output"] },
            { "kind": "owner", "text": "check the image" }
        ]),
    );
    submit(&hub, "review", &"private note ".repeat(200));
    let first = review_card(&fake, &review, "check the image");
    assert!(contains(&first, "통과 command printf"), "{first}");
    assert!(!contains(&first, "private"), "{first}");
    let id = first["id"].as_str().unwrap();
    let finish = button(&first, 0);
    assert!(hub.stop().success());

    // Restart with successful reads and a confirmed absence of a category. The old
    // review stays private, while a fresh submission follows the global work mode.
    fake.allow_reads(&path);
    fake.channel(CH, 0, None);
    hub.start();
    ready(&hub);
    fake.press(OWNER, &review, id, &finish);
    assert_eq!(callback(&fake, 0).body["type"], 6);
    let closed = card(&fake, &review, "끝남");
    assert_eq!(closed["id"], id);
    assert!(!contains(&closed, "private"), "{closed}");
    let fresh = open(
        &hub,
        &fake,
        &work,
        "fresh",
        &json!([
            { "kind": "command", "argv": ["printf", "public-output"] }
        ]),
    );
    submit(&hub, "fresh", "public note");
    let visible = card(&fake, &fresh, "public note");
    assert!(contains(&visible, "public-output"), "{visible}");
    assert!(hub.stop().success());
    assert_eq!(creates(&fake, &pass, "제출 증명"), 0);
    assert_eq!(creates(&fake, &review, "제출 증명"), 1);
    assert_eq!(creates(&fake, &fresh, "제출 증명"), 1);
    for request in fake
        .creates()
        .iter()
        .filter(|r| contains(&r.body, "check the image"))
        .chain(
            fake.calls("PATCH", &format!("/channels/{review}/messages/{id}"))
                .iter(),
        )
    {
        assert!(!contains(&request.body, "private"), "{}", request.body);
        assert_eq!(request.files, Vec::<(String, usize)>::new());
    }
}

#[test]
fn catalys_threads_show_only_owner_checks_even_after_a_mode_change() {
    let fake = FakeDiscord::start();
    let (mut hub, config) = category_hub(&fake);
    let work = hub.root.join("work");
    hub.write_config(&config("work", "cataly"));
    hub.start();
    ready(&hub);
    let mut hidden = Vec::new();
    for (key, program, state) in [("good", "true", "closed"), ("bad", "false", "rejected")] {
        hidden.push(open(
            &hub,
            &fake,
            &work,
            key,
            &json!([{ "kind": "command", "argv": [program] }]),
        ));
        submit(&hub, key, "private note");
        hub.until(WAIT, || {
            (lane_status(&hub, key)["state"] == state).then_some(())
        });
    }
    let thread = open(
        &hub,
        &fake,
        &work,
        "review",
        &json!([
            { "kind": "command", "argv": ["printf", "private-output"] },
            { "kind": "owner", "text": "inspect the image" }
        ]),
    );
    submit(&hub, "review", &"private note ".repeat(200));
    let first = review_card(&fake, &thread, "inspect the image");
    assert!(contains(&first, "통과 command printf"), "{first}");
    assert!(!contains(&first, "private"), "{first}");
    let id = first["id"].as_str().unwrap();
    let path = format!("/channels/{thread}/messages/{id}");
    let db = rusqlite::Connection::open_with_flags(
        hub.state().join("cataly.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    hub.until(WAIT, || {
        let count: i64 = db
            .query_row(
                "SELECT count(*) FROM events WHERE kind = 'work.submitted' \
             AND json_extract(fields, '$.proof') LIKE '%private-output%private note%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        (count == 1).then_some(())
    });
    drop(db);
    assert!(hub.stop().success());

    hub.write_config(&config("cataly", "work"));
    hub.start();
    ready(&hub);
    fake.press(OWNER, &thread, id, &button(&first, 0));
    assert_eq!(callback(&fake, 0).body["type"], 6);
    card(&fake, &thread, "끝남");
    assert_eq!(creates(&fake, &thread, "inspect the image"), 1);
    for request in fake
        .creates()
        .iter()
        .filter(|r| contains(&r.body, "inspect the image"))
        .chain(fake.calls("PATCH", &path).iter())
    {
        assert!(!contains(&request.body, "private"), "{}", request.body);
        assert_eq!(request.files, Vec::<(String, usize)>::new());
    }
    let ordinary = open(
        &hub,
        &fake,
        &work,
        "ordinary",
        &json!([{ "kind": "owner", "text": "review the summary" }]),
    );
    submit(&hub, "ordinary", "ordinary note");
    let full = review_card(&fake, &ordinary, "ordinary note");
    assert!(hub.stop().success());

    // A card that started in work mode also follows the current policy when edited.
    hub.write_config(&config("work", "cataly"));
    hub.start();
    ready(&hub);
    let id = full["id"].as_str().unwrap();
    fake.press(OWNER, &ordinary, id, &button(&full, 0));
    assert_eq!(callback(&fake, 1).body["type"], 6);
    let closed = card(&fake, &ordinary, "끝남");
    assert_eq!(closed["id"], id);
    assert!(!contains(&closed, "ordinary note"), "{closed}");
    assert!(hub.stop().success());
    for room in hidden {
        assert_eq!(creates(&fake, &room, "제출 증명"), 0);
    }
}

#[test]
fn a_cold_lookup_temporarily_hides_a_previously_public_review() {
    let fake = FakeDiscord::start();
    let (mut hub, config) = category_hub(&fake);
    hub.write_config(&config("cataly", "work"));
    hub.start();
    ready(&hub);
    let thread = open(
        &hub,
        &fake,
        &hub.root.join("work"),
        "pending",
        &json!([{ "kind": "owner", "text": "review changes" }]),
    );
    submit(&hub, "pending", "public evidence");
    let first = review_card(&fake, &thread, "public evidence");
    let id = first["id"].as_str().unwrap();
    assert!(hub.stop().success());

    let path = format!("/channels/{CH}");
    fake.fail_reads(&path, 403);
    hub.start();
    // The Gateway can edit the existing review, but the only watched channel is unreadable.
    let intake = hub.until(WAIT, || {
        let s = super::status(&hub);
        (s["health"]["state"] == "connected"
            && s["health"]["caught_up"] == true
            && s["counts"]["queued"] == 0
            && hub.json(&["chat", "status", "--json"])["phase"] == "live")
            .then_some(s)
    });
    assert_eq!(intake["health"]["watched_channels"], 0);
    assert_eq!(intake["healthy"], false);
    let hidden = fake.wait(WAIT, |f| {
        f.bot_messages(&thread).into_iter().find(|m| {
            m["id"] == id && contains(m, "review changes") && !contains(m, "public evidence")
        })
    });
    assert_eq!(button(&hidden, 0), button(&first, 0));
    assert!(hub.stop().success());

    fake.allow_reads(&path);
    hub.start();
    ready(&hub);
    let restored = card(&fake, &thread, "public evidence");
    assert_eq!(restored["id"], id);
    assert_eq!(creates(&fake, &thread, "review changes"), 1);
    assert!(hub.stop().success());
}

#[test]
fn taking_a_pending_proof_redacts_it_even_if_work_takes_the_thread_back() {
    let fake = FakeDiscord::start();
    let (mut hub, config) = category_hub(&fake);
    hub.write_config(&config("cataly", "work"));
    hub.start();
    ready(&hub);
    let thread = open(
        &hub,
        &fake,
        &hub.root.join("work"),
        "handover",
        &json!([
            {"kind": "command", "argv": ["printf", "hidden-output"]},
            {"kind": "owner", "text": "confirm handover"}
        ]),
    );
    submit(&hub, "handover", "hidden-note");
    let public = review_card(&fake, &thread, "hidden-note");
    let id = public["id"].as_str().unwrap();
    assert!(contains(&public, "hidden-output"));
    assert!(hub.stop().success());

    hub.write_config(&config("work", "cataly"));
    hub.start();
    ready(&hub);
    let private = fake.wait(WAIT, |f| {
        f.bot_messages(&thread)
            .into_iter()
            .find(|m| m["id"] == id && contains(m, "confirm handover") && !contains(m, "hidden-"))
    });
    assert!(hub.stop().success());

    hub.write_config(&config("cataly", "work"));
    hub.start();
    ready(&hub);
    fake.press(OWNER, &thread, id, &button(&private, 0));
    assert_eq!(callback(&fake, 0).body["type"], 6);
    let closed = card(&fake, &thread, "끝남");
    assert_eq!(closed["id"], id);
    assert!(!contains(&closed, "hidden-"), "{closed}");
    assert!(hub.stop().success());
}

#[test]
fn the_same_review_buttons_work_only_for_the_owner_after_restart() {
    let fake = FakeDiscord::start();
    let (mut hub, work) = lane_hub(&fake, &[], "fake/primary");
    let review = "check the added summary";
    let thread = open(
        &hub,
        &fake,
        &work,
        "review",
        &json!([{ "kind": "owner", "text": review }]),
    );
    let note = format!("{}end of submitted evidence", "owner note ".repeat(230));
    submit(&hub, "review", &note);
    let first = review_card(&fake, &thread, review);
    let id = first["id"].as_str().unwrap();
    let finish = button(&first, 0);
    assert_eq!(first["components"][0]["components"][0]["label"], "정리");
    assert_eq!(first["components"][0]["components"][1]["label"], "계속");
    let stop = &first["components"][1]["components"][0];
    assert_eq!(stop["label"], "중지");
    assert!(stop["custom_id"].as_str().unwrap().starts_with("ops:stop:"));
    let sent = fake
        .creates()
        .into_iter()
        .find(|r| contains(&r.body, review))
        .unwrap();
    assert!(
        sent.files
            .iter()
            .any(|(name, size)| name == "proof.txt" && *size >= note.len())
    );

    assert!(hub.stop().success());
    hub.start();
    ready(&hub);
    fake.press(OTHER, &thread, id, &finish);
    let refused = callback(&fake, 0);
    assert_eq!(refused.body["type"], 4);
    assert_eq!(refused.body["data"]["flags"], 64);
    assert_eq!(
        card(&fake, &thread, review)["components"],
        first["components"]
    );
    fake.press(OWNER, &thread, id, &finish);
    assert_eq!(callback(&fake, 1).body["type"], 6);
    let settled = fake.wait(WAIT, |f| {
        f.bot_messages(&thread)
            .into_iter()
            .find(|m| m["id"] == id && m["components"] == json!([]) && contains(m, "끝남"))
    });
    assert!(contains(&settled, "끝남"), "{settled}");
    assert!(
        fake.calls("PATCH", &format!("/channels/{thread}/messages/{id}"))
            .iter()
            .any(|r| contains(&r.body, "끝남")
                && r.files
                    .iter()
                    .any(|(name, size)| name == "proof.txt" && *size >= note.len()))
    );
    assert_eq!(creates(&fake, &thread, review), 1);
    fake.press(OWNER, &thread, id, &finish);
    assert_eq!(callback(&fake, 2).body["type"], 4);
    assert!(hub.stop().success());
}

fn close(hub: &TestHub, key: &str) -> Result<Value, String> {
    hub.call("lane", json!({ "op": "close", "key": key }))
}

fn lane_status(hub: &TestHub, key: &str) -> Value {
    hub.call("lane", json!({ "op": "status", "key": key }))
        .unwrap()[0]
        .clone()
}

/// A submitted work session keeps its recorded proof: the lead's close runs no check again (the
/// command below no longer passes once its file is gone) and says the owner's confirmation is
/// pending; the owner's Finish closes it on what was recorded.
#[test]
fn a_close_keeps_the_recorded_proof_and_waits_for_the_owner() {
    let fake = FakeDiscord::start();
    let (mut hub, work) = lane_hub(&fake, &[], "fake/primary");
    std::fs::create_dir_all(&work).unwrap();
    std::fs::write(work.join("pr-open"), "").unwrap();
    let review = "check the release notes";
    let thread = open(
        &hub,
        &fake,
        &work,
        "stale",
        &json!([
            { "kind": "command", "argv": ["test", "-f", "pr-open"] },
            { "kind": "owner", "text": review },
        ]),
    );
    // Before a submission the close runs the checks; only the owner can confirm his item.
    let early = close(&hub, "stale").unwrap_err();
    assert!(
        early.contains(&format!("the owner confirms this work ({review})"))
            && early.contains("submit it"),
        "{early}"
    );
    submit(&hub, "stale", "");
    let first = review_card(&fake, &thread, review);
    assert!(
        contains(&first, &format!("주인님 확인: {review}")),
        "{first}"
    );
    std::fs::remove_file(work.join("pr-open")).unwrap();

    let refused = close(&hub, "stale").unwrap_err();
    assert!(
        refused.contains(&format!("the owner's confirmation is pending ({review})")),
        "{refused}"
    );
    assert!(!refused.contains("fail"), "{refused}");
    assert_eq!(lane_status(&hub, "stale")["state"], "claimed");

    let id = first["id"].as_str().unwrap();
    fake.press(OWNER, &thread, id, &button(&first, 0));
    let closed = hub.until(WAIT, || {
        let s = lane_status(&hub, "stale");
        (s["state"] == "closed").then_some(s)
    });
    assert_eq!(closed["outcome"], "completed");
    let receipt = closed["receipt"].to_string();
    assert!(receipt.contains("pass command"), "{receipt}");
    assert!(hub.stop().success());
}

#[test]
fn continue_without_a_change_request_tells_the_session_to_wait() {
    let fake = FakeDiscord::start();
    let (mut hub, work) = lane_hub(&fake, &[], "fake/primary");
    let review = "inspect the release notes";
    let thread = open(
        &hub,
        &fake,
        &work,
        "wait-for-owner",
        &json!([
            { "kind": "command", "argv": ["true"] },
            { "kind": "owner", "text": review },
        ]),
    );
    submit(&hub, "wait-for-owner", "");
    let pending = review_card(&fake, &thread, review);
    fake.press(
        OWNER,
        &thread,
        pending["id"].as_str().unwrap(),
        &button(&pending, 1),
    );
    assert_eq!(callback(&fake, 0).body["type"], 6);

    let returned = hub.until(WAIT, || {
        let s = lane_status(&hub, "wait-for-owner");
        (s["state"] == "rejected").then_some(s)
    });
    let file = returned["session_file"].as_str().unwrap();
    let session = hub.until(WAIT, || {
        let text = std::fs::read_to_string(file).unwrap();
        text.contains("[proof]").then_some(text)
    });
    assert!(
        session.contains("without requesting a specific change")
            && session.contains(
                "Wait for the owner's instructions before doing more work or submitting again"
            )
            && session.contains("pass command true")
            && !session.contains("[proof] Continue this work before submitting again"),
        "{session}"
    );
    let refused = close(&hub, "wait-for-owner").unwrap_err();
    assert!(
        refused.contains(&format!("the owner confirms this work ({review})")),
        "{refused}"
    );
    assert!(hub.stop().success());
}

#[test]
fn a_review_posted_before_its_ack_is_recovered_without_a_second_create() {
    let fake = FakeDiscord::start();
    let (mut hub, work) = lane_hub(&fake, &[], "fake/primary");
    let review = "inspect the feature brief";
    let thread = open(
        &hub,
        &fake,
        &work,
        "review",
        &json!([{ "kind": "owner", "text": review }]),
    );
    let hold = fake.hold_create(&thread);
    submit(&hub, "review", review);
    // Created, but its buttons wait for the edit after the card is registered.
    let first = card(&fake, &thread, review);
    assert_eq!(first["components"], json!([]), "{first}");
    let id = first["id"].as_str().unwrap();
    hub.crash();
    drop(hold);

    hub.start();
    ready(&hub);
    let edit_path = format!("/channels/{thread}/messages/{id}");
    fake.wait(WAIT, |f| {
        f.calls("PATCH", &edit_path)
            .into_iter()
            .find(|r| contains(&r.body, review))
    });
    let db = rusqlite::Connection::open_with_flags(
        hub.state().join("cataly.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    hub.until(WAIT, || {
        let receipt: Option<String> = db.query_row(
            "SELECT json_extract(record, '$.submissions[#-1].receipt.message') FROM lanes WHERE key = 'review'",
            [], |r| r.get(0),
        ).unwrap();
        (receipt.as_deref() == Some(id)).then_some(())
    });
    assert_eq!(creates(&fake, &thread, review), 1);
    let recovered = review_card(&fake, &thread, review);
    assert_eq!(recovered["id"], id);
    fake.press(OWNER, &thread, id, &button(&recovered, 1));
    assert_eq!(callback(&fake, 0).body["type"], 6);
    let continued = fake.wait(WAIT, |f| {
        f.bot_messages(&thread)
            .into_iter()
            .find(|m| m["id"] == id && m["components"] == json!([]))
    });
    assert!(contains(&continued, "진행"), "{continued}");
    assert_eq!(creates(&fake, &thread, review), 1);
    assert!(hub.stop().success());
}
