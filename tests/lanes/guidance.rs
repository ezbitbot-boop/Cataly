//! `guidance.review` and `guidance.apply`: the owner's guidance files change only on his word, only
//! as reviewed, and never lose their original.

use super::*;

const MINE: &str = "Answer in Korean.\nUse the old script until May.\nNever spend money.\n";
const MORE: &str = "Answer in Korean.\nKeep reports short.\n";
/// Words of the files and edits, which no refusal, result or stored event may repeat.
const TEXT: [&str; 4] = ["Korean", "old script", "spend money", "reports short"];

fn private(path: &Path, text: &str) {
    std::fs::write(path, text).unwrap();
    mode(path, 0o600);
}

fn mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap()
}

/// The digest `guidance.review` lists for `path`.
fn digest(review: &str, path: &Path) -> String {
    let line = format!("- {}: ", path.display());
    let line = review.lines().find(|l| l.starts_with(&line)).unwrap();
    line.rsplit_once("digest ").expect(line).1.to_string()
}

/// The copies of the originals beside `path`.
fn copies(path: &Path) -> Vec<PathBuf> {
    let name = path.file_name().unwrap().to_str().unwrap();
    std::fs::read_dir(path.parent().unwrap())
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            let found = p.file_name().unwrap().to_str().unwrap();
            found != name && found.starts_with(name)
        })
        .collect()
}

fn hub() -> (FakeDiscord, TestHub, PathBuf, PathBuf) {
    let (fake, hub, _work) = discord_lane_hub_with(|hub| {
        let (mine, more) = (hub.root.join("mine.md"), hub.root.join("more.md"));
        private(&mine, MINE);
        private(&more, MORE);
        format!(
            "answers = \"tool\"\ninstructions = \"{}\"\nguidance_files = [\"{}\"]\n",
            mine.display(),
            more.display()
        )
    });
    let (mine, more) = (hub.root.join("mine.md"), hub.root.join("more.md"));
    (fake, hub, mine, more)
}

/// The approval code is taken from the actual outbound message, never from a model answer.
fn posted(fake: &FakeDiscord) -> (String, String) {
    let post = fake
        .bot_messages(CH)
        .into_iter()
        .rev()
        .find_map(|m| {
            let text = m["content"].as_str()?;
            text.starts_with("Guidance proposal")
                .then(|| text.to_string())
        })
        .unwrap();
    let line = post.lines().last().unwrap();
    let (command, _) = line.rsplit_once(' ').unwrap();
    assert!(command.starts_with("approve guidance "), "{post}");
    (command.into(), post)
}

/// Discord carries send time in the snowflake. Advance past even the last millisecond of
/// registration so the next message is demonstrably later, without changing the hub's clock.
fn fresh_id(hub: &TestHub) -> u64 {
    let millis = || {
        let elapsed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap();
        u64::try_from(elapsed.as_millis()).unwrap() - 1_420_070_400_000
    };
    let start = millis();
    hub.until(WAIT, || {
        let now = millis();
        (now > start).then_some(now << 22)
    })
}

fn reply(fake: &FakeDiscord, hub: &TestHub, room: &str, text: &str) -> String {
    let id = fresh_id(hub);
    fake.say(FakeDiscord::message(room, id, OWNER, text));
    hub.until(WAIT, || handed(hub, id).then_some(()));
    format!("discord:{room}/{id}")
}

fn apply(message: &str) -> Value {
    json!({ "op": "guidance.apply", "message": message })
}

#[test]
fn invalid_proposals_cannot_change_the_files() {
    let (fake, mut hub, mine, more) = hub();
    let (mut b, meta) = lead_bridge(&hub);
    let s = meta["session"].clone();
    let said = owner_says(&fake, &hub, superkit_message_base(), "show guidance here");
    let (review, err) = lead_tool(&mut b, &s, "review", json!({ "op": "guidance.review" }));
    assert!(!err, "{review}");
    let now = digest(&review, &mine);
    let copy = mine.with_file_name(format!("mine.md.{}.bak", &now[..12]));
    let edit = |old: &str, new: &str| json!({ "old": old, "new": new });
    for (n, (edits, why)) in [
        (json!([]), "1 to 16"),
        (json!(vec![edit("Korean", "English"); 17]), "1 to 16"),
        (json!([edit("", "Korean")]), "old is empty"),
        (json!([edit(".\n", "Korean")]), "more than once"),
        (
            json!([edit("in Korean", ""), edit("Korean.", "")]),
            "overlap",
        ),
        (json!([edit("Korean", "Korean")]), "change nothing"),
        (json!([edit(MINE, "")]), "file empty"),
        (json!([{ "old": "Korean" }]), "a list of {old, new}"),
    ]
    .into_iter()
    .enumerate()
    {
        let input = json!({ "op": "guidance.propose", "message": said.own, "path": mine,
                            "digest": now, "edits": edits });
        let (answer, err) = lead_tool(&mut b, &s, &format!("edits{n}"), input);
        assert!(err && answer.contains(why), "{why}: {answer}");
        assert!(!TEXT.iter().any(|t| answer.contains(t)), "{why}: {answer}");
        assert_eq!(
            (read(&mine).as_str(), copy.exists()),
            (MINE, false),
            "{why}"
        );
    }
    private(
        &more,
        &format!("{MORE}{}", "x".repeat((1 << 20) - MORE.len())),
    );
    let (full, _) = lead_tool(&mut b, &s, "full", json!({ "op": "guidance.review" }));
    let input = json!({ "op": "guidance.propose", "message": said.own, "path": more,
                        "digest": digest(&full, &more), "edits": [edit("Korean", "Korean!")] });
    let (answer, err) = lead_tool(&mut b, &s, "grow", input);
    assert!(err && answer.contains("larger than 1 MiB"), "{answer}");
    assert_eq!(copies(&more), Vec::<PathBuf>::new());
    drop(b);
    hub.stop();
}

#[test]
fn rejected_writes_leave_the_exact_selection_available() {
    let (fake, mut hub, mine, more) = hub();
    let (mut b, meta) = lead_bridge(&hub);
    let s = meta["session"].clone();
    let said = owner_says(&fake, &hub, superkit_message_base(), "show guidance here");
    let (review, err) = lead_tool(&mut b, &s, "review", json!({ "op": "guidance.review" }));
    assert!(!err, "{review}");
    let now = digest(&review, &mine);
    let copy = mine.with_file_name(format!("mine.md.{}.bak", &now[..12]));
    let edit = |old: &str, new: &str| json!({ "old": old, "new": new });
    let proposal = json!({
        "op": "guidance.propose", "message": said.own, "path": mine, "digest": now,
        "edits": [edit("Use the old script until May.\n", ""), edit("Korean", "English")]
    });
    let unrelated = reply(&fake, &hub, CH, "how is the review going?");
    for (i, (field, value, why)) in [
        ("message", json!(unrelated), "show guidance here"),
        ("path", json!(hub.root.join("other.md")), "not a file"),
        ("digest", json!("0".repeat(64)), "review it again"),
        ("message", json!(said.stranger), "not an owner message"),
    ]
    .into_iter()
    .enumerate()
    {
        let mut bad = proposal.clone();
        bad[field] = value;
        let (answer, err) = lead_tool(&mut b, &s, &format!("bad-{i}"), bad);
        assert!(err && answer.contains(why), "{answer}");
    }
    assert!(
        fake.bot_messages(CH)
            .iter()
            .all(|m| !m["content"].as_str().unwrap().contains("approve guidance "))
    );
    let (answer, err) = lead_tool(&mut b, &s, "propose", proposal);
    assert!(!err, "{answer}");
    let (code, post) = posted(&fake);
    assert!(post.contains(&now) && post.contains("mine.md"), "{post}");
    assert!(post.contains("1. \"Use the old script until May.\\n\" -> \"\""));
    assert!(post.contains("2. \"Korean\" -> \"English\""));
    assert!(post.ends_with(&format!("{code} 1,2")));
    let id = fresh_id(&hub);
    let mut edited = FakeDiscord::message(CH, id, OWNER, &format!("{code} 2"));
    edited["edited_timestamp"] = json!("2026-01-01T00:00:01Z");
    fake.say(edited);
    hub.until(WAIT, || handed(&hub, id).then_some(()));
    let (why, err) = lead_tool(&mut b, &s, "edited", apply(&format!("discord:{CH}/{id}")));
    assert!(err && why.contains("original, unedited"), "{why}");
    let superseded = reply(&fake, &hub, CH, &format!("{code} 2"));
    let approval = reply(&fake, &hub, CH, &format!("{code} 1"));
    let (why, err) = lead_tool(&mut b, &s, "stale", apply(&superseded));
    assert!(err && why.contains("supersedes"), "{why}");
    for (field, value) in [
        ("path", json!(more)),
        ("digest", json!(now)),
        ("edits", json!([edit("Never spend money.", "")])),
    ] {
        let mut extra = apply(&approval);
        extra[field] = value;
        let (answer, err) = lead_tool(&mut b, &s, &format!("extra-{field}"), extra);
        assert!(err && answer.contains("only op and message"), "{answer}");
    }
    mode(&mine, 0o644);
    let (why, err) = lead_tool(&mut b, &s, "public", apply(&approval));
    assert!(err && why.contains("chmod go"), "{why}");
    mode(&mine, 0o600);
    private(&mine, &format!("{MINE}Mine.\n"));
    let (why, err) = lead_tool(&mut b, &s, "changed", apply(&approval));
    assert!(err && why.contains("review it again"), "{why}");
    assert_eq!(read(&mine), format!("{MINE}Mine.\n"));
    assert!(!copy.exists());
    private(&mine, MINE);
    // Replacing the configured node with another file of identical bytes is not an approval
    // for that other file. Restore the very same node to retry.
    let original = hub.root.join("original");
    std::fs::rename(&mine, &original).unwrap();
    private(&mine, MINE);
    let (why, err) = lead_tool(&mut b, &s, "other-file", apply(&approval));
    assert!(err && why.contains("review it again"), "{why}");
    assert!(!copy.exists());
    std::fs::rename(&original, &mine).unwrap();
    private(&copy, "someone else's");
    let (why, err) = lead_tool(&mut b, &s, "backup", apply(&approval));
    assert!(err && why.contains("holds something else"), "{why}");
    assert_eq!(read(&copy), "someone else's");
    assert_eq!(read(&mine), MINE);
    std::fs::remove_file(&copy).unwrap();
    let (done, err) = lead_tool(&mut b, &s, "approved", apply(&approval));
    assert!(!err && done.contains("1 edit(s) made"), "{done}");
    assert_eq!(read(&mine), "Answer in Korean.\nNever spend money.\n");
    assert_eq!(read(&copy), MINE);
    assert_eq!(
        std::fs::metadata(&copy).unwrap().permissions().mode() & 0o777,
        0o600
    );
    drop(b);
    hub.stop();
}

#[test]
fn only_the_later_approval_in_the_posted_room_selects_a_live_proposal_once() {
    let (fake, mut hub, mine, more) = hub();
    let (mut b, meta) = lead_bridge(&hub);
    let s = &meta["session"];
    let base = superkit_message_base();
    let said = owner_says(&fake, &hub, base, "review guidance here");
    let mut n = 0;
    let mut call = |input: Value| {
        n += 1;
        lead_tool(&mut b, s, &format!("guidance{n}"), input)
    };
    let review = json!({ "op": "guidance.review" });
    let (first, err) = call(review.clone());
    assert!(!err, "{first}");
    for text in TEXT {
        assert!(!first.contains(text), "{first}");
    }
    let proposal = |path: &Path| {
        json!({ "op": "guidance.propose", "message": said.own, "path": path,
                "digest": digest(&first, path), "edits": [
                    {"old": "Answer in Korean.\n", "new": ""},
                ] })
    };
    let (answer, err) = call(proposal(&mine));
    assert!(!err, "{answer}");
    let (old, _) = posted(&fake);
    let early = base + 4;
    fake.say(FakeDiscord::message(CH, early, OWNER, &format!("{old} 1")));
    hub.until(WAIT, || handed(&hub, early).then_some(()));
    let (why, err) = call(apply(&format!("discord:{CH}/{early}")));
    assert!(err && why.contains("after the proposal"), "{why}");
    let replaced = reply(&fake, &hub, CH, &format!("{old} 1"));
    let mut newer = proposal(&mine);
    newer["path"] = json!(mine.parent().unwrap().join(".").join("mine.md"));
    newer["edits"] = json!([{"old": "May", "new": "June"}]);
    let (answer, err) = call(newer);
    assert!(!err, "{answer}");
    let (current, _) = posted(&fake);
    let (answer, err) = call(proposal(&more));
    assert!(!err, "{answer}");
    let (other, _) = posted(&fake);
    for message in [
        &said.own,
        &said.forward,
        &said.quoted,
        &said.stranger,
        &replaced,
    ] {
        let (why, err) = call(apply(message));
        assert!(err, "{why}");
    }
    let other_room = reply(&fake, &hub, THREAD, &format!("{other} 1"));
    let (why, err) = call(apply(&other_room));
    assert!(err && why.contains("no current"), "{why}");
    for text in [
        format!("> {other} 1"),
        format!("{other} 1 unless the owner objects"),
        format!("{other} 1,2"),
        format!("{other} 1{}unless", " ".repeat(500)),
        "approve guidance missing 1".into(),
    ] {
        let (why, err) = call(apply(&reply(&fake, &hub, CH, &text)));
        assert!(err, "{why}");
    }
    assert_eq!((read(&mine), read(&more)), (MINE.into(), MORE.into()));
    assert!(copies(&mine).is_empty() && copies(&more).is_empty());
    let yes = reply(&fake, &hub, CH, &format!("{other} 1"));
    let (done, err) = call(apply(&yes));
    assert!(!err && done.contains("chat.restart"), "{done}");
    assert_eq!(read(&more), "Keep reports short.\n");
    assert_eq!(read(&mine), MINE);
    let (after, _) = call(review.clone());
    assert!(done.contains(&format!("digest now {}.", digest(&after, &more))));
    let (why, err) = call(apply(&yes));
    assert!(err && why.contains("no current"), "{why}");
    let events = serde_json::to_string(&hub.events()).unwrap();
    assert!(events.contains("guidance.apply"), "the change is on record");
    for text in TEXT {
        assert!(!events.contains(text), "{text:?} is in the events");
    }
    let pending = reply(&fake, &hub, CH, &format!("{current} 1"));
    drop(b);
    hub.stop();
    start(&mut hub);
    let (mut b, meta) = lead_bridge(&hub);
    let s = &meta["session"];
    for (key, message) in [("spent", yes), ("pending", pending)] {
        let (why, err) = lead_tool(&mut b, s, key, apply(&message));
        assert!(err && why.contains("no current"), "{why}");
    }
    assert_eq!(read(&mine), MINE);
    drop(b);
    hub.stop();
}

#[test]
fn the_review_refuses_symlinks() {
    let (_fake, mut hub, _mine, more) = hub();
    let (mut b, meta) = lead_bridge(&hub);
    let s = &meta["session"];
    let review = json!({ "op": "guidance.review" });
    let target = hub.root.join("target.md");
    std::fs::rename(&more, &target).unwrap();
    std::os::unix::fs::symlink(&target, &more).unwrap();
    let (again, err) = lead_tool(&mut b, s, "symlink", review);
    assert!(
        !err && again.contains("cannot be changed") && again.contains("symlink"),
        "{again}"
    );
    drop(b);
    hub.stop();
}
