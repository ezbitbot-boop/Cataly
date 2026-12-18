//! The session file is read without building the entries nobody uses, and a reply read does not go
//! through a stretch twice. Both must find exactly what reading every entry whole finds.

use super::*;
use serde_json::json;
use std::io::Write as _;

#[test]
fn reply_destination_matches_the_rule_table_for_four_entries() {
    #[derive(Clone, Copy, Debug)]
    enum Step {
        Owner,
        OtherRoom,
        WorkThread,
        LeadSteer,
        Background,
        Final,
        RunEnd,
        Restart,
    }
    use Step::{Background, Final, LeadSteer, OtherRoom, Owner, Restart, RunEnd, WorkThread};
    let kinds = [
        Owner, OtherRoom, WorkThread, LeadSteer, Background, Final, RunEnd, Restart,
    ];
    for sequence in kinds.into_iter().flat_map(|a| {
        kinds.into_iter().flat_map(move |b| {
            kinds
                .into_iter()
                .flat_map(move |c| kinds.into_iter().map(move |d| [a, b, c, d]))
        })
    }) {
        // Reference: advance through the run, replacing the active request for a tagged
        // hand-off, and clearing it once a final answer answers it (a late steer after that
        // answer starts the work session's own words) or OMP or the host records that the run
        // is over.
        let mut expected = None;
        let mut bounds = AnswerBounds::default();
        let mut entries = Vec::new();
        for (i, step) in sequence.into_iter().enumerate() {
            let id = i.to_string();
            let line = match step {
                Owner | OtherRoom | WorkThread => {
                    let (tag, text) = if matches!(step, Owner) {
                        ("[d category/1]", "Which result?")
                    } else if matches!(step, OtherRoom) {
                        ("[d other/3]", "Which result?")
                    } else {
                        ("[d work/2]", "In the work thread")
                    };
                    expected = Some(tag);
                    json!({"type":"message","id":id,"message":{"role":"user",
                        "content":format!("{tag}{REQUEST_FROM_OWNER}, room r\n> {text}")}})
                }
                LeadSteer => json!({"type":"message","id":id,"message":{
                    "role":"user","content":"[cataly:9] from cataly\nAdd one detail"}}),
                Background => json!({"type":"custom_message","id":id,
                    "customType":"async-result","content":"A job finished."}),
                Final => {
                    expected = None;
                    json!({"type":"message","id":id,"message":{"role":"assistant",
                        "content":[{"type":"text","text":"An answer"}],"stopReason":"stop"}})
                }
                RunEnd => {
                    expected = None;
                    bounds
                        .ends
                        .insert(id.clone(), TurnBoundary::EndedWithoutAnswer);
                    json!({"type":"message","id":id,"message":{
                        "role":"assistant","content":[],"stopReason":"aborted"}})
                }
                Restart => {
                    expected = None;
                    bounds.starts.push(id.clone());
                    json!({"type":"message","id":id,"message":{
                        "role":"assistant","content":[],"stopReason":"toolUse"}})
                }
            };
            entries.extend(said(&line, 0));
        }
        assert_eq!(
            latest_reply_request(&entries, "[d ", &bounds),
            expected,
            "{sequence:?}"
        );
    }
}

/// A forward model of one batch: a tool instruction removes earlier occurrences of its
/// request, not a later hand-off of the same tag. Quotes and recaps do neither.
#[test]
fn last_batch_request_matches_forward_settlement() {
    let a = "[d a]";
    let b = "[d b]";
    let lines = [
        (format!("{a}{REQUEST_FROM_OWNER}, room r"), Some(a), None),
        (format!("{b}{REQUEST_FROM_OWNER}, room r"), Some(b), None),
        (tool_request("d", "a"), None, Some(a)),
        (format!("{}  ", tool_request("d", "b")), None, Some(b)),
        (format!("> {}", tool_request("d", "a")), None, None),
        (format!("> {a}{REQUEST_FROM_OWNER}"), None, None),
        (format!("{b} was answered earlier"), None, None),
    ];
    for mut code in 0..lines.len().pow(4) {
        let mut pending = Vec::new();
        let mut batch = String::new();
        for ending in ["\n", "\r\n", "\n", ""] {
            let (line, add, remove) = &lines[code % lines.len()];
            code /= lines.len();
            batch.push_str(line);
            batch.push_str(ending);
            pending.extend(*add);
            if let Some(tag) = remove {
                pending.retain(|t| t != tag);
            }
        }
        assert_eq!(last_answered_tag(&batch, "[d "), pending.pop(), "{batch:?}");
    }
}

/// A number sequence that is the same on every run.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % sides
    }

    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[usize::try_from(self.roll(of.len() as u64)).unwrap()]
    }
}

type SaidParts = (u64, bool, String, bool, Option<String>);

fn parts(said: Option<Said>) -> Option<SaidParts> {
    said.map(|s| (s.offset, s.user, s.text, s.tool_call, s.stop))
}

/// [`said`] of the line parsed whole, as every version before read it.
fn said_whole(line: &[u8]) -> Option<SaidParts> {
    parts(
        serde_json::from_slice::<Value>(line)
            .ok()
            .and_then(|entry| said(&entry, 7)),
    )
}

/// Lines in every shape a field can take: the ones OMP writes, and the ones only a damaged or
/// foreign file would hold.
fn odd_lines() -> Vec<String> {
    let mut lines: Vec<String> = [
        r#"{"type":"message","message":{"role":"user","content":"plain [d a]"}}"#,
        r#"{"type":"message","message":{"role":"user","content":[{"type":"text","text":"one"},{"type":"text","text":"two"}]}}"#,
        r#"{"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"x"},{"type":"toolCall","id":"c"}],"stopReason":"toolUse"}}"#,
        r#"{"type":"message","message":{"role":"assistant","content":[{"type":"text","phase":"commentary","text":"aside"},{"type":"text","text":"final"}],"stopReason":"stop"}}"#,
        r#"{"type":"message","message":{"role":"toolResult","toolName":"bash","content":[{"type":"text","text":"{\"role\":\"user\"} [d a]"}]}}"#,
        r#"{"type":"custom_message","customType":"cataly-delivery","content":"[d b] delivered"}"#,
        r#"{"type":"custom_message","customType":"other","content":"[d b] not ours"}"#,
        r#"{"type":"custom_message","content":"no custom type"}"#,
        r#"{"type":"session","id":"x","cwd":"/"}"#,
        r#"{"type":"compaction","summary":"long"}"#,
        r#"{"type":"model_usage","usage":{"input":1}}"#,
        // Escapes in a key and in a value are the same field and the same value.
        r#"{"ty\u0070e":"mess\u0061ge","message":{"r\u006fle":"us\u0065r","content":"escaped"}}"#,
        // A field twice: the later one counts when the entry is read whole.
        r#"{"type":"session","type":"message","message":{"role":"user","content":"last type wins"}}"#,
        r#"{"type":"message","type":"session","message":{"role":"user","content":"last type wins"}}"#,
        r#"{"type":"message","message":{"role":"toolResult","role":"user","content":"last role wins"}}"#,
        r#"{"type":"message","message":{"role":"user"},"message":{"role":"toolResult"}}"#,
        // Fields of another type.
        r#"{"type":null,"message":{"role":"user","content":"x"}}"#,
        r#"{"type":7,"message":{"role":"user","content":"x"}}"#,
        r#"{"type":"message","message":null}"#,
        r#"{"type":"message","message":"user"}"#,
        r#"{"type":"message","message":["user"]}"#,
        r#"{"type":"message","message":{"role":["user"],"content":"x"}}"#,
        r#"{"type":"message","message":{"role":null,"content":"x"}}"#,
        r#"{"type":"message","message":{"content":"no role"}}"#,
        r#"{"type":"custom_message","customType":7,"content":"x"}"#,
        r#"{"type":"custom_message","customType":null,"content":"x"}"#,
        // Not an object, not JSON, nothing.
        r#"["message",null,{"role":"user"}]"#,
        r#"["custom_message","cataly-delivery",null]"#,
        r#""message""#,
        "null",
        "7",
        r#"{"type":"message","message":{"role":"user","content":"cut"#,
        "",
        "   ",
    ]
    .map(String::from)
    .to_vec();
    // Every pairing of the three fields that decide, each absent, null, a string or a number.
    let types = [
        "",
        r#""type":"message","#,
        r#""type":"custom_message","#,
        r#""type":"x","#,
        r#""type":null,"#,
    ];
    let customs = [
        "",
        r#""customType":"cataly-delivery","#,
        r#""customType":"other","#,
    ];
    let roles = [
        "",
        r#""role":"user","#,
        r#""role":"assistant","#,
        r#""role":"toolResult","#,
        r#""role":1,"#,
    ];
    for kind in types {
        for custom in customs {
            for role in roles {
                lines.push(format!(
                    r#"{{{kind}{custom}"content":"top [d a]","message":{{{role}"content":"inner [d a]","stopReason":"stop"}}}}"#
                ));
            }
        }
    }
    lines
}

/// An entry is parsed whole only when it may say something, and then says what it always said.
#[test]
fn an_entry_passed_over_is_one_that_says_nothing() {
    for line in odd_lines() {
        assert_eq!(
            parts(said_line(line.as_bytes(), 7)),
            said_whole(line.as_bytes()),
            "{line}"
        );
    }
    // The entries that carry megabytes are passed over without being built.
    let big = "x".repeat(1 << 20);
    for skipped in [
        json!({"type": "message", "message": {"role": "toolResult", "content": [{"type": "text", "text": big}]}}),
        json!({"type": "compaction", "summary": big}),
        json!({"type": "custom_message", "customType": "tool-command-mount-notice", "content": big}),
        json!({"type": "session", "id": "x"}),
    ] {
        let line = skipped.to_string();
        assert!(
            Outline::of(line.as_bytes()).is_some_and(|kind| kind.says_nothing()),
            "{}",
            line.get(..60).unwrap_or(&line)
        );
    }
    for read in [
        json!({"type": "message", "message": {"role": "user", "content": "x"}}),
        json!({"type": "message", "message": {"role": "assistant", "content": "x"}}),
        json!({"type": "custom_message", "customType": DELIVERY_TYPE, "content": "x"}),
    ] {
        let line = read.to_string();
        assert!(
            !Outline::of(line.as_bytes()).is_some_and(|kind| kind.says_nothing()),
            "{line}"
        );
    }
}

/// The spend count passes over an entry only when it would count nothing of it.
#[test]
fn an_entry_passed_over_is_one_that_spends_nothing() {
    let usage = r#""usage":{"input":3,"output":5,"cost":{"total":0.25}},"id":"call-1""#;
    let mut lines = odd_lines();
    for kind in ["message", "model_usage", "x"] {
        for role in ["user", "assistant", "toolResult"] {
            lines.push(format!(
                r#"{{"type":"{kind}",{usage},"timestamp":"2026-01-01T00:00:00Z","message":{{"role":"{role}",{usage}}}}}"#
            ));
        }
    }
    let mut passed = 0;
    for line in lines {
        let Ok(entry) = serde_json::from_slice::<Value>(line.as_bytes()) else {
            continue;
        };
        if !Outline::of(line.as_bytes()).is_some_and(|kind| kind.spends_nothing()) {
            continue;
        }
        passed += 1;
        let mut spend = Spend::default();
        spend.entry(&entry, 0).unwrap();
        assert_eq!(
            (spend.tokens, spend.micros, spend.calls.len()),
            (0, 0, 0),
            "{line}"
        );
    }
    assert!(passed > 20, "{passed} entries were passed over");
    // An assistant message and a usage record are read.
    for read in [
        r#"{"type":"message","message":{"role":"assistant","usage":{"input":1}}}"#,
        r#"{"type":"model_usage","usage":{"input":1}}"#,
    ] {
        assert!(!Outline::of(read.as_bytes()).is_some_and(|kind| kind.spends_nothing()));
    }
}

/// [`BranchStep`] of the line parsed whole, as every version before read it; `None` for a line
/// that ends the read as malformed.
fn step_whole(line: &[u8]) -> Option<BranchStep> {
    serde_json::from_slice::<Value>(line)
        .ok()
        .filter(Value::is_object)
        .map(|entry| branch_step(&entry))
}

/// The fields read from a line give the branch step the whole entry gives, or the line is left to
/// be read whole.
#[test]
fn the_fields_of_a_line_give_the_branch_step_of_its_entry() {
    let mut lines = odd_lines();
    let ids = ["", r#""id":"e1","#, r#""id":null,"#, r#""id":7,"#];
    let parents = [
        "",
        r#""parentId":null,"#,
        r#""parentId":"e0","#,
        r#""parentId":7,"#,
    ];
    let leaves = [
        "",
        r#""activeLeafId":null,"#,
        r#""activeLeafId":"e9","#,
        r#""activeLeafId":[],"#,
    ];
    let bodies = [
        r#""type":"message","message":{"role":"assistant","provider":"p","model":"m","content":"x"}"#,
        r#""type":"message","message":{"role":"assistant","provider":"p","model":"<synthetic>"}"#,
        r#""type":"message","message":{"role":"assistant","provider":"p"}"#,
        r#""type":"message","message":{"role":"assistant","provider":7,"model":"m"}"#,
        r#""type":"message","message":{"role":"user","provider":"p","model":"m"}"#,
        r#""type":"message","message":["assistant","p","m"]"#,
        r#""type":"message","message":null"#,
        r#""type":"x","message":{"role":"assistant","provider":"p","model":"m"}"#,
        r#""type":"model_change","model":"p/m","role":"smol""#,
        r#""type":"model_change","model":"p/m""#,
        r#""type":"model_change","model":"""#,
        r#""type":"model_change","model":7"#,
        r#""type":"model_change","model":"p/m","role":null"#,
        r#""type":"model_change","model":"p/m","message":{"role":"assistant","provider":"q","model":"n"}"#,
        r#""type":"session","cwd":"/""#,
        r#""type":"custom_message","customType":"session-transfer","details":{"kind":"departed"}"#,
        r#""type":"custom_message","customType":"session-transfer","details":{"kind":"arrived"}"#,
        r#""type":"custom_message","customType":"session-transfer","details":["departed"]"#,
        r#""type":"custom_message","customType":"session-transfer","details":"departed""#,
        r#""type":"custom_message","customType":"session-transfer","details":null"#,
        r#""type":"custom_message","customType":"other","details":{"kind":"departed"}"#,
        r#""type":"message","details":{"kind":"departed"},"customType":"session-transfer""#,
        r#""type":"compaction","summary":"s","parentId":"twice""#,
    ];
    for id in ids {
        for parent in parents {
            for leaf in leaves {
                for body in bodies {
                    lines.push(format!("{{{id}{parent}{leaf}{body}}}"));
                }
            }
        }
    }
    let (mut by_fields, mut whole) = (0, 0);
    for line in &lines {
        match BranchLine::of(line.as_bytes()) {
            Some(fields) => {
                by_fields += 1;
                assert_eq!(Some(fields.step()), step_whole(line.as_bytes()), "{line}");
            }
            None => whole += 1,
        }
    }
    // Both ways are taken: the lines in OMP's shapes by their fields, the odd ones whole.
    assert!(by_fields > 200 && whole > 200, "{by_fields} {whole}");
    // What OMP writes is read by its fields, megabytes of content included.
    let big = "x".repeat(1 << 20);
    let entry = json!({"type": "message", "id": "e1", "parentId": "e0",
        "message": {"role": "toolResult", "content": [{"type": "text", "text": big}]}})
    .to_string();
    assert!(BranchLine::of(entry.as_bytes()).is_some());
    // A line that is no object is never read by its fields, so it still ends the read.
    for malformed in ["[]", "null", "7", r#""x""#, "{", ""] {
        assert!(
            BranchLine::of(malformed.as_bytes()).is_none(),
            "{malformed}"
        );
    }
}

/// The saved model of a file is the one reading every entry whole finds.
#[test]
fn a_session_read_by_fields_restores_the_same_model() {
    let dir = crate::sys::fs::tests::scratch("branch-fields");
    let path = dir.join("s.jsonl");
    let big = "x".repeat(200_000);
    let lines = [
        json!({"type": "session", "id": "h", "cwd": "/"}),
        json!({"type": "model_change", "id": "a", "parentId": null, "model": "p/one", "role": "default"}),
        json!({"type": "message", "id": "b", "parentId": "a",
            "message": {"role": "user", "content": "hello"}}),
        json!({"type": "message", "id": "c", "parentId": "b",
            "message": {"role": "assistant", "provider": "p", "model": "legacy", "content": "x"}}),
        json!({"type": "message", "id": "d", "parentId": "c",
            "message": {"role": "toolResult", "content": [{"type": "text", "text": big}]}}),
        json!({"type": "model_change", "id": "e", "parentId": "d", "model": "p/two", "role": "default"}),
        // A side branch that is not the active leaf.
        json!({"type": "model_change", "id": "f", "parentId": "a", "model": "p/side", "role": "default",
            "activeLeafId": "e"}),
    ];
    let mut text = String::new();
    for line in &lines {
        text.push_str(&line.to_string());
        text.push('\n');
    }
    fs::write(&path, &text).unwrap();
    let read = |path: &Path| {
        read_branch(read_only(path).unwrap(), PathBuf::from("/"))
            .unwrap()
            .model
    };
    assert_eq!(read(&path).as_deref(), Some("p/two"));
    // The same entries with a field twice are read whole, and say the same.
    let doubled = text.replace(
        r#""type":"model_change""#,
        r#""type":"x","type":"model_change""#,
    );
    assert_ne!(doubled, text);
    fs::write(&path, doubled).unwrap();
    assert_eq!(read(&path).as_deref(), Some("p/two"));
    // A departed session and a line that is no object end the read as before.
    fs::write(
        &path,
        format!("{text}{}\n", json!({"type": "custom_message", "customType": "session-transfer", "details": {"kind": "departed"}})),
    )
    .unwrap();
    assert_eq!(
        read_branch(read_only(&path).unwrap(), PathBuf::from("/")).err(),
        Some(TranscriptError::Verification(VerificationCheck::Departed))
    );
    fs::write(&path, format!("{text}[]\n")).unwrap();
    assert_eq!(
        read_branch(read_only(&path).unwrap(), PathBuf::from("/")).err(),
        Some(TranscriptError::Malformed)
    );
}

fn user_line(text: &str) -> String {
    json!({"type": "message", "message": {"role": "user", "content": [{"type": "text", "text": text}]}}).to_string()
}

fn assistant_line(text: &str, stop: &str, tool: bool) -> String {
    let mut content = vec![json!({"type": "text", "text": text})];
    if tool {
        content.push(json!({"type": "toolCall", "id": "c", "name": "bash", "arguments": {}}));
    }
    json!({"type": "message", "message": {"role": "assistant", "content": content, "stopReason": stop}}).to_string()
}

fn result_line(bytes: usize) -> String {
    json!({"type": "message", "message": {"role": "toolResult", "toolName": "bash",
        "content": [{"type": "text", "text": "r".repeat(bytes)}]}})
    .to_string()
}

fn append(path: &Path, bytes: &str) {
    fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(bytes.as_bytes())
        .unwrap();
}

#[test]
fn last_message_matches_the_forward_reader_on_a_growing_tail() {
    let dir = crate::sys::fs::tests::scratch("last-message");
    let path = dir.join("s.jsonl");
    let first = r#"{"type":"message","id":"first","message":{"role":"user"}}"#;
    let last = r#"{"type":"message","id":"last","message":{"role":"assistant"}}"#;
    let delivery = r#"{"type":"custom_message","id":"sent","customType":"cataly-delivery"}"#;
    let other = r#"{"type":"custom_message","id":"ignored","customType":"other"}"#;
    fs::write(&path, format!("{first}\n")).unwrap();
    for addition in [
        format!("{}\n", result_line(PROBE_BYTES)),
        format!("{delivery}\r\n{other}\nnot json\n\n"),
        last.to_string(),
        format!("\r\n{}\n", result_line(128)),
        format!("{}\n{other}\n", user_line("no id")),
        format!("{last}\n{}\n", result_line(PROBE_BYTES)),
    ] {
        append(&path, &addition);
        let expected = recent_messages(&path).unwrap().pop().and_then(|e| e.id);
        assert_eq!(last_message_id(&path).unwrap(), expected);
    }
}

#[test]
fn turn_end_matches_the_whole_tail_across_buffers_and_duplicate_identities() {
    let dir = crate::sys::fs::tests::scratch("turn-end");
    let path = dir.join("s.jsonl");
    let message = AssistantMessage {
        timestamp: i64::MIN,
        response: Some("r".into()),
        stop: "stop".into(),
    };
    let entry = json!({"type":"message","id":"answer","message":{
        "role":"assistant","timestamp":message.timestamp,"responseId":"r","stopReason":"stop",
        "content":[{"type":"text","text":"one"},{"type":"text","text":"two"}]
    }});
    let check = |expected| {
        let recent = recent_messages(&path).unwrap();
        let whole = find_assistant(&recent, &message)
            .and_then(|(_, e)| Some((e.id.clone()?, !final_message(e))));
        assert_eq!(whole, expected);
        assert_eq!(ended_message(&path, &message).unwrap(), whole);
    };
    let line = entry.to_string();
    let stamp = message.timestamp.to_string();
    let at = line.find(&stamp).unwrap();
    // Split the integer itself across reads, after a block of complete non-matches.
    let padding = " ".repeat(PROBE_BYTES - at - 5);
    fs::write(&path, format!("{padding}\n{line}")).unwrap();
    check(None);
    append(&path, "\r\n");
    check(Some(("answer".into(), false)));
    append(&path, &format!("{}\n", result_line(PROBE_BYTES)));
    for other in [
        line.replace("\"r\"", "\"other\""),
        line.replace("\"stop\"", "\"error\""),
        line.replace(&stamp, &format!("{stamp}.0")),
        line.replace("\"assistant\"", "\"user\""),
        line.replace("\"message\"", "\"other\""),
        format!("bad {line}"),
    ] {
        append(&path, &format!("{other}\n"));
    }
    check(Some(("answer".into(), false)));
    let mut no_id = entry.clone();
    no_id["id"] = Value::Null;
    append(&path, &format!("{no_id}\n{line}\n"));
    check(None);

    let mut tool = entry;
    tool["message"]["content"][1]["type"] = json!("tool_use");
    let escaped = tool.to_string().replace("timestamp", r"tim\u0065stamp");
    fs::write(&path, format!("{escaped}\n")).unwrap();
    check(Some(("answer".into(), true)));
    fs::write(&path, format!("{no_id}\n{escaped}\n")).unwrap();
    check(None);
}

#[test]
fn a_cut_entry_proves_neither_a_delivery_nor_a_process_boundary() {
    let dir = crate::sys::fs::tests::scratch("cut-probe");
    let path = dir.join("s.jsonl");
    let first = r#"{"type":"message","id":"first","message":{"role":"user"}}"#;
    let fake = r#"{"type":"message","id":"fake","message":{"role":"user","content":"[d a]"}}"#;
    // The suffix starts at what looks like a complete user entry inside a damaged line.
    let pad = " ".repeat(PROBE_BYTES - fake.len() - 1);
    fs::write(&path, format!("{first}\ninvalid{fake}\n{pad}")).unwrap();
    assert_eq!(last_message_id(&path).unwrap().as_deref(), Some("first"));
    assert!(!has_marker(&path, "[d a]").unwrap());
    assert!(matches!(find_marker(&path, "[d a]"), Ok(Found::Unknown(_))));

    // A suffix doubt must not replace the earlier one, but positive evidence still wins.
    fs::write(
        &path,
        format!("bad\n{}\ninvalid [d a]\n", result_line(PROBE_BYTES)),
    )
    .unwrap();
    assert_eq!(
        find_marker(&path, "[d a]"),
        Ok(Found::Unknown("an entry is not valid JSON".into()))
    );
    append(&path, fake);
    assert_eq!(find_marker(&path, "[d a]"), Ok(Found::Yes));
    assert!(has_marker(&path, "[d a]").unwrap());
    assert_eq!(last_message_id(&path), Ok(None));
}

/// One more line of a session that takes requests, works with tools and answers, in no fixed
/// order: also reminders naming an earlier request, requests handed for the tool, deliveries of
/// the terminal bridge, other extensions' messages and lines that are not JSON.
fn next_line(dice: &mut Dice, issued: &mut Vec<String>) -> String {
    let named = |dice: &mut Dice, issued: &[String]| {
        if issued.is_empty() {
            "[d none]".to_string()
        } else {
            issued[usize::try_from(dice.roll(issued.len() as u64)).unwrap()].clone()
        }
    };
    match dice.roll(13) {
        0 | 1 => {
            let tag = format!("[d r{}]", issued.len());
            issued.push(tag.clone());
            user_line(&format!(
                "[cataly:1] from owner\n{tag}{REQUEST_FROM_OWNER}, room r\n> asks"
            ))
        }
        2 => {
            let tag = format!("[d r{}]", issued.len());
            issued.push(tag.clone());
            let id = tag
                .trim_matches(['[', ']'])
                .split_once(' ')
                .unwrap()
                .1
                .to_string();
            user_line(&format!(
                "{tag}{REQUEST_FROM_OWNER}, room r\n> asks\n{}",
                tool_request("d", &id)
            ))
        }
        3 => {
            let tag = format!("[d r{}]", issued.len());
            issued.push(tag.clone());
            json!({"type": "custom_message", "customType": DELIVERY_TYPE,
                "content": format!("{tag}{REQUEST_FROM_OWNER}, room r\n> asks")})
            .to_string()
        }
        4 => user_line(&format!(
            "[cataly:2] reminder: {} is unanswered",
            named(dice, issued)
        )),
        5 | 6 => assistant_line("working", "toolUse", true),
        7 => result_line(usize::try_from(dice.roll(4000)).unwrap()),
        8 | 9 => assistant_line(dice.pick(&["done", "an answer", " "]), "stop", false),
        10 => assistant_line(
            "cut short",
            dice.pick(&["length", "aborted", "stop"]),
            dice.roll(2) == 0,
        ),
        11 => {
            json!({"type": "custom_message", "customType": "other", "content": named(dice, issued)})
                .to_string()
        }
        _ => dice
            .pick(&[
                "not json",
                r#"{"type":"compaction","summary":"s"}"#,
                "[]",
                "",
            ])
            .to_string(),
    }
}

/// A reply read that keeps the place of what it read finds what a read with nothing kept finds, at
/// every length of a growing file: same replies, same request positions.
#[test]
fn a_read_with_places_kept_finds_what_a_fresh_read_finds() {
    let dir = crate::sys::fs::tests::scratch("replies-kept");
    let mut took_kept = 0;
    for seed in 0..120 {
        let path = dir.join(format!("s{seed}.jsonl"));
        fs::write(&path, "{\"type\":\"session\",\"id\":\"x\"}\n").unwrap();
        let mut dice = Dice(seed);
        let mut issued: Vec<String> = Vec::new();
        let (mut kept, mut fresh) = (ReplyOffsets::default(), ReplyOffsets::default());
        let mut pending_half: Option<String> = None;
        for step in 0..50 {
            // Sometimes a line arrives in two writes, and a read sees its first half alone.
            if let Some(rest) = pending_half.take() {
                append(&path, &rest);
            } else {
                for _ in 0..=dice.roll(3) {
                    let line = next_line(&mut dice, &mut issued) + "\n";
                    if dice.roll(9) == 0 {
                        let cut = line.len() / 2;
                        if line.is_char_boundary(cut) {
                            append(&path, &line[..cut]);
                            pending_half = Some(line[cut..].to_string());
                            break;
                        }
                    }
                    append(&path, &line);
                }
            }
            // The requests still read: the newest few, as the relay asks for those it owes.
            let tags: Vec<String> = issued.iter().rev().take(4).cloned().collect();
            let settled = dice.roll(3) == 0;
            took_kept += usize::from(kept.spoken.as_ref().is_some_and(|s| !s.lines.is_empty()));
            fresh.spoken = None;
            let with_kept = replies(
                &path,
                &tags,
                "[d ",
                settled,
                &mut kept,
                &AnswerBounds::default(),
            )
            .unwrap();
            let without = replies(
                &path,
                &tags,
                "[d ",
                settled,
                &mut fresh,
                &AnswerBounds::default(),
            )
            .unwrap();
            assert_eq!(with_kept, without, "seed {seed} step {step} tags {tags:?}");
            assert_eq!(kept.tags, fresh.tags, "seed {seed} step {step}");
        }
    }
    assert!(took_kept > 2000, "{took_kept} reads had places to take");
}

/// What lies between the kept lines is not gone through again: a read takes the lines that spoke
/// from their places, and then only what the file gained.
#[test]
fn a_stretch_read_once_is_not_gone_through_again() {
    let dir = crate::sys::fs::tests::scratch("replies-stretch");
    let path = dir.join("s.jsonl");
    let header = "{\"type\":\"session\",\"id\":\"x\"}\n";
    let request = user_line(&format!("[d a]{REQUEST_FROM_OWNER}, room r\n> asks")) + "\n";
    let result = result_line(400) + "\n";
    let step = assistant_line("working", "toolUse", true) + "\n";
    fs::write(&path, format!("{header}{request}{result}{step}")).unwrap();
    let tags = ["[d a]".to_string()];
    let mut offsets = ReplyOffsets::default();
    assert_eq!(
        replies(
            &path,
            &tags,
            "[d ",
            false,
            &mut offsets,
            &AnswerBounds::default()
        )
        .unwrap(),
        vec![Reply::Pending]
    );
    let kept = offsets.spoken.as_ref().unwrap();
    let at_request = header.len() as u64;
    let at_step = (header.len() + request.len() + result.len()) as u64;
    assert_eq!(
        kept.lines,
        vec![
            (at_request, request.len() as u64),
            (at_step, step.len() as u64)
        ],
        "the request and the step, not the tool result"
    );
    assert_eq!(kept.through, fs::metadata(&path).unwrap().len());
    // The tool result's bytes become a final message, as no session file ever changes. A read that
    // went through the stretch again would take it for the answer.
    let planted = assistant_line("planted", "stop", false);
    let planted = format!(
        "{planted}{}\n",
        " ".repeat(result.len() - planted.len() - 1)
    );
    assert_eq!(planted.len(), result.len());
    fs::write(&path, format!("{header}{request}{planted}{step}")).unwrap();
    append(&path, &(assistant_line("the answer", "stop", false) + "\n"));
    assert_eq!(
        replies(
            &path,
            &tags,
            "[d ",
            true,
            &mut offsets,
            &AnswerBounds::default()
        )
        .unwrap(),
        vec![Reply::Answer {
            text: "the answer".into(),
            more: Vec::new(),
            open: true,
        }]
    );
    // A read with nothing kept goes through everything, and so through the planted line.
    let fresh = replies(
        &path,
        &tags,
        "[d ",
        true,
        &mut ReplyOffsets::default(),
        &AnswerBounds::default(),
    )
    .unwrap();
    assert!(
        matches!(fresh.as_slice(), [Reply::Answer { text, .. }] if text == "planted"),
        "{fresh:?}"
    );
}

/// A kept line that is no longer a whole line where it was drops what was kept: the file is read
/// as if nothing had been.
#[test]
fn a_kept_line_that_moved_is_not_trusted() {
    let dir = crate::sys::fs::tests::scratch("replies-moved");
    let path = dir.join("s.jsonl");
    let request = user_line(&format!("[d a]{REQUEST_FROM_OWNER}, room r\n> asks")) + "\n";
    let step = assistant_line("working", "toolUse", true) + "\n";
    let done = assistant_line("the answer", "stop", false) + "\n";
    let tags = ["[d a]".to_string()];
    fs::write(&path, format!("{{\"type\":\"session\"}}\n{request}{step}")).unwrap();
    let mut offsets = ReplyOffsets::default();
    assert_eq!(
        replies(
            &path,
            &tags,
            "[d ",
            false,
            &mut offsets,
            &AnswerBounds::default()
        )
        .unwrap(),
        vec![Reply::Pending]
    );
    assert_eq!(offsets.spoken.as_ref().map(|s| s.lines.len()), Some(2));
    // Rewritten in place with a longer first line, as no session file ever is: the file and the
    // kept request position stay, and every kept place now points into the middle of a line.
    let moved = "{\"type\":\"session\",\"id\":\"a much longer header than before\"}\n";
    let mut file = fs::OpenOptions::new().write(true).open(&path).unwrap();
    file.write_all(format!("{moved}{request}{step}{done}").as_bytes())
        .unwrap();
    drop(file);
    let mut nothing_kept = ReplyOffsets {
        identity: offsets.identity,
        length: offsets.length,
        tags: offsets.tags.clone(),
        joined: offsets.joined.clone(),
        spoken: None,
    };
    let with_kept = replies(
        &path,
        &tags,
        "[d ",
        true,
        &mut offsets,
        &AnswerBounds::default(),
    )
    .unwrap();
    assert_eq!(
        with_kept,
        replies(
            &path,
            &tags,
            "[d ",
            true,
            &mut nothing_kept,
            &AnswerBounds::default()
        )
        .unwrap()
    );
    assert_eq!(
        with_kept,
        vec![Reply::Answer {
            text: "the answer".into(),
            more: Vec::new(),
            open: true,
        }]
    );
}

/// A kept place that still holds a whole line, but one that says nothing now, drops what was kept
/// too: the stretch is not what it was, so all of it is read.
#[test]
fn a_kept_line_that_stopped_speaking_is_not_trusted() {
    let dir = crate::sys::fs::tests::scratch("replies-silent");
    let path = dir.join("s.jsonl");
    let header = "{\"type\":\"session\",\"id\":\"x\"}\n";
    let request = user_line(&format!("[d a]{REQUEST_FROM_OWNER}, room r\n> asks")) + "\n";
    let result = result_line(400) + "\n";
    let step = assistant_line("working", "toolUse", true) + "\n";
    let tags = ["[d a]".to_string()];
    fs::write(&path, format!("{header}{request}{result}{step}")).unwrap();
    let mut offsets = ReplyOffsets::default();
    assert_eq!(
        replies(
            &path,
            &tags,
            "[d ",
            false,
            &mut offsets,
            &AnswerBounds::default()
        )
        .unwrap(),
        vec![Reply::Pending]
    );
    // A line of `len` bytes holding `entry`, padded with blanks before its newline.
    let padded =
        |entry: String, len: usize| format!("{entry}{}\n", " ".repeat(len - entry.len() - 1));
    // As no session file ever changes: the tool result becomes a final message and the step, a
    // kept line, becomes an entry that says nothing, each in its place and of its length.
    let planted = padded(assistant_line("planted", "stop", false), result.len());
    let silent = padded("{\"type\":\"x\"}".to_string(), step.len());
    fs::write(&path, format!("{header}{request}{planted}{silent}")).unwrap();
    append(&path, &(assistant_line("the answer", "stop", false) + "\n"));
    let mut nothing_kept = ReplyOffsets {
        identity: offsets.identity,
        length: offsets.length,
        tags: offsets.tags.clone(),
        joined: offsets.joined.clone(),
        spoken: None,
    };
    let with_kept = replies(
        &path,
        &tags,
        "[d ",
        true,
        &mut offsets,
        &AnswerBounds::default(),
    )
    .unwrap();
    assert_eq!(
        with_kept,
        replies(
            &path,
            &tags,
            "[d ",
            true,
            &mut nothing_kept,
            &AnswerBounds::default()
        )
        .unwrap()
    );
    assert!(
        matches!(with_kept.as_slice(), [Reply::Answer { text, .. }] if text == "planted"),
        "{with_kept:?}"
    );
}
