use std::time::{Duration, Instant};

use serde_json::{Value, json};
use winsafe::{HPROCESS, co};

use crate::support::contract::{enabled, installed_omp};
use crate::support::discord::FakeDiscord;
use crate::support::model::{FakeModel, models_yml};
use crate::support::{TestHub, create_private_dir, patience, toml_path};

const OWNER: &str = "400000000000000001";
const ROOM: &str = "600000000000000001";
const LEAD_REQUEST: u64 = 800_000_000_000_000_101;
const HUB_REQUEST: u64 = LEAD_REQUEST + 1;
const LEAD_PROMPT: &str = "Restart the Windows lead on its existing conversation.";
const HUB_PROMPT: &str = "Restart the Windows hub, then report its health.";
const LEAD_ACK: &str = "Restarting the Windows lead.";
const HUB_ACK: &str = "Restarting the Windows hub.";
const HEALTHY: &str = "The Windows hub restarted and the lead is healthy.";
const WAIT: Duration = Duration::from_secs(90);

fn script(text: &str, request: &Value) -> Option<(&'static str, Value)> {
    let latest = request["messages"].as_array()?.last()?;
    let tool_result = (latest["role"] == "tool").then(|| latest["content"].to_string());
    let lead = format!("discord:{ROOM}/{LEAD_REQUEST}");
    let hub = format!("discord:{ROOM}/{HUB_REQUEST}");
    let input = if text.contains("[restart follow-up]") && text.contains(&hub) {
        if tool_result.is_some() {
            return None;
        }
        json!({"op": "hub.restart.result", "message": hub, "text": HEALTHY})
    } else if text.contains(HUB_PROMPT) {
        match tool_result {
            None => json!({"op": "hub.restart", "message": hub}),
            Some(result) if result.contains("hub restart accepted") => {
                json!({"op": "answer", "message": hub, "text": HUB_ACK})
            }
            Some(_) => return None,
        }
    } else if text.contains(LEAD_PROMPT) {
        match tool_result {
            None => json!({"op": "chat.restart", "message": lead}),
            Some(result) if result.contains("Cataly restart accepted") => {
                json!({"op": "answer", "message": lead, "text": LEAD_ACK})
            }
            Some(_) => return None,
        }
    } else {
        return None;
    };
    Some(("cataly", input))
}

fn status(hub: &TestHub, args: &[&str]) -> Option<Value> {
    let out = hub.cli(args);
    out.status
        .success()
        .then(|| serde_json::from_slice(&out.stdout).unwrap())
}

fn ready_lead(hub: &TestHub, replaced: Option<&Value>) -> Value {
    hub.until(WAIT, || {
        let lead = status(hub, &["chat", "status", "--json"])?;
        let session = &lead["session"];
        (lead["phase"] == "live"
            && session["runtime"] == "headless"
            && session["status"] == "idle"
            && session["pid"].is_u64()
            && replaced.is_none_or(|old| old["session"]["pid"] != session["pid"])
            && session["session_id"].is_string()
            && lead["bridge"]["connected"] == true
            && lead["bridge"]["session"] == session["session_id"])
            .then_some(lead)
    })
}

fn assert_same_conversation(before: &Value, after: &Value) {
    for field in ["session_id", "session_file"] {
        assert_eq!(
            before["session"][field], after["session"][field],
            "{before}\n{after}"
        );
    }
    assert!(std::path::Path::new(after["session"]["session_file"].as_str().unwrap()).is_file());
    assert_ne!(before["session"]["pid"], after["session"]["pid"], "{after}");
}

fn exact_reply(discord: &FakeDiscord, model: &FakeModel, request: u64, text: &str) {
    let request = request.to_string();
    let deadline = Instant::now() + patience(WAIT);
    loop {
        let posted = discord.bot_messages(ROOM);
        if posted.iter().any(|message| {
            message["message_reference"]["message_id"] == request.as_str()
                && message["content"] == text
        }) {
            return;
        }
        if Instant::now() >= deadline {
            let turns: Vec<_> = model
                .bodies()
                .into_iter()
                .filter_map(|body| body["messages"].as_array()?.last().cloned())
                .map(|last| (last["role"].clone(), last["content"].clone()))
                .collect();
            panic!(
                "missing linked reply to {request}: {text:?}; posts: {posted:?}; loopback model turns: {turns:?}"
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn windows_hub(omp: &std::path::Path, model: &FakeModel, discord: &FakeDiscord) -> TestHub {
    discord.channel(ROOM, 0, None);
    let mut hub = TestHub::new("");
    let agent = hub.root.join("agent");
    let work = hub.root.join("work");
    for dir in [&agent, &agent.join("extensions"), &work] {
        create_private_dir(dir);
    }
    std::fs::write(
        agent.join("models.yml"),
        models_yml(model.port, &["primary"]),
    )
    .unwrap();
    std::fs::write(agent.join("config.yml"), "startup:\n  setupWizard: false\n").unwrap();
    hub.env.push(("PI_CODING_AGENT_DIR".into(), agent));
    let token = hub.private_file("discord-token", "fake-token");
    hub.write_config(&format!(
        "[hub]\nlanguage = \"en\"\n[update]\ncheck = false\n[omp]\npath = {}\n\
         [sessions]\nruntime = \"headless\"\nextra_flags = [\"--no-skills\", \"--no-rules\", \"--no-context-files\"]\n\
         [lead]\nmodel = \"fake/primary\"\ncwd = {}\nanswers = \"tool\"\neval = \"deny\"\n{}",
        toml_path(omp),
        toml_path(&work),
        discord.config(&token, OWNER, &[ROOM])
    ));
    let bridge = hub.link_bridge();
    assert_eq!(
        std::fs::read(&bridge).unwrap(),
        hub.cli(&["extension"]).stdout
    );
    assert!(!std::fs::symlink_metadata(&bridge).unwrap().is_symlink());
    hub.start();
    hub
}

/// Drive owner operations only through stock OMP's registered tool on authenticated relay
/// requests. A real named-pipe handshake is required both before and after each restart.
#[test]
fn stock_headless_bridge_and_owner_restarts() {
    if !enabled() {
        return;
    }
    let omp = installed_omp();
    let model = FakeModel::start_with_tools(script);
    let discord = FakeDiscord::start();
    let mut hub = windows_hub(&omp, &model, &discord);
    let first = ready_lead(&hub, None);
    let before = hub.until(WAIT, || {
        let s = hub.json(&["status", "--json"]);
        s["omp"].is_object().then_some(s)
    });
    assert_eq!(before["pid"], hub.pid());
    assert!(before["omp"]["error"].is_null(), "{before}");
    assert_eq!(before["omp"]["meets_minimum"], true, "{before}");
    assert_eq!(
        std::fs::canonicalize(before["omp"]["path"].as_str().unwrap()).unwrap(),
        std::fs::canonicalize(&omp).unwrap(),
        "{before}"
    );
    assert!(before["sessions_refused"].is_null(), "{before}");
    assert!(
        model.seen().is_empty(),
        "probing and handshake sent no prompts"
    );
    hub.until(WAIT, || {
        (hub.json(&["status", "discord", "--json"])["healthy"] == true).then_some(())
    });

    discord.say(FakeDiscord::message(ROOM, LEAD_REQUEST, OWNER, LEAD_PROMPT));
    exact_reply(&discord, &model, LEAD_REQUEST, LEAD_ACK);
    let second = ready_lead(&hub, Some(&first));
    assert_same_conversation(&first, &second);
    assert_eq!(hub.json(&["status", "--json"])["pid"], before["pid"]);

    discord.say(FakeDiscord::message(ROOM, HUB_REQUEST, OWNER, HUB_PROMPT));
    exact_reply(&discord, &model, HUB_REQUEST, HUB_ACK);
    // The successor is still running in the same job. Wait only for the original here.
    let mut original = hub.child.take().unwrap();
    assert!(
        hub.until(WAIT, || original.inner_mut().try_wait().unwrap())
            .success(),
        "original hub did not exit cleanly"
    );
    let restarted = hub.until(WAIT, || {
        let s = status(&hub, &["status", "--json"])?;
        (s["pid"].is_u64() && s["pid"] != before["pid"]).then_some(s)
    });
    let successor = HPROCESS::OpenProcess(
        co::PROCESS::SYNCHRONIZE,
        false,
        u32::try_from(restarted["pid"].as_u64().unwrap()).unwrap(),
    )
    .unwrap();
    assert_ne!(restarted["started_ms"], before["started_ms"], "{restarted}");
    assert_eq!(restarted["version"], before["version"], "{restarted}");
    assert!(restarted["config_error"].is_null(), "{restarted}");
    exact_reply(&discord, &model, HUB_REQUEST, HEALTHY);
    let third = ready_lead(&hub, Some(&second));
    assert_same_conversation(&first, &third);
    let health: Value = serde_json::from_slice(&hub.cli(&["health", "--json"]).stdout).unwrap();
    assert!(
        health["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["name"] == "bridge" && c["level"] == "ok"),
        "{health}"
    );
    let source = HUB_REQUEST.to_string();
    let replies: Vec<_> = discord
        .bot_messages(ROOM)
        .into_iter()
        .filter(|m| m["message_reference"]["message_id"] == source.as_str())
        .collect();
    assert_eq!(
        replies.len(),
        2,
        "one acknowledgement and one result: {replies:?}"
    );
    assert!(model.seen().iter().all(|id| id == "primary"));
    hub.request_stop();
    assert_eq!(
        successor.WaitForSingleObject(Some(20_000)).unwrap(),
        co::WAIT::OBJECT_0,
        "replacement hub did not exit after accepting its graceful stop"
    );
    assert!(
        hub.until(WAIT, || original.try_wait().unwrap()).success(),
        "hub job did not exit cleanly"
    );
    assert!(
        hub.try_request(r#"{"v":1,"id":1,"method":"status"}"#)
            .is_none()
    );
}
