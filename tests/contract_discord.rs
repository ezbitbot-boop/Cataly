//! Contract suite, Discord end to end against stock OMP (milestone 2 checks 1, 2 and 7, and the wake
//! measurement of DESIGN 2.3): the hub with intake on the fake Discord (`tests/support/discord.rs`)
//! and the lead on stock OMP with the loopback fake model, in an isolated agent directory. Runs only
//! with `CATALY_CONTRACT_OMP=1` (`CATALY_CONTRACT_OMP_PATH` selects the executable).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

mod support;

use std::time::Duration;

use serde_json::Value;
use support::contract::{enabled, installed_omp};
use support::discord::{FakeDiscord, Gw};
use support::model::{FakeModel, models_yml};
use support::{TestHub, toml_path};

const OWNER: &str = "400000000000000001";
const OTHER: &str = "400000000000000002";
const CH: &str = "600000000000000001";
const OPS: &str = "600000000000000002";
const WAIT: Duration = Duration::from_secs(120);

/// A hub whose lead runs stock OMP on the fake model and whose intake uses the fake Discord.
fn hub(fake: &FakeDiscord, model: &FakeModel, discord_extra: &str) -> TestHub {
    let mut hub = TestHub::new("");
    let agent = hub.root.join("agent");
    let work = hub.root.join("work");
    std::fs::create_dir_all(&agent).unwrap();
    std::fs::create_dir_all(&work).unwrap();
    std::fs::write(
        agent.join("models.yml"),
        models_yml(model.port, &["primary"]),
    )
    .unwrap();
    hub.env.push(("PI_CODING_AGENT_DIR".into(), agent));
    let token = hub.private_file("token", "fake-token");
    fake.channel(CH, 0, None);
    hub.write_config(&format!(
        "[omp]\npath = {}\n[sessions]\nextra_flags = [\"--no-skills\", \"--no-rules\", \"--no-context-files\"]\n\
         [lead]\nmodel = \"fake/primary\"\ncwd = {}\n{}{discord_extra}",
        toml_path(&installed_omp()),
        toml_path(&work),
        fake.config(&token, OWNER, &[CH])
    ));
    hub
}

fn settled(hub: &TestHub) -> Value {
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        let lead = hub.json(&["chat", "status", "--json"]);
        let discord = hub.json(&["status", "discord", "--json"]);
        if lead["phase"] == "live"
            && lead["session"]["status"] == "idle"
            && lead["sent"] == 0
            && lead["waiting"] == 0
            && discord["healthy"] == true
            && discord["counts"]["answers_waiting"] == 0
        {
            return discord;
        }
        if std::time::Instant::now() >= deadline {
            let inbox = hub.json(&["chat", "inbox", "--json"]);
            panic!("not settled within {WAIT:?}: lead {lead}\ndiscord {discord}\ninbox {inbox}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn reference(c: &support::discord::Seen) -> Option<String> {
    c.body["message_reference"]["message_id"]
        .as_str()
        .map(str::to_string)
}

/// A working Discord relay can predate chat configuration. The queued messages must
/// reach stock OMP exactly once without a fourth message or another executable probe.
#[test]
fn configuring_chat_drains_three_waiting_discord_messages() {
    if !enabled() {
        return;
    }
    let fake = FakeDiscord::start();
    let model = FakeModel::start();
    let mut hub = hub(&fake, &model, "");
    let configured = std::fs::read_to_string(hub.config_path()).unwrap();
    let (before, rest) = configured.split_once("[lead]").unwrap();
    let (_, after) = rest.split_once("[discord]").unwrap();
    hub.write_config(&format!("{before}[discord]{after}"));
    hub.start();
    hub.until(WAIT, || {
        let s = hub.json(&["status", "--json"]);
        (s["lead"].is_null()
            && s["omp"]["meets_minimum"] == true
            && hub.json(&["status", "discord", "--json"])["healthy"] == true)
            .then_some(())
    });
    let first = 800_000_000_000_000_101;
    let texts = ["queued-alpha", "queued-beta", "queued-gamma"];
    for (offset, text) in (0..).zip(texts) {
        fake.say(FakeDiscord::message(CH, first + offset, OWNER, text));
    }
    hub.until(WAIT, || {
        (hub.json(&["chat", "status", "--json"])["waiting"] == 3).then_some(())
    });
    assert_eq!(model.seen(), Vec::<String>::new());
    hub.write_config(&configured);
    assert!(hub.cli(&["config", "reload"]).status.success());
    let answers = fake.wait_creates(1, WAIT);
    assert_eq!(reference(&answers[0]), Some((first + 2).to_string()));
    assert_eq!(answers[0].body["content"], "ok");
    let status = settled(&hub);
    assert_eq!(status["counts"]["owed_settled"], 3, "{status}");
    let chat = hub.json(&["chat", "status", "--json"]);
    let file = chat["session"]["session_file"].as_str().unwrap();
    let transcript = std::fs::read_to_string(file).unwrap();
    for text in texts {
        assert_eq!(transcript.matches(text).count(), 1, "{text}");
    }
    assert_eq!(fake.creates().len(), 1);
    assert!(hub.stop().success());
}

/// Checks 1 and 2 with stock OMP, the end-to-end wake latency, RSS with Discord connected and the
/// lead attached, and reconnect to catch-up complete.
#[test]
fn discord_requests_against_stock_omp() {
    if !enabled() {
        return;
    }
    let fake = FakeDiscord::start();
    let model = FakeModel::start();
    let mut hub = hub(&fake, &model, "");
    hub.start();
    settled(&hub);
    // The hub's restart notice is a quiet note: it waits (not counted as waiting) and goes out with
    // the first wake.
    let notes = hub.until(WAIT, || {
        let inbox = hub.json(&["chat", "inbox", "--json"]);
        (!inbox.as_array()?.is_empty()).then_some(inbox)
    });
    assert_eq!(notes.as_array().unwrap().len(), 1, "{notes}");
    assert_eq!(notes[0]["wakes"], false, "{notes}");
    assert!(
        notes[0]["preview"]
            .as_str()
            .unwrap()
            .starts_with("[event] "),
        "{notes}"
    );
    assert_eq!(hub.json(&["chat", "status", "--json"])["notes"], 1);
    let mut id = 800_000_000_000_000_100u64;
    let wakes = 40;
    for n in 0..wakes {
        id += 1;
        fake.say(FakeDiscord::message(CH, id, OWNER, &format!("hello {n}")));
        let created = fake.wait_creates(n + 1, WAIT);
        assert_eq!(reference(&created[n]), Some(id.to_string()));
        assert_eq!(created[n].body["content"], "ok");
        settled(&hub);
        if n == 0 {
            let inbox = hub.json(&["chat", "inbox", "--json"]);
            assert_eq!(
                inbox,
                serde_json::json!([]),
                "the restart notice went out with the first wake"
            );
        }
    }
    let s = settled(&hub);
    assert_eq!(s["counts"]["owed_settled"], wakes, "{s}");
    assert_eq!(fake.calls("PUT", "/reactions/%E2%8F%B3/").len(), wakes);
    fake.wait(WAIT, |f| {
        (f.calls("PUT", "/reactions/%E2%9C%85/").len() == wakes).then_some(())
    });
    // Check 2: a second message while the lead works is a follow-up answered after the first. The
    // lead works once the model has the slow request: the session status reads `unknown` during a
    // turn (no fresh readback, HOST req. 36), so it cannot tell.
    let (slow, next) = (id + 1, id + 2);
    let asked = model.seen().len();
    fake.say(FakeDiscord::message(CH, slow, OWNER, "SLOW please"));
    hub.until(WAIT, || (model.seen().len() > asked).then_some(()));
    fake.say(FakeDiscord::message(CH, next, OWNER, "and then this"));
    let created = fake.wait_creates(wakes + 2, WAIT);
    assert_eq!(reference(&created[wakes]), Some(slow.to_string()));
    assert_eq!(reference(&created[wakes + 1]), Some(next.to_string()));
    settled(&hub);
    // Reconnects: each op 7 is resumed and caught up.
    for n in 0..5 {
        fake.gw(Gw::Op7);
        fake.wait_connections(n + 2, WAIT);
        settled(&hub);
    }
    let stats = hub.json(&["status", "stats", "--json"]);
    eprintln!(
        "MEASURE discord_wake={} catch_up={} rss_discord_lead={} hub_wake={} agent_start={}",
        stats["discord_wake_latency"],
        stats["discord_catch_up_latency"],
        stats["rss_bytes"],
        stats["wake_latency"],
        stats["agent_start_latency"]
    );
    assert!(
        stats["discord_wake_latency"]["count"].as_u64().unwrap() >= u64::try_from(wakes).unwrap()
    );
    assert!(hub.stop().success());
}

/// A missing literal tag must not fall back to a different catalog entry. Check what OMP actually
/// sends to the provider after each panel submission, including a valid tag on the same model.
#[test]
fn model_picker_requires_an_exact_catalog_id_in_stock_omp() {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt as _;

    if !enabled() {
        return;
    }
    let fake = FakeDiscord::start();
    let model = FakeModel::start();
    fake.channel(OPS, 0, None);
    let extra = format!(
        "guild = \"{}\"\n[hub]\nlanguage = \"en\"\n[destinations.cataly-ops]\nkind = \"discord\"\nchannel = \"{OPS}\"\n",
        support::discord::GUILD
    );
    let mut hub = hub(&fake, &model, &extra);
    std::fs::write(
        hub.root.join("agent/models.yml"),
        models_yml(
            model.port,
            &["primary", "secondary", "secondary:7b", "Secondary:7b"],
        ),
    )
    .unwrap();
    let path = hub.config_path();
    #[cfg(unix)]
    std::fs::set_permissions(
        path.parent().unwrap(),
        std::fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    hub.start();
    settled(&hub);
    let panel_id = fake.wait(WAIT, |f| {
        f.bot_messages(OPS)
            .into_iter()
            .find(|m| m["flags"] == 1 << 15)
            .and_then(|m| m["id"].as_str().map(str::to_owned))
    });
    let submit = |selector: &str| {
        support::panel_models::apply_manual(&fake, OPS, OWNER, &panel_id, "Cataly", selector)
    };
    let next_request_model = |source: u64, text: &str| {
        fake.say(FakeDiscord::message(CH, source, OWNER, text));
        let id = source.to_string();
        fake.wait(WAIT, |f| {
            f.creates()
                .into_iter()
                .find(|c| reference(c).as_deref() == Some(id.as_str()))
        });
        settled(&hub);
        model.seen().pop().expect("the provider answered this turn")
    };

    let invalid = hub.cli(&["chat", "model", "fake/secondary:missing:high", "--json"]);
    assert!(!invalid.status.success(), "{invalid:?}");
    assert_eq!(
        next_request_model(800_000_000_000_000_250, "after invalid CLI selection"),
        "primary"
    );

    let original = std::fs::read_to_string(&path).unwrap();
    let refusal = submit("fake/secondary:14b");
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        original,
        "{refusal}"
    );
    assert_eq!(
        next_request_model(800_000_000_000_000_251, "after missing tag"),
        "primary",
        "{refusal}"
    );

    for (source, model_id) in [
        (800_000_000_000_000_252, "secondary:7b"),
        (800_000_000_000_000_253, "Secondary:7b"),
    ] {
        let selector = format!("fake/{model_id}");
        let accepted = submit(&selector);
        let saved: toml::Value = toml::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(
            saved["lead"]["model"].as_str(),
            Some(selector.as_str()),
            "{accepted}"
        );
        assert_eq!(
            next_request_model(source, &selector),
            model_id,
            "{accepted}"
        );
    }
    assert!(hub.stop().success());
}

/// A model selected before the first turn must survive a restart even when stock OMP
/// has not created a transcript yet. Assigning a category must not send a dummy prompt.
#[test]
fn category_assignment_starts_on_the_selected_model_in_stock_omp() {
    use support::discord::GUILD;
    use support::panel_models::{callback, original_edit};
    const CATEGORY: &str = "700000000000000001";
    const ROOM: &str = "600000000000000003";
    if !enabled() {
        return;
    }
    let fake = FakeDiscord::start();
    let model = FakeModel::start();
    fake.channel(OPS, 0, None);
    fake.named(CATEGORY, "Development", 4, GUILD);
    fake.in_category(ROOM, "development", CATEGORY);
    let extra = format!(
        "guild = \"{GUILD}\"\nhome = \"{CH}\"\n[work]\nmodel = \"fake/secondary\"\n\
         [destinations.cataly-ops]\nkind = \"discord\"\nchannel = \"{OPS}\"\n"
    );
    let mut hub = hub(&fake, &model, &extra);
    std::fs::write(
        hub.root.join("agent/models.yml"),
        models_yml(model.port, &["primary", "secondary"]),
    )
    .unwrap();
    let path = hub.config_path();
    hub.write_config(&std::fs::read_to_string(&path).unwrap().replace(
        &format!("channels = [\"{CH}\"]"),
        &format!("channels = [\"{CH}\", \"{ROOM}\"]"),
    ));
    #[cfg(unix)]
    std::fs::set_permissions(
        path.parent().unwrap(),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .unwrap();
    hub.start();
    settled(&hub);
    // Stock OMP only persists the lead's transcript after a turn. Keep the desk unused.
    let home = 800_000_000_000_000_259;
    fake.say(FakeDiscord::message(CH, home, OWNER, "hello Cataly"));
    fake.wait(WAIT, |f| {
        f.creates()
            .into_iter()
            .find(|c| reference(c) == Some(home.to_string()))
    });
    settled(&hub);
    let panel = fake.wait(WAIT, |f| {
        f.bot_messages(OPS)
            .into_iter()
            .find(|m| m["flags"] == 1 << 15)
            .and_then(|m| m["id"].as_str().map(str::to_owned))
    });
    let opened = callback(&fake, || fake.press(OWNER, OPS, &panel, "ops:desk"));
    let mut menu = original_edit(&fake, &opened);
    for choice in [CATEGORY, "fake/secondary"] {
        let select = &menu["components"][0]["components"][0];
        let picked = callback(&fake, || {
            fake.interact(
                OWNER, OPS, menu["id"].as_str().unwrap(), 3,
                &serde_json::json!({"component_type":3,"custom_id":select["custom_id"],"values":[choice]}),
            );
        });
        menu = original_edit(&fake, &picked);
    }
    assert!(
        std::fs::read_to_string(path)
            .unwrap()
            .contains("answer_work"),
        "{menu}"
    );
    assert!(hub.stop().success());
    hub.start();
    settled(&hub);
    // OMP can make multiple provider calls for a turn, including the lead's restart notice.
    let before = model.seen();
    assert!(
        !before.is_empty() && before.iter().all(|m| m == "primary"),
        "{before:?}"
    );
    let id = 800_000_000_000_000_260;
    fake.say(FakeDiscord::message(ROOM, id, OWNER, "first category turn"));
    fake.wait(WAIT, |f| {
        f.creates()
            .into_iter()
            .find(|c| reference(c) == Some(id.to_string()))
    });
    let requests = model.bodies();
    let mut turns = requests
        .iter()
        .filter(|body| body["messages"].to_string().contains("first category turn"));
    assert_eq!(
        turns.next().expect("category request")["model"],
        "secondary"
    );
    assert!(turns.all(|body| body["model"] == "secondary"));
    assert!(hub.stop().success());
}

/// Check 7 with stock OMP: the `ask` tool's question (structured questions over rpc-ui) is posted
/// with buttons; a press by someone else is refused; the owner's press answers OMP, and the turn's
/// final answer is posted.
#[test]
fn ask_tool_answered_from_discord() {
    if !enabled() {
        return;
    }
    let fake = FakeDiscord::start();
    let model = FakeModel::start();
    let mut hub = hub(&fake, &model, "form_default_after = \"10m\"\n");
    hub.start();
    settled(&hub);
    let source = 800_000_000_000_000_201u64;
    fake.say(FakeDiscord::message(CH, source, OWNER, "ASK me something"));
    let q = fake.wait(WAIT, |f| {
        f.bot_messages(CH)
            .into_iter()
            .find(|m| m["components"].as_array().is_some_and(|c| !c.is_empty()))
    });
    assert!(
        q["content"].as_str().unwrap().contains("Pick a color"),
        "{q}"
    );
    let qid = q["id"].as_str().unwrap();
    let blue = q["components"][0]["components"][1]["custom_id"]
        .as_str()
        .unwrap();
    fake.press(OTHER, CH, qid, blue);
    let refusal = fake.wait(WAIT, |f| f.calls("POST", "/callback").into_iter().next());
    assert_eq!(refusal.body["type"], 4);
    fake.press(OWNER, CH, qid, blue);
    let answer = fake.wait(WAIT, |f| {
        f.creates()
            .into_iter()
            .find(|c| reference(c) == Some(source.to_string()))
    });
    assert_eq!(answer.body["content"], "ok");
    let lead = hub.json(&["chat", "status", "--json"]);
    assert!(
        lead["session"]["dialogs"].as_array().unwrap().is_empty(),
        "{lead}"
    );
    assert!(hub.stop().success());
}

/// Measurement (DESIGN 2.3): hub RSS with Discord connected, the lead attached and every owner job
/// kind live (`github` and `pr` on the fake `gh`, `quota` on stock OMP, `backup` on a local tree,
/// `health`, `items`, `pressure`), idle 10 s after one answered request.
#[cfg(unix)] // observes the shell gh stand-in used by the PR job
#[test]
fn rss_with_discord_lead_and_owner_jobs() {
    if !enabled() {
        return;
    }
    let fake = FakeDiscord::start();
    let model = FakeModel::start();
    let probe = TestHub::new("");
    let gh = probe.install_fake("gh");
    let tree = probe.root.join("tree");
    std::fs::create_dir_all(&tree).unwrap();
    let git = std::process::Command::new("git")
        .args(["init", "-q"])
        .current_dir(&tree)
        .env("HOME", &probe.root)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .status()
        .unwrap();
    assert!(git.success());
    let watched = probe.private_file("watched", "x");
    let jobs = format!(
        "\n[jobs.gh]\nkind = \"github\"\ngh = \"{gh}\"\nnotifications = false\nlogin = \"me\"\n\
         repos = [{{ repo = \"o/r\", authors = [\"me\"] }}]\n\
         [jobs.pr]\nkind = \"pr\"\ngh = \"{gh}\"\nlogin = \"me\"\n\
         [jobs.q]\nkind = \"quota\"\n\
         [jobs.bk]\nkind = \"backup\"\ndir = \"{}\"\nname = \"Backup\"\nemail = \"b@example.org\"\n\
         [jobs.h]\nkind = \"health\"\nfiles = [{{ path = \"{}\", max_age = \"1h\" }}]\n\
         [jobs.mail]\nkind = \"items\"\nargv = [\"echo\", \"one\"]\n\
         [jobs.host]\nkind = \"pressure\"\n",
        tree.display(),
        watched.display(),
        gh = gh.display()
    );
    let mut hub = hub(&fake, &model, &jobs);
    hub.start();
    settled(&hub);
    fake.say(FakeDiscord::message(
        CH,
        800_000_000_000_000_300,
        OWNER,
        "hello",
    ));
    fake.wait_creates(1, WAIT);
    settled(&hub);
    std::thread::sleep(Duration::from_secs(10));
    let listed = hub.json(&["status", "jobs", "--json"]).to_string();
    for name in ["gh", "pr", "q", "bk", "h", "mail", "host"] {
        assert!(listed.contains(&format!("\"{name}\"")), "{listed}");
    }
    let stats = hub.json(&["status", "stats", "--json"]);
    eprintln!("MEASURE rss_discord_lead_owner_jobs={}", stats["rss_bytes"]);
    assert!(hub.stop().success());
}
