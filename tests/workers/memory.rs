use super::*;
use std::fs;
use std::io::ErrorKind;

const ORIGIN: &str = "https://projects.example.invalid/fixtures/shared.git";
const OTHER_ORIGIN: &str = "https://projects.example.invalid/fixtures/other.git";
const BANK: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const FACT: &str = "The public fixture keeps its sample in a.txt.";

fn install_worker_git(worker: &WorkerBox, origin: &Path) {
    let wrapper = worker.root.join("bin/git");
    // Only the worker's clone and fetch are redirected. The hub must see a network-style
    // origin, and a missed rewrite must not cause the fixture to contact the network.
    let script = format!(
        "#!/bin/sh\n\
         PATH=${{PATH#*:}}\n\
         case \"$1\" in\n\
           clone|fetch)\n\
             export GIT_ALLOW_PROTOCOL=file\n\
             set -- -c \"url.{}.insteadOf={ORIGIN}\" \"$@\" ;;\n\
         esac\n\
         exec git \"$@\"\n",
        origin.display()
    );
    fs::write(&wrapper, script).unwrap();
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700)).unwrap();
}

// The real bridge also receives the hub's periodic transport heartbeat. No other
// frame, including a command combined with a ping, may bypass the assertions.
fn memory_frame(bridge: &mut Bridge) -> Value {
    loop {
        let frame = bridge.receive();
        if frame != json!({"v": 1, "id": 0, "item": {"ping": true}}) {
            return frame;
        }
    }
}

fn memory_command(bridge: &mut Bridge, op: &str, session: &Value) -> Value {
    let frame = memory_frame(bridge);
    let cmd = &frame["item"]["cmd"];
    assert_eq!(cmd["op"], op, "{frame}");
    assert_eq!(&cmd["session"], session, "{frame}");
    assert!(cmd["n"].as_u64().is_some_and(|n| n > 0), "{frame}");
    cmd.clone()
}

fn assert_quiet(bridge: &mut Bridge, scenario: &str) {
    let stream = bridge.reader.get_ref();
    let before = stream.read_timeout().unwrap();
    stream
        .set_read_timeout(Some(support::patience(Duration::from_secs(1))))
        .unwrap();
    loop {
        let mut line = String::new();
        match bridge.reader.read_line(&mut line) {
            Err(err) if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => break,
            Err(err) => panic!("{scenario}: bridge read failed: {err}"),
            Ok(0) => panic!("{scenario}: bridge closed"),
            Ok(_) => assert_eq!(
                serde_json::from_str::<Value>(&line).unwrap(),
                json!({"v": 1, "id": 0, "item": {"ping": true}}),
                "{scenario}: unexpected bridge output: {line}"
            ),
        }
    }
    bridge.reader.get_ref().set_read_timeout(before).unwrap();
}

fn assert_no_transfer(source: &mut Bridge, lead: &mut Bridge, scenario: &str) {
    // The watermark has no response. This reply on the same channel proves the source's
    // preceding frame made it through the worker to the hub before the silence check.
    let barrier = source.send("bridge.form", json!({}));
    let reply = memory_frame(source);
    assert_eq!(reply["id"], barrier, "{scenario}: {reply}");
    assert!(reply["ok"].is_object(), "{scenario}: {reply}");
    assert_quiet(source, scenario);
    assert_quiet(lead, scenario);
}

fn memory_rows(db: &rusqlite::Connection) -> Vec<(String, String, i64, String)> {
    db.prepare(
        "SELECT kind, id, version, doc FROM coord \
         WHERE kind IN ('worker-memory-cursor', 'worker-memory-receipt') ORDER BY kind, id",
    )
    .unwrap()
    .query_map([], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
    })
    .unwrap()
    .collect::<Result<_, _>>()
    .unwrap()
}

/// An authenticated worker lane can transfer facts only into its project's idle lead. The hub
/// durably records the import and does not export or save it again when the worker repeats its offer.
#[test]
#[allow(clippy::too_many_lines)]
fn idle_worker_memory_transfers_once_to_the_matching_lead() {
    let (mut hub, repo) = lane_hub("");
    let repo = repo.canonicalize().unwrap();
    git(&repo, &["remote", "set-url", "origin", ORIGIN]);
    let worker = WorkerBox::new(&hub, "box", 22);
    install_worker_git(&worker, &repo.parent().unwrap().join("origin.git"));
    let hub_id = enrol(&hub, &worker, "dev@box", &[]);
    let config = fs::read_to_string(hub.config_path()).unwrap();
    let worker_header = "[workers.box]\n";
    assert!(config.contains(worker_header), "{config}");
    let config = config.replace(
        worker_header,
        &format!("[workers.box]\nmemory_sync = true\nmemory_repos = [\"{ORIGIN}\"]\n"),
    );
    hub.write_config(&format!(
        "{config}\n[sessions]\nmemory_backend = \"mnemopi\"\n[cataly]\nmodel = \"fake/primary\"\ncwd = \"{}\"\nworker_memory = true\n",
        repo.display()
    ));
    start(&mut hub);

    let opened = lane(
        &hub,
        "open",
        &json!({
            "key": "memory", "title": "Project memory", "brief": "Work.",
            "checks": [{ "kind": "command", "argv": ["true"] }],
            "cwd": repo, "worker": "box"
        }),
    )
    .unwrap();
    assert_eq!(opened["outcome"], "started", "{opened}");
    let rec = hub.until(WAIT, || {
        let rec = record(&hub, "memory");
        (rec["state"] == "running" && rec["agent"] == "idle").then_some(rec)
    });
    let source_session = &rec["session_id"];
    let (mut source, welcome) = Bridge::connect(
        &worker.socket(&hub_id),
        json!({
            "ext": 1, "key": worker.bridge_key(source_session), "session": source_session,
            "agent": "main", "memory_version": 1
        }),
    );
    assert_eq!(welcome["role"], "lane", "{welcome}");
    assert_eq!(welcome["memory_role"], "source", "{welcome}");

    let live = hub.until(WAIT, || {
        let view = hub.json(&["chat", "status", "--json"]);
        let live = &view["session"];
        (view["phase"] == "live"
            && live["status"] == "idle"
            && live["fresh"] == true
            && live["input_blocked"] == false)
            .then(|| live.clone())
    });
    let lead_session = &live["session_id"];
    let (mut lead, welcome) = Bridge::connect(
        &hub.socket(),
        json!({
            "ext": 1, "key": bridge_key(&hub.root, lead_session), "session": lead_session,
            "file": live["session_file"], "pid": live["pid"], "agent": "main",
            "idle": true, "memory_version": 1
        }),
    );
    assert_eq!(welcome["role"], "lead", "{welcome}");
    assert_eq!(welcome["memory_role"], "sink", "{welcome}");

    let offer = json!({ "session": source_session, "latest": 1 });
    let db = rusqlite::Connection::open(hub.state().join("cataly.db")).unwrap();
    source.send("bridge.memory", offer.clone());
    let ready = memory_command(&mut lead, "memory.ready", lead_session);
    lead.send(
        "bridge.memory_reply",
        json!({ "n": ready["n"], "ready": true, "bank": BANK }),
    );
    let export = memory_command(&mut source, "memory.export", source_session);
    assert_eq!(export["after"], 0, "{export}");
    assert_eq!(export["through"], 1, "{export}");
    source.send(
        "bridge.memory_reply",
        json!({ "n": export["n"], "next": 1, "records": [{ "seq": 1, "text": FACT }] }),
    );
    let import = memory_command(&mut lead, "memory.import", lead_session);
    assert_eq!(import["bank"], BANK, "{import}");
    assert_eq!(import["text"], FACT, "{import}");
    let receipt = import["id"].as_str().unwrap();
    lead.send(
        "bridge.memory_reply",
        json!({ "n": import["n"], "stored": true }),
    );

    let saved = hub.until(WAIT, || {
        let rows = memory_rows(&db);
        let cursor = rows
            .iter()
            .find(|(kind, _, _, _)| kind == "worker-memory-cursor")?;
        let cursor: Value = serde_json::from_str(&cursor.3).unwrap();
        (cursor["after"] == 1).then_some((rows, cursor))
    });
    let (rows, cursor) = saved;
    assert_eq!(cursor["bank"], BANK, "{cursor}");
    assert_eq!(rows.len(), 2, "{rows:?}");
    let stored = &rows[1];
    assert_eq!(stored.0, "worker-memory-receipt");
    assert_eq!(stored.1, receipt);
    assert_eq!(stored.3, "stored");
    assert!(rows.iter().all(|(_, _, _, doc)| !doc.contains(FACT)));

    // Check another offer after the first quiet window as well: the import task might still
    // hold its single-transfer permit in the moment its final SQLite write becomes visible.
    for _ in 0..2 {
        source.send("bridge.memory", offer.clone());
        assert_no_transfer(&mut source, &mut lead, "already imported watermark");
    }
    assert_eq!(
        memory_rows(&db),
        rows,
        "a replay changed the durable ledger"
    );

    let second = "The fixture's second note has a violet tag.";
    let offer = json!({ "session": source_session, "latest": 2 });
    source.send("bridge.memory", offer.clone());
    let ready = memory_command(&mut lead, "memory.ready", lead_session);
    lead.send(
        "bridge.memory_reply",
        json!({ "n": ready["n"], "ready": true, "bank": BANK }),
    );
    let export = memory_command(&mut source, "memory.export", source_session);
    assert_eq!(export["after"], 1);
    source.send(
        "bridge.memory_reply",
        json!({ "n": export["n"], "next": 2, "records": [{ "seq": 2, "text": second }] }),
    );
    let import = memory_command(&mut lead, "memory.import", lead_session);
    assert_eq!(import["text"], second);
    let lost_id = import["id"].as_str().unwrap();
    // The receiver commits the fact, but does not send the save reply. The next offer
    // must get a native readback request rather than a second save request.
    hub.until(WAIT, || {
        let rows = memory_rows(&db);
        let cursor: Value = serde_json::from_str(&rows.first()?.3).unwrap();
        (cursor["held"] == lost_id).then_some(())
    });
    source.send("bridge.memory", offer);
    let ready = memory_command(&mut lead, "memory.ready", lead_session);
    lead.send(
        "bridge.memory_reply",
        json!({ "n": ready["n"], "ready": true, "bank": BANK }),
    );
    let recovery = memory_command(&mut lead, "memory.confirm", lead_session);
    assert_eq!(recovery["id"], lost_id);
    lead.send(
        "bridge.memory_reply",
        json!({ "n": recovery["n"], "stored": true }),
    );
    let export = memory_command(&mut source, "memory.export", source_session);
    assert_eq!(export["after"], 1);
    source.send(
        "bridge.memory_reply",
        json!({ "n": export["n"], "next": 2, "records": [{ "seq": 2, "text": second }] }),
    );
    let rows = hub.until(WAIT, || {
        let rows = memory_rows(&db);
        let cursor: Value = serde_json::from_str(&rows.first()?.3).unwrap();
        (cursor["after"] == 2).then_some(rows)
    });
    assert_quiet(&mut lead, "confirmed import was not written twice");

    // Placement collapses ports; memory trust must not.
    let different_port = ORIGIN.replace(".invalid/", ".invalid:8443/");
    git(&repo, &["remote", "set-url", "origin", &different_port]);
    source.send(
        "bridge.memory",
        json!({ "session": source_session, "latest": 3 }),
    );
    assert_no_transfer(&mut source, &mut lead, "untrusted Git port");
    assert_eq!(
        memory_rows(&db),
        rows,
        "a different port changed the ledger"
    );

    // A new watermark is not covered by the cursor. The same checkout path alone does not
    // authorize this export if the lead's current Git project differs from the lane's project.
    git(&repo, &["remote", "set-url", "origin", OTHER_ORIGIN]);
    source.send(
        "bridge.memory",
        json!({ "session": source_session, "latest": 3 }),
    );
    assert_no_transfer(&mut source, &mut lead, "different project");
    assert_eq!(
        memory_rows(&db),
        rows,
        "another project changed the durable ledger"
    );
    hub.stop();
}
