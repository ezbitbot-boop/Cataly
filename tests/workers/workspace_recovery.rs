use super::*;
use std::os::unix::fs::MetadataExt as _;

/// A failed first open has an allocated directory but no lane row. Retrying the same request
/// must recognize that allocation after hub restart, preserving its identity and contents.
fn retry_allocated_workspace(
    hub: &mut TestHub,
    lanes: &Path,
    input: &Value,
    after_stop: impl FnOnce(),
) {
    let key = input["key"].as_str().unwrap();
    assert!(record(hub, key).is_null());
    let work = lanes.join(key).join("work");
    assert!(fs::read_dir(&work).unwrap().next().is_none(), "{work:?}");
    let inode = fs::metadata(&work).unwrap().ino();
    let sentinel = work.join("retained.txt");
    fs::write(&sentinel, "retained after failed open").unwrap();
    assert!(hub.stop().success());
    after_stop();
    start(hub);

    let mut local = input.clone();
    let fields = local.as_object_mut().unwrap();
    fields.remove("workspace");
    fields.remove("worker");
    local["cwd"] = json!(hub.root.join("home"));
    let refused = lane(hub, "open", &local).unwrap_err();
    assert!(
        refused.contains(key) && refused.contains("pending empty workspace"),
        "{refused}"
    );

    let refused = if let Some(path) = input["request_file"].as_str() {
        let initial = fs::read(path).unwrap();
        fs::write(path, "A different brief in the same file.").unwrap();
        let error = lane(hub, "open", input).unwrap_err();
        fs::write(path, initial).unwrap();
        error
    } else {
        let mut different = input.clone();
        different["request"] = json!("A different request for the same key.");
        lane(hub, "open", &different).unwrap_err()
    };
    assert!(
        refused.contains(key) && refused.contains("workspace"),
        "{refused}"
    );
    assert!(record(hub, key).is_null());
    assert_eq!(lane(hub, "open", input).unwrap()["outcome"], "started");
    workspace_dir(&running(hub, key), lanes, key);
    assert_eq!(fs::metadata(&work).unwrap().ino(), inode);
    assert_eq!(
        fs::read_to_string(sentinel).unwrap(),
        "retained after failed open"
    );
    assert_eq!(fs::read_dir(lanes).unwrap().count(), 1);
}

#[cfg(debug_assertions)]
#[test]
fn empty_workspace_retries_after_its_committed_worker_reply_is_lost() {
    let mut hub = workspace_hub(None);
    let worker = WorkerBox::new(&hub, "box", 22);
    let hub_id = enrol(&hub, &worker, "dev@box", &[]);
    let env = fs::read_to_string(worker.data_file("")).unwrap();
    fs::write(
        worker.data_file(""),
        format!("{env}CATALY_FAULT=worker_after_empty_workspace\n"),
    )
    .unwrap();
    start(&mut hub);

    let input = open_input("lost-reply");
    lane(&hub, "open", &input).unwrap_err();
    retry_allocated_workspace(&mut hub, &worker_lanes(&worker, &hub_id), &input, || {
        fs::write(worker.data_file(""), env).unwrap();
    });
    assert!(hub.stop().success());
}

#[cfg(debug_assertions)]
#[test]
fn empty_workspace_is_held_after_a_hub_stop_before_its_first_spawn() {
    let mut hub = workspace_hub(None);
    let worker = WorkerBox::new(&hub, "box", 22);
    let hub_id = enrol(&hub, &worker, "dev@box", &[]);
    hub.env.push((
        "CATALY_FAULT".into(),
        "lane_after_empty_workspace_save".into(),
    ));
    start(&mut hub);
    let key = "interrupted-open";
    let input = open_input(key);
    lane(&hub, "open", &input).unwrap_err();
    assert!(!hub.wait_exit(WAIT).success());
    hub.env.retain(|(key, _)| key != "CATALY_FAULT");
    start(&mut hub);
    let held = hub.until(WAIT, || {
        let rec = record(&hub, key);
        (rec["state"] == "held").then_some(rec)
    });
    assert_eq!(held["continue_with"], "open", "{held}");
    assert!(held["session_id"].is_null(), "{held}");
    let path = workspace_dir(&held, &worker_lanes(&worker, &hub_id), key);
    let reopened = lane(&hub, "open", &input).unwrap();
    assert_eq!(reopened["outcome"], "started", "{reopened}");
    assert_eq!(running(&hub, key)["cwd"], json!(path));
    assert!(hub.stop().success());
}

#[cfg(debug_assertions)]
#[test]
fn empty_workspace_retries_after_losing_proof_that_omp_never_spawned() {
    let mut hub = workspace_hub(None);
    let worker = WorkerBox::new(&hub, "box", 22);
    let hub_id = enrol(&hub, &worker, "dev@box", &[]);
    let env = fs::read_to_string(worker.data_file("")).unwrap();
    fs::write(
        worker.data_file(""),
        format!("{env}CATALY_FAULT=worker_after_workspace_not_spawned\n"),
    )
    .unwrap();
    let omp = worker.root.join("bin/omp");
    let saved_omp = omp.with_file_name("omp-saved");
    fs::rename(&omp, &saved_omp).unwrap();
    start(&mut hub);

    let key = "lost-spawn-proof";
    let mut input = open_input(key);
    input["request_id"] = json!(key);
    lane(&hub, "open", &input).unwrap_err();
    let held = record(&hub, key);
    assert_eq!(held["state"], "held", "{held}");
    assert!(held["session_id"].is_null(), "{held}");
    let lanes = worker_lanes(&worker, &hub_id);
    let work = workspace_dir(&held, &lanes, key);
    let attempt = fs::read_dir(lanes.parent().unwrap().join("attempts"))
        .unwrap()
        .map(|file| file.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "json"))
        .expect("the worker's durable attempt receipt");
    let proof: Value = serde_json::from_slice(&fs::read(&attempt).unwrap()).unwrap();
    assert_eq!(proof["ended"]["exit"], "not_spawned", "{proof}");
    let db = rusqlite::Connection::open(hub.state().join("cataly.db")).unwrap();
    let cleanup: String = db
        .query_row(
            "SELECT json_extract(record, '$.startup_cleanup') FROM lanes WHERE key = ?1",
            [key],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(cleanup, "unknown");
    assert!(hub.stop().success());
    fs::rename(saved_omp, omp).unwrap();
    fs::write(worker.data_file(""), env).unwrap();
    start(&mut hub);

    let retried = lane(&hub, "open", &input).unwrap();
    assert_eq!(retried["outcome"], "started", "{retried}");
    workspace_dir(&running(&hub, key), &lanes, key);
    assert!(work.exists());
    assert!(hub.stop().success());
}

#[test]
fn empty_workspace_retries_after_the_first_lane_record_save_fails() {
    let mut hub = workspace_hub(None);
    let worker = WorkerBox::new(&hub, "box", 22);
    let hub_id = enrol(&hub, &worker, "dev@box", &[]);
    start(&mut hub);
    let db = rusqlite::Connection::open(hub.state().join("cataly.db")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_initial_save BEFORE INSERT ON lanes WHEN NEW.key = 'save-fail' \
         BEGIN SELECT RAISE(ABORT, 'fixture rejected lane record'); END;",
    )
    .unwrap();

    let mut input = open_input("save-fail");
    let brief = hub.root.join("brief.txt");
    fs::write(&brief, "Work from this saved brief.").unwrap();
    input.as_object_mut().unwrap().remove("request");
    input["request_file"] = json!(brief);
    let why = lane(&hub, "open", &input).unwrap_err();
    assert!(why.contains("fixture rejected lane record"), "{why}");
    retry_allocated_workspace(&mut hub, &worker_lanes(&worker, &hub_id), &input, || {
        db.execute_batch("DROP TRIGGER reject_initial_save")
            .unwrap();
    });
    assert!(hub.stop().success());
}

#[test]
fn empty_workspace_reopen_cannot_start_omp_in_a_replacement_directory() {
    let mut hub = workspace_hub(None);
    let worker = WorkerBox::new(&hub, "box", 22);
    let hub_id = enrol(&hub, &worker, "dev@box", &[]);
    start(&mut hub);

    let key = "replaced-dir";
    lane(&hub, "open", &open_input(key)).unwrap();
    let before = running(&hub, key);
    let work = workspace_dir(&before, &worker_lanes(&worker, &hub_id), key);
    let launches = worker.tokens(&before["session_id"]);
    assert_eq!(launches.len(), 1);
    let close = json!({ "key": key, "note": "done" });
    hub.until(WAIT, || match lane(&hub, "close", &close) {
        Ok(result) => Some(result),
        Err(why) if why.contains("undelivered or the work session is busy") => None,
        Err(why) => panic!("close failed: {why}"),
    });

    let original = work.with_file_name("original-work");
    fs::write(work.join("original.txt"), "original data").unwrap();
    fs::rename(&work, &original).unwrap();
    fs::create_dir(&work).unwrap();
    fs::write(work.join("user.txt"), "unrelated data").unwrap();
    let reply = lane(&hub, "reopen", &json!({ "key": key })).unwrap();

    assert!(reply.as_str().unwrap().starts_with("held:"), "{reply}");
    assert_eq!(record(&hub, key)["live"], false);
    assert_eq!(worker.tokens(&before["session_id"]), launches);
    assert_eq!(
        fs::read_to_string(original.join("original.txt")).unwrap(),
        "original data"
    );
    assert_eq!(
        fs::read_to_string(work.join("user.txt")).unwrap(),
        "unrelated data"
    );
    assert!(hub.stop().success());
}

#[cfg(debug_assertions)]
fn hide_exit_proof(
    hub: &mut TestHub,
    lanes: &Path,
    op: &str,
    request: &Value,
) -> (PathBuf, PathBuf) {
    lane(hub, op, request).unwrap_err();
    assert!(!hub.wait_exit(WAIT).success());
    hub.env.retain(|(key, _)| key != "CATALY_FAULT");

    // The child of the lost stream has ended, but the hub must hold if its proof is unreadable.
    let attempts = lanes.parent().unwrap().join("attempts");
    let attempt = fs::read_dir(attempts)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "json"))
        .expect("the worker's published attempt record");
    hub.until(WAIT, || {
        let recorded: Value = serde_json::from_slice(&fs::read(&attempt).ok()?).ok()?;
        (recorded["ended"]["state"] == "reaped").then_some(())
    });
    let proof = attempt.with_extension("saved");
    fs::rename(&attempt, &proof).unwrap();
    start(hub);
    // Let restart recovery observe the missing proof before the caller restores it.
    let key = json!({ "key": request["key"] });
    hub.until(WAIT, || {
        lane(hub, "history", &key)
            .ok()?
            .to_string()
            .contains("writer's exit is unconfirmed")
            .then_some(())
    });
    (attempt, proof)
}

#[cfg(debug_assertions)]
#[test]
fn empty_workspace_close_holds_until_worker_exit_can_be_proven() {
    let mut hub = workspace_hub(None);
    let worker = WorkerBox::new(&hub, "box", 22);
    let hub_id = enrol(&hub, &worker, "dev@box", &[]);
    hub.env
        .push(("CATALY_FAULT".into(), "lane_after_close_intent".into()));
    start(&mut hub);

    let key = "unconfirmed-exit";
    lane(&hub, "open", &open_input(key)).unwrap();
    let before = running(&hub, key);
    let lanes = worker_lanes(&worker, &hub_id);
    let sentinel = workspace_dir(&before, &lanes, key).join("retain.txt");
    fs::write(&sentinel, "keep this").unwrap();
    let close = json!({ "key": key, "note": "done" });
    let (attempt, proof) = hide_exit_proof(&mut hub, &lanes, "close", &close);
    let why = lane(&hub, "close", &close).unwrap_err();
    assert!(why.contains("writer's exit is unconfirmed"), "{why}");
    let held = record(&hub, key);
    assert_eq!(held["state"], "closing", "{held}");
    assert!(held["continue_with"].is_null(), "{held}");
    assert_eq!(held["session_id"], before["session_id"]);
    let reopened = lane(&hub, "reopen", &json!({ "key": key })).unwrap();
    assert!(
        reopened
            .as_str()
            .unwrap()
            .contains("finish the recorded close"),
        "{reopened}"
    );
    assert_eq!(record(&hub, key)["live"], false);
    assert_eq!(fs::read_to_string(&sentinel).unwrap(), "keep this");

    fs::rename(&proof, &attempt).unwrap();
    lane(&hub, "close", &close).unwrap();
    let closed = record(&hub, key);
    assert_eq!(closed["state"], "closed", "{closed}");
    assert_eq!(closed["session_file"], before["session_file"]);
    assert_eq!(fs::read_to_string(sentinel).unwrap(), "keep this");
    assert!(hub.stop().success());
}

#[cfg(debug_assertions)]
#[test]
fn empty_workspace_reopen_preserves_a_stop_with_unconfirmed_exit() {
    let mut hub = workspace_hub(None);
    let worker = WorkerBox::new(&hub, "box", 22);
    let hub_id = enrol(&hub, &worker, "dev@box", &[]);
    hub.env
        .push(("CATALY_FAULT".into(), "lane_after_close_intent".into()));
    start(&mut hub);

    let key = "pending-stop";
    let reason = "waiting for review";
    let stop = json!({ "key": key, "reason": reason });
    lane(&hub, "open", &open_input(key)).unwrap();
    let before = running(&hub, key);
    let launches = worker.tokens(&before["session_id"]);
    assert_eq!(launches.len(), 1);
    let lanes = worker_lanes(&worker, &hub_id);
    let (attempt, proof) = hide_exit_proof(&mut hub, &lanes, "stop", &stop);
    let why = lane(&hub, "stop", &stop).unwrap_err();
    assert!(why.contains("writer's exit is unconfirmed"), "{why}");

    let reopen = json!({ "key": key });
    let refused = lane(&hub, "reopen", &reopen).unwrap();
    let held = record(&hub, key);
    assert_eq!(held["state"], "held", "{held}");
    assert_eq!(held["continue_with"], "close", "{held}");
    assert_eq!(held["reason"], reason, "{held}");
    assert_eq!(held["resume_condition"], "explicit reopen", "{held}");
    assert_eq!(held["run_id"], before["run_id"], "{held}");
    assert_eq!(held["live"], false, "{held}");
    assert_eq!(worker.tokens(&before["session_id"]), launches);
    assert!(
        refused
            .as_str()
            .unwrap()
            .contains("finish the recorded close"),
        "{refused}"
    );

    fs::rename(&proof, &attempt).unwrap();
    let result = lane(&hub, "close", &json!({ "key": key, "note": "done" })).unwrap();
    assert_eq!(result, "closed parked");
    let parked = record(&hub, key);
    assert_eq!(parked["outcome"], "parked", "{parked}");
    assert!(
        parked["receipt"]
            .as_array()
            .unwrap()
            .contains(&json!(format!("reason: {reason}"))),
        "{parked}"
    );

    lane(&hub, "reopen", &reopen).unwrap();
    let reopened = running(&hub, key);
    assert_eq!(reopened["session_id"], before["session_id"]);
    assert_eq!(reopened["session_file"], before["session_file"]);
    assert_ne!(reopened["run_id"], before["run_id"]);
    assert!(hub.stop().success());
}

fn install_drop_on_eof_omp(worker: &WorkerBox, hub_id: &str) -> PathBuf {
    let bin = worker.root.join("bin");
    let ctl = bin.join("drop-ctl");
    fs::create_dir_all(&ctl).unwrap();
    fs::rename(bin.join("omp"), bin.join("omp-real")).unwrap();
    let host_env = worker.data_file("");
    let serve_lock = worker
        .root
        .join(format!("state/cataly/worker/{hub_id}/serve.lock"));
    let script = format!(
        "#!/bin/sh\n\
         real=\"$(dirname \"$0\")/omp-real\"\n\
         ctl=\"$(dirname \"$0\")/drop-ctl\"\n\
         is_rpc=no\n\
         for arg do\n\
             [ \"$arg\" = \"rpc-ui\" ] && is_rpc=yes\n\
         done\n\
         if [ \"$is_rpc\" = \"yes\" ]; then\n\
             \"$real\" \"$@\"\n\
             status=$?\n\
             if mv \"$ctl/arm\" \"$ctl/armed-$$\" 2>/dev/null; then\n\
                 mv '{}' '{}.down'\n\
                 echo \"$$\" >> \"$ctl/orphans\"\n\
                 kill -KILL \"$(cat '{}')\"\n\
                 while [ ! -f \"$ctl/release\" ]; do sleep 0.05; done\n\
             fi\n\
             exit \"$status\"\n\
         fi\n\
         exec \"$real\" \"$@\"\n",
        host_env.display(),
        host_env.display(),
        serve_lock.display(),
    );
    let omp = bin.join("omp");
    fs::write(&omp, script).unwrap();
    fs::set_permissions(&omp, std::fs::Permissions::from_mode(0o700)).unwrap();
    ctl
}

fn drop_during_close(hub: &TestHub, ctl: &Path, op: &str, request: &Value) {
    fs::write(ctl.join("arm"), "").unwrap();
    let why = hub.until(WAIT, || match lane(hub, op, request) {
        Ok(done) => panic!("{op} unexpectedly succeeded without exit proof: {done}"),
        Err(why) if why.contains("undelivered or the work session is busy") => None,
        Err(why) => Some(why),
    });
    assert!(why.contains("writer's exit is unconfirmed"), "{why}");
}

fn wait_orphans_gone(hub: &TestHub, ctl: &Path) {
    let orphans = fs::read_to_string(ctl.join("orphans")).unwrap_or_default();
    for pid in orphans.lines().map(str::trim).filter(|l| !l.is_empty()) {
        hub.until(WAIT, || {
            let alive = Command::new("kill")
                .args(["-0", pid])
                .stderr(Stdio::null())
                .status()
                .unwrap()
                .success();
            (!alive).then_some(())
        });
    }
}

fn release_orphans_and_reconnect(hub: &TestHub, worker: &WorkerBox, ctl: &Path, name: &str) {
    fs::write(ctl.join("release"), "").unwrap();
    wait_orphans_gone(hub, ctl);
    let env = worker.data_file("");
    fs::rename(worker.data_file(".down"), env).unwrap();
    let doctor = hub.cli(&["worker", "doctor", name]);
    assert!(doctor.status.success(), "{doctor:?}");
}

fn assert_pending_close_holds_while_writer_runs(
    hub: &TestHub,
    worker: &WorkerBox,
    running_session: &Value,
) {
    fs::rename(worker.data_file(".down"), worker.data_file("")).unwrap();
    assert!(hub.cli(&["worker", "doctor", "box"]).status.success());
    hub.until(WAIT, || {
        (worker.tokens(running_session).len() >= 2).then_some(())
    });
    let running_back = running(hub, "box-running");
    assert_eq!(record(hub, "box-closing")["state"], "closing");
    let history_key = json!({ "key": "box-closing" });
    let history_len = lane(hub, "history", &history_key)
        .unwrap()
        .as_array()
        .unwrap()
        .len();
    lane(
        hub,
        "send",
        &json!({ "key": "box-running", "text": "nudge another sweep" }),
    )
    .unwrap();
    hub.until(WAIT, || {
        remote_text(&running_back)
            .contains("nudge another sweep")
            .then_some(())
    });
    assert_eq!(
        lane(hub, "history", &history_key)
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        history_len
    );
    assert_eq!(record(hub, "other-closing")["state"], "closing");
}

#[test]
fn empty_workspace_pending_close_finishes_on_worker_reconnect_after_exit_proof() {
    let mut hub = workspace_hub(None);
    let worker = WorkerBox::new(&hub, "box", 22);
    let other = WorkerBox::new(&hub, "other", 22);
    let hub_id = enrol(&hub, &worker, "dev@box", &["--work", "3"]);
    let other_hub_id = enrol(&hub, &other, "dev@other", &[]);
    let box_ctl = install_drop_on_eof_omp(&worker, &hub_id);
    let other_ctl = install_drop_on_eof_omp(&other, &other_hub_id);
    start(&mut hub);

    let mut other_open = open_input("other-closing");
    other_open["worker"] = json!("other");
    lane(&hub, "open", &other_open).unwrap();
    let other_before = hub.until(WAIT, || {
        let rec = record(&hub, "other-closing");
        (rec["live"] == true && rec["state"] == "running").then_some(rec)
    });
    let other_sentinel = Path::new(other_before["cwd"].as_str().unwrap()).join("retain.txt");
    fs::write(&other_sentinel, "keep other").unwrap();
    fs::write(other_ctl.join("release"), "").unwrap();
    drop_during_close(
        &hub,
        &other_ctl,
        "close",
        &json!({ "key": "other-closing", "note": "other done" }),
    );
    wait_orphans_gone(&hub, &other_ctl);

    lane(&hub, "open", &open_input("box-running")).unwrap();
    let running_before = running(&hub, "box-running");
    lane(&hub, "open", &open_input("box-closing")).unwrap();
    let closing_before = running(&hub, "box-closing");
    let box_lanes = worker_lanes(&worker, &hub_id);
    let closing_sentinel =
        workspace_dir(&closing_before, &box_lanes, "box-closing").join("retain.txt");
    fs::write(&closing_sentinel, "keep this").unwrap();

    drop_during_close(
        &hub,
        &box_ctl,
        "close",
        &json!({ "key": "box-closing", "note": "done" }),
    );
    let stored_closing = stored_lane(&hub, "box-closing");
    assert_eq!(stored_closing["state"], "closing", "{stored_closing}");
    assert!(stored_closing["lost"].is_null(), "{stored_closing}");

    assert_pending_close_holds_while_writer_runs(&hub, &worker, &running_before["session_id"]);

    // Also leave a pending stop on box, then let both writers exit and reconnect box once.
    lane(&hub, "open", &open_input("box-stopping")).unwrap();
    let stopping_before = running(&hub, "box-stopping");
    let stopping_sentinel =
        workspace_dir(&stopping_before, &box_lanes, "box-stopping").join("retain.txt");
    fs::write(&stopping_sentinel, "keep stopped").unwrap();
    drop_during_close(
        &hub,
        &box_ctl,
        "stop",
        &json!({ "key": "box-stopping", "reason": "pause for review" }),
    );
    assert!(stored_lane(&hub, "box-stopping")["lost"].is_null());

    release_orphans_and_reconnect(&hub, &worker, &box_ctl, "box");

    let closed = hub.until(WAIT, || {
        let rec = record(&hub, "box-closing");
        (rec["state"] == "closed").then_some(rec)
    });
    assert_eq!(closed["outcome"], "completed", "{closed}");
    let parked = hub.until(WAIT, || {
        let rec = record(&hub, "box-stopping");
        (rec["state"] == "closed").then_some(rec)
    });
    assert_eq!(parked["outcome"], "parked", "{parked}");
    running(&hub, "box-running");
    assert_eq!(worker.tokens(&closing_before["session_id"]).len(), 1);
    assert_eq!(worker.tokens(&stopping_before["session_id"]).len(), 1);
    assert_eq!(fs::read_to_string(&closing_sentinel).unwrap(), "keep this");
    assert_eq!(
        fs::read_to_string(&stopping_sentinel).unwrap(),
        "keep stopped"
    );
    assert_eq!(record(&hub, "other-closing")["state"], "closing");
    assert_eq!(fs::read_to_string(&other_sentinel).unwrap(), "keep other");
    assert!(hub.stop().success());
}
