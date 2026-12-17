//! `cataly worker update` (docs/design/workers.md 2.8): the worker runs its own `cataly update` for
//! the hub's exact release without a restart; the hub applies it by reconnecting once the worker
//! is idle. The worker's `~/.local/bin/cataly` is a stand-in that records each run; one that
//! "installs" makes the worker's next `serve` report the hub's version.

use super::*;

const HUB: &str = env!("CARGO_PKG_VERSION");

/// A hub that counts as a published release, so it updates its workers to its own tag.
fn published(mut hub: TestHub) -> TestHub {
    hub.env
        .push(("CATALY_PUBLISHED".into(), PathBuf::from("1")));
    hub
}

impl WorkerBox {
    /// From now on the worker answers as an older Cataly: `version` in worker `protocol`, naming
    /// neither its command nor its environment.
    fn answers_as(&self, protocol: u32, version: &str) {
        let mut env = std::fs::OpenOptions::new()
            .append(true)
            .open(self.data_file(""))
            .unwrap();
        writeln!(env, "CATALY_WORKER_AS={protocol} {version}").unwrap();
    }

    /// The worker's `~/.local/bin/cataly`: records its arguments, then runs `tail`.
    fn fake_cataly(&self, tail: &str) {
        let path = self.cataly();
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            &path,
            format!("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$0.log\"\n{tail}\n"),
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    fn cataly(&self) -> PathBuf {
        self.root.join("home/.local/bin/cataly")
    }

    /// What a stand-in that installs the hub's version does: the next `serve` reports it.
    fn installs(&self) -> String {
        let env = self.data_file("");
        format!(
            "grep -v '^CATALY_WORKER_AS=' '{env}' > '{env}.new' && mv '{env}.new' '{env}'",
            env = env.display()
        )
    }

    /// The arguments of each run of the worker's `cataly`.
    fn runs(&self) -> Vec<String> {
        std::fs::read_to_string(format!("{}.log", self.cataly().display()))
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    }
}

/// An idle worker of an earlier version (which names no command, so its standard command link is
/// found) runs its own update for the hub's exact tag without a restart; the hub reconnects and
/// the worker reports the hub's version. Asked again, it is current and nothing runs.
#[test]
fn an_idle_worker_updates_to_the_hubs_release() {
    let mut hub = published(hub());
    let w = WorkerBox::new(&hub, "box", 22);
    enrol(&hub, &w, "dev@box", &[]);
    w.answers_as(2, "0.2.8");
    w.fake_cataly(&w.installs());
    hub.start();
    let out = hub.cli(&["worker", "update", "box"]);
    assert!(out.status.success(), "{out:?}");
    assert_eq!(stdout(&out), format!("box: updated 0.2.8 → {HUB}\n"));
    assert_eq!(w.runs(), [format!("update --tag v{HUB} --no-restart")]);
    let workers = list(&hub);
    assert_eq!(workers[0]["state"], "online");
    assert_eq!(workers[0]["version"], HUB);
    assert_eq!(workers[0]["update"]["result"], "updated");
    assert!(
        stdout(&hub.cli(&["status", "workers"]))
            .contains(&format!("update: updated 0.2.8 → {HUB}"))
    );

    let again = hub.cli(&["worker", "update", "box"]);
    assert!(again.status.success(), "{again:?}");
    assert_eq!(stdout(&again), format!("box: already current ({HUB})\n"));
    assert_eq!(w.runs().len(), 1);
    hub.stop();
}

/// A worker running a lane installs the update but keeps its connection and its turn; the update
/// applies once the lane ended, by a reconnect the hub makes then.
#[test]
fn a_busy_worker_applies_when_idle() {
    let (hub, repo) = lane_hub("");
    let mut hub = published(hub);
    let w = WorkerBox::new(&hub, "box", 22);
    let hub_id = enrol(&hub, &w, "dev@box", &[]);
    w.answers_as(2, "0.2.8");
    w.fake_cataly(&w.installs());
    start(&mut hub);
    let open = json!({
        "key": "busy", "title": "Keep working", "brief": "Work.",
        "checks": [{ "kind": "command", "argv": ["true"] }],
        "cwd": repo, "worker": "box",
    });
    assert_eq!(lane(&hub, "open", &open).unwrap()["outcome"], "started");
    let rec = record(&hub, "busy");
    let serve = w.serve_pid(&hub_id).unwrap();

    let out = hub.cli(&["worker", "update", "box"]);
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        stdout(&out),
        format!("box: installed {HUB}, applies when idle (runs 0.2.8 until then)\n")
    );
    assert_eq!(w.runs(), [format!("update --tag v{HUB} --no-restart")]);
    // Nothing was cut: the same serve, the one start of the session, the lane live.
    assert_eq!(w.serve_pid(&hub_id), Some(serve));
    assert_eq!(w.tokens(&rec["session_id"]).len(), 1);
    let now = record(&hub, "busy");
    assert!(now["live"] == true && now["lost"].is_null(), "{now}");
    assert_eq!(list(&hub)[0]["update"]["result"], "pending");

    // A repeated request joins the pending update without replacing the live connection.
    let again = hub.cli(&["worker", "update", "box"]);
    assert!(again.status.success(), "{again:?}");
    assert_eq!(stdout(&again), stdout(&out));
    assert_eq!(w.serve_pid(&hub_id), Some(serve));
    assert_eq!(w.runs().len(), 1);

    lane(&hub, "close", &json!({ "key": "busy", "note": "done" })).unwrap();
    let workers = hub.until(WAIT, || {
        let workers = list(&hub);
        (workers[0]["update"]["result"] == "updated").then_some(workers)
    });
    assert_eq!(workers[0]["version"], HUB);
    assert_eq!(workers[0]["update"]["from"], "0.2.8");
    let closed = record(&hub, "busy");
    assert!(
        closed["state"] == "closed" && closed["lost"].is_null(),
        "{closed}"
    );
    assert_eq!(w.tokens(&rec["session_id"]).len(), 1);
    assert_ne!(w.serve_pid(&hub_id), Some(serve));
    assert_eq!(w.runs().len(), 1);
    hub.stop();
}

/// A worker that speaks another protocol cannot run anything for the hub: the owner is told the
/// command to run on it, and nothing runs there.
#[test]
fn an_incompatible_worker_is_left_to_the_owner() {
    let mut hub = published(hub());
    let w = WorkerBox::new(&hub, "old", 22);
    enrol(&hub, &w, "dev@old", &[]);
    w.answers_as(1, "0.2.6");
    w.fake_cataly(&w.installs());
    hub.start();
    let out = hub.cli(&["worker", "update", "old"]);
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        stdout(&out),
        format!(
            "old: incompatible: manual update needed; run `cataly update --tag v{HUB}` on it\n"
        )
    );
    assert_eq!(w.runs().len(), 0);
    assert_eq!(list(&hub)[0]["update"]["result"], "incompatible");
    hub.stop();
}

/// An earlier worker without the standard command link is left to the owner.
#[test]
fn a_worker_without_its_command_is_left_to_the_owner() {
    let mut hub = published(hub());
    let w = WorkerBox::new(&hub, "box", 22);
    enrol(&hub, &w, "dev@box", &[]);
    w.answers_as(2, "0.2.8");
    hub.start();
    let out = hub.cli(&["worker", "update", "box"]);
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        stdout(&out),
        format!(
            "box: manual update needed: no cataly command found; run `cataly update --tag \
             v{HUB}` on it\n"
        )
    );
    assert_eq!(list(&hub)[0]["version"], "0.2.8");
    hub.stop();
}

/// A development build has no release to update workers to.
#[test]
fn a_development_hub_updates_no_worker() {
    let mut hub = hub();
    let w = WorkerBox::new(&hub, "box", 22);
    enrol(&hub, &w, "dev@box", &[]);
    w.answers_as(2, "0.2.8");
    w.fake_cataly(&w.installs());
    hub.start();
    let out = hub.cli(&["worker", "update"]);
    assert!(out.status.success(), "{out:?}");
    assert!(
        stdout(&out).contains("is not a published release build"),
        "{out:?}"
    );
    assert_eq!(w.runs().len(), 0);
    hub.stop();
}

/// One worker's failed update is said with its reason; the next worker is still updated.
#[test]
fn a_failed_update_does_not_stop_the_others() {
    let mut hub = published(hub());
    let bad = WorkerBox::new(&hub, "bad", 22);
    let good = WorkerBox::new(&hub, "good", 22);
    for (w, dest) in [(&bad, "dev@bad"), (&good, "dev@good")] {
        enrol(&hub, w, dest, &[]);
        w.answers_as(2, "0.2.8");
    }
    bad.fake_cataly("echo 'held: no network' >&2\nexit 3");
    good.fake_cataly(&good.installs());
    hub.start();
    let out = hub.cli(&["worker", "update"]);
    assert!(!out.status.success(), "{out:?}");
    assert_eq!(
        stdout(&out),
        format!("bad: failed: held: no network\ngood: updated 0.2.8 → {HUB}\n")
    );
    assert_eq!(bad.runs().len(), 1);
    assert_eq!(good.runs().len(), 1);
    hub.stop();
}

/// A second request while one update runs waits for that one: the worker's update runs once and
/// both requests get its result.
#[test]
fn one_update_per_worker_at_a_time() {
    let mut hub = published(hub());
    let w = WorkerBox::new(&hub, "box", 22);
    enrol(&hub, &w, "dev@box", &[]);
    w.answers_as(2, "0.2.8");
    let gate = w.root.join("gate");
    assert!(
        Command::new("mkfifo")
            .arg(&gate)
            .status()
            .unwrap()
            .success()
    );
    w.fake_cataly(&format!("read go < '{}'\n{}", gate.display(), w.installs()));
    hub.start();
    let ask = || {
        hub.command(&["worker", "update", "box"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let first = ask();
    hub.until(WAIT, || (w.runs().len() == 1).then_some(()));
    let second = ask();
    let log = hub.state().join("logs/hub.log");
    hub.until(WAIT, || {
        std::fs::read_to_string(&log)
            .unwrap_or_default()
            .contains("worker update already running")
            .then_some(())
    });
    std::fs::write(&gate, "go\n").unwrap();
    let said = format!("box: updated 0.2.8 → {HUB}\n");
    for child in [first, second] {
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{out:?}");
        assert_eq!(stdout(&out), said);
    }
    assert_eq!(w.runs().len(), 1);
    hub.stop();
}
