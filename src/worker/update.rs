//! `cataly worker update` (docs/design/workers.md 2.8): the hub has a worker that speaks its
//! protocols run its own `cataly update` for the hub's exact release, over `exec` and without a
//! restart, then applies it by reconnecting, which starts the new binary in worker mode. A worker
//! with a live lane, or one the hub still holds a lost lane or an attempt of, keeps its connection:
//! the update applies once it is idle, or on its next connection. Each worker updates once at a
//! time; its result is kept in its record.

use std::sync::{Arc, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use super::{Admission, Link, Release, SWEEP, State, Workers};
use crate::config::Language;
use crate::sys::command::Finished;
use crate::sys::now_ms;
use crate::sys::release::{self, Version};

/// The worker's `cataly update`: its downloads within their own bounds, then the switch.
const INSTALL: Duration = Duration::from_mins(20);
/// The look for the standard command link of a worker that does not name its `cataly`.
const PROBE: Duration = Duration::from_secs(10);
/// How long an update request waits for its workers before it answers that they are still running.
pub(crate) const UPDATE_WAIT: Duration = Duration::from_mins(3);

/// The last update of a worker, kept in its record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Update {
    pub(crate) at_ms: i64,
    #[serde(flatten)]
    pub(crate) outcome: Outcome,
}

/// How a worker's update ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub(crate) enum Outcome {
    /// It runs `to` now.
    Updated {
        from: String,
        to: String,
    },
    /// It runs the hub's version already, or a newer one.
    Current {
        version: String,
    },
    /// `to` is installed; it still runs `from` until it is idle.
    Pending {
        from: String,
        to: String,
    },
    Offline {
        reason: String,
    },
    /// It speaks another protocol, so the hub cannot run anything there: `command` on the worker
    /// updates it.
    Incompatible {
        command: String,
    },
    /// npm or Bun installed it; its package manager updates it.
    Package,
    /// No `cataly` the hub can run there: `command` on the worker updates it.
    Manual {
        command: String,
    },
    Failed {
        reason: String,
    },
}

impl Outcome {
    /// The result in a few words, in `lang`.
    pub(crate) fn text(&self, lang: Language) -> String {
        let korean = lang == Language::Korean;
        match self {
            Self::Updated { from, to } if korean => format!("업데이트됨 {from} → {to}"),
            Self::Updated { from, to } => format!("updated {from} → {to}"),
            Self::Current { version } if korean => format!("이미 최신 ({version})"),
            Self::Current { version } => format!("already current ({version})"),
            Self::Pending { from, to } if korean => {
                format!("{to} 설치됨, 쉴 때 적용돼요 (지금 {from})")
            }
            Self::Pending { from, to } => {
                format!("installed {to}, applies when idle (runs {from} until then)")
            }
            Self::Offline { reason } if korean => format!("연결 안 됨: {reason}"),
            Self::Offline { reason } => format!("offline: {reason}"),
            Self::Incompatible { command } if korean => {
                format!("버전 비호환: 직접 업데이트하세요. 그 PC에서 `{command}`")
            }
            Self::Incompatible { command } => {
                format!("incompatible: manual update needed; run `{command}` on it")
            }
            Self::Package if korean => "패키지 설치: npm이나 Bun으로 직접 업데이트하세요".into(),
            Self::Package => "package install: manual update through npm or Bun".into(),
            Self::Manual { command } if korean => {
                format!("직접 업데이트하세요: Cataly 명령을 찾지 못했어요. 그 PC에서 `{command}`")
            }
            Self::Manual { command } => {
                format!("manual update needed: no cataly command found; run `{command}` on it")
            }
            Self::Failed { reason } if korean => format!("실패: {reason}"),
            Self::Failed { reason } => format!("failed: {reason}"),
        }
    }
}

/// The release tag workers update to: this hub's own, when it is a published release.
pub(crate) fn hub_tag() -> Result<String, String> {
    if release::published() {
        Ok(format!("v{}", release::VERSION))
    } else {
        Err(format!(
            "this hub ({}) is not a published release build, so workers are not updated to it",
            release::VERSION
        ))
    }
}

/// The updates of one request, each as it ends.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct Pass {
    pub(crate) results: Vec<(String, Update)>,
    pub(crate) done: bool,
}

impl Workers {
    /// Updates `names` one after the other in the background, to `tag`; the receiver sees each
    /// result as it ends. Nothing waits for it: hub start and the panel never block on a worker.
    pub(crate) fn update_each(
        self: &Arc<Self>,
        names: Vec<String>,
        tag: String,
    ) -> watch::Receiver<Pass> {
        let (tx, rx) = watch::channel(Pass::default());
        let workers = Arc::clone(self);
        crate::sys::spawn_detached(async move {
            for name in names {
                let update = workers.update(&name, &tag).await;
                tx.send_modify(|p| p.results.push((name, update)));
            }
            tx.send_modify(|p| p.done = true);
        });
        rx
    }

    /// One worker's update to `tag`, kept in its record; a request while one runs for the same
    /// worker gets that one's result.
    async fn update(self: &Arc<Self>, name: &str, tag: &str) -> Update {
        let mut rx = {
            let mut updating = self.updating.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(rx) = updating.get(name) {
                crate::log::info(
                    "worker update already running; this request waits for it",
                    &[("worker", &name)],
                );
                rx.clone()
            } else {
                let (tx, rx) = watch::channel(None);
                updating.insert(name.to_string(), rx.clone());
                let (workers, name, tag) = (Arc::clone(self), name.to_string(), tag.to_string());
                crate::sys::spawn_detached(async move {
                    let outcome = workers.update_once(&name, &tag, &tx).await;
                    crate::log::info(
                        "worker update",
                        &[
                            ("worker", &name),
                            ("result", &outcome.text(Language::English)),
                        ],
                    );
                    // Pending was stored at installation. A new connection could already
                    // have settled it; never write the old pending result over that.
                    let update = if matches!(outcome, Outcome::Pending { .. }) {
                        workers.last(&name)
                    } else {
                        workers.keep(&name, outcome).await
                    };
                    let _ = tx.send(Some(update));
                    workers
                        .updating
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .remove(&name);
                });
                rx
            }
        };
        let ended = rx.wait_for(Option::is_some).await.map(|u| u.clone());
        match ended {
            Ok(Some(update)) => update,
            _ => Update {
                at_ms: now_ms(),
                outcome: Outcome::Failed {
                    reason: "the update ended without a result".into(),
                },
            },
        }
    }

    /// Connects, compares, installs and applies, recording a pending install before reconnecting.
    async fn update_once(
        self: &Arc<Self>,
        name: &str,
        tag: &str,
        tx: &watch::Sender<Option<Update>>,
    ) -> Outcome {
        let hub = release::VERSION;
        let link = match self.connect(name).await {
            Ok(link) => link,
            Err(reason) => return self.unreached(name, tag, reason),
        };
        let from = link.hello.version.clone();
        match Version::parse(&from).zip(Version::parse(hub)) {
            // Never past the hub: a newer worker may speak a newer bridge than this hub.
            Some((worker, hub)) if worker >= hub => return Outcome::Current { version: from },
            Some(_) => {}
            None => {
                return Outcome::Failed {
                    reason: format!("its version {from} cannot be compared with this hub's {hub}"),
                };
            }
        }
        if self.pending(name).is_none_or(|(_, to)| to != hub) {
            if let Err(outcome) = install(&link, tag).await {
                return outcome;
            }
            self.keep(
                name,
                Outcome::Pending {
                    from: from.clone(),
                    to: hub.to_string(),
                },
            )
            .await;
        }
        self.apply(&link, tx).await
    }

    /// The result for a worker the hub could not connect to: an installed update still waits for
    /// its next connection; one that speaks another protocol needs the owner on it.
    fn unreached(&self, name: &str, tag: &str, reason: String) -> Outcome {
        if let Some((from, to)) = self.pending(name) {
            return Outcome::Pending { from, to };
        }
        let record = self.records().get(name).cloned().unwrap_or_default();
        if record.state == State::Incompatible {
            let program = record
                .hello
                .and_then(|h| h.command)
                .unwrap_or_else(|| "cataly".into());
            return Outcome::Incompatible {
                command: format!("{program} update --tag {tag}"),
            };
        }
        Outcome::Offline { reason }
    }

    /// Keep a single owner of the installed update through the idle wait. Callers can
    /// already see `Pending` while this task waits to reconnect the original link.
    async fn apply(
        self: &Arc<Self>,
        link: &Arc<Link>,
        tx: &watch::Sender<Option<Update>>,
    ) -> Outcome {
        let name = &link.name;
        let Some((from, to)) = self.pending(name) else {
            return self.last(name).outcome;
        };
        loop {
            let quiet = link.quiet.notified();
            tokio::pin!(quiet);
            quiet.as_mut().enable();
            if link.mux.is_closed() || !self.links().get(name).is_some_and(|l| Arc::ptr_eq(l, link))
            {
                break;
            }
            let (why, durable) = if let Some(mark) = link.idle_mark(Duration::ZERO) {
                let Some(why) = self.held(name).await else {
                    if self.release(link, Release::Unused(mark)).await {
                        break;
                    }
                    // Reused, replaced, or closed during the journal check. A hand-out
                    // alone has no matching quiet notification: take a fresh snapshot.
                    continue;
                };
                (why, true)
            } else {
                ("a work session or operation is in flight".into(), false)
            };
            if tx.borrow().is_none() {
                crate::log::info(
                    "worker update applies when the worker is idle",
                    &[("worker", name), ("busy", &why)],
                );
                tx.send_replace(Some(self.last(name)));
            }
            tokio::select! {
                () = quiet => {}
                () = link.mux.closed() => break,
                // Lost lanes and journals can clear without a request on this link.
                () = tokio::time::sleep(SWEEP), if durable => {}
            }
        }
        // An explicit disconnect (notably `worker remove`) must not be undone by this waiter.
        if link.activity().admission == Admission::Disconnected {
            return Outcome::Pending { from, to };
        }
        match self.connect(name).await {
            Ok(link) => {
                applied(&from, &to, &link.hello.version).unwrap_or_else(|| Outcome::Failed {
                    reason: format!(
                        "{to} was installed, but worker mode still runs {}",
                        link.hello.version
                    ),
                })
            }
            // The next connection runs the installed binary and settles the record.
            Err(_) => Outcome::Pending { from, to },
        }
    }

    /// A lost lane or a journal whose attempt has no proven end also prevents a reconnect.
    async fn held(&self, name: &str) -> Option<String> {
        let rows = match self.store.read(|r| r.lanes(true)).await {
            Ok(rows) => rows,
            Err(e) => return Some(format!("its work sessions cannot be read: {e}")),
        };
        let lost = rows
            .iter()
            .filter_map(|row| {
                serde_json::from_str::<crate::lanes::record::Record>(&row.record).ok()
            })
            .filter(|rec| rec.worker.as_deref() == Some(name) && rec.lost.is_some())
            .count();
        if lost > 0 {
            return Some(format!("{lost} lost work sessions wait for it"));
        }
        match crate::host::lead::ownership::held_on(&self.state_dir, name) {
            Ok(0) => None,
            Ok(n) => Some(format!("{n} attempts on it have no proven end")),
            Err(e) => Some(format!("its attempt journals cannot be read: {e}")),
        }
    }

    /// A new connection to a worker whose installed update waited runs that binary: its record
    /// says it is updated once the worker reports the version.
    pub(super) async fn settle(&self, name: &str, version: &str) {
        if let Some(outcome) = self
            .pending(name)
            .and_then(|(from, to)| applied(&from, &to, version))
        {
            self.keep(name, outcome).await;
        }
    }

    /// The installed update `name` waits to apply: from and to.
    fn pending(&self, name: &str) -> Option<(String, String)> {
        match self.records().get(name)?.update.as_ref()?.outcome.clone() {
            Outcome::Pending { from, to } => Some((from, to)),
            _ => None,
        }
    }

    /// The last stored result.
    fn last(&self, name: &str) -> Update {
        self.records()
            .get(name)
            .and_then(|r| r.update.clone())
            .unwrap_or_else(|| Update {
                at_ms: now_ms(),
                outcome: Outcome::Failed {
                    reason: "no update was recorded".into(),
                },
            })
    }

    /// Stores `outcome` as `name`'s last update.
    async fn keep(&self, name: &str, outcome: Outcome) -> Update {
        let update = Update {
            at_ms: now_ms(),
            outcome,
        };
        self.records().entry(name.to_string()).or_default().update = Some(update.clone());
        self.store_record(name).await;
        update
    }
}

/// Updated, once the worker reports `to` or newer.
fn applied(from: &str, to: &str, now: &str) -> Option<Outcome> {
    let reached = Version::parse(now)
        .zip(Version::parse(to))
        .is_some_and(|(now, to)| now >= to);
    reached.then(|| Outcome::Updated {
        from: from.to_string(),
        to: now.to_string(),
    })
}

/// Runs the worker's own `cataly update --tag <tag> --no-restart` with worker mode's layout
/// environment. Without a restart it never stops a hub that user may run; the worker downloads
/// its own platform's release and checks its signature itself.
async fn install(link: &Link, tag: &str) -> Result<(), Outcome> {
    let command = match &link.hello.command {
        Some(command) => command.clone(),
        None if link.hello.os == "windows" => return Err(manual_update(tag)),
        None => standard_command(link, tag).await?,
    };
    let package = if link.hello.os == "windows" {
        command
            .split(['/', '\\'])
            .any(|c| c.eq_ignore_ascii_case("node_modules"))
    } else {
        command.split('/').any(|c| c == "node_modules")
    };
    if package {
        return Err(Outcome::Package);
    }
    let argv = [
        command,
        "update".into(),
        "--tag".into(),
        tag.into(),
        "--no-restart".into(),
    ];
    let env: Vec<(&str, &str)> = link
        .hello
        .env
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    match link.exec(&argv, None, &env, INSTALL).await {
        Ok(done) if done.success() => Ok(()),
        Ok(done) => Err(Outcome::Failed {
            reason: said(&done),
        }),
        Err(reason) => Err(Outcome::Failed { reason }),
    }
}

/// The standard command link of a worker whose `hello` does not name its `cataly` (an earlier
/// version). `stat` answers only under the worker root, so a bounded shell on the worker looks for
/// it in its own home.
async fn standard_command(link: &Link, tag: &str) -> Result<String, Outcome> {
    let argv = [
        "/bin/sh".to_string(),
        "-c".into(),
        r#"test -x "$HOME/.local/bin/cataly" && printf '%s' "$HOME/.local/bin/cataly""#.into(),
    ];
    match link.exec(&argv, None, &[], PROBE).await {
        Ok(done) if done.success() && !done.stdout.is_empty() => {
            Ok(String::from_utf8_lossy(&done.stdout).into_owned())
        }
        Ok(_) => Err(manual_update(tag)),
        Err(reason) => Err(Outcome::Failed { reason }),
    }
}

fn manual_update(tag: &str) -> Outcome {
    Outcome::Manual {
        command: format!("cataly update --tag {tag}"),
    }
}

/// What a failed command said last, or how it ended.
fn said(done: &Finished) -> String {
    [&done.stderr, &done.stdout]
        .into_iter()
        .find_map(|bytes| {
            String::from_utf8_lossy(bytes)
                .lines()
                .rev()
                .map(str::trim)
                .find(|l| !l.is_empty())
                .map(str::to_string)
        })
        .unwrap_or_else(|| format!("it ended with {:?}", done.exit))
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt as _;
    #[cfg(unix)]
    use std::path::Path;

    #[cfg(unix)]
    use super::super::tests::served_with;
    use super::super::tests::{test_table, unanswered};
    use super::*;
    #[cfg(unix)]
    use crate::worker::Hello;

    async fn installed(workers: &Workers, link: &Arc<Link>) -> Update {
        workers.links().insert("box".into(), Arc::clone(link));
        workers
            .keep(
                "box",
                Outcome::Pending {
                    from: "0.2.8".into(),
                    to: release::VERSION.into(),
                },
            )
            .await
    }

    #[tokio::test]
    async fn a_waiting_update_wakes_on_cancellation_and_keeps_the_replacement() {
        use std::task::{Context, Waker};

        let workers = test_table();
        let (link, _peer) = unanswered();
        let pending = installed(&workers, &link).await;
        let (tx, rx) = watch::channel(None);
        let request = link.begin().unwrap();
        let applying = workers.apply(&link, &tx);
        tokio::pin!(applying);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(applying.as_mut().poll(&mut cx).is_pending());
        assert_eq!(rx.borrow().as_ref(), Some(&pending));
        assert!(!link.mux.is_closed());

        // Before the original operation ends a new connection is already serving work.
        let (mut next, _other) = unanswered();
        Arc::get_mut(&mut next).unwrap().hello.version = release::VERSION.into();
        workers.links().insert("box".into(), Arc::clone(&next));
        let _active = next.begin().unwrap();
        drop(request);
        let result = tokio::time::timeout(Duration::from_secs(1), applying)
            .await
            .unwrap();
        assert_eq!(
            result,
            Outcome::Updated {
                from: "0.2.8".into(),
                to: release::VERSION.into(),
            }
        );
        assert!(Arc::ptr_eq(&workers.live("box").unwrap(), &next));
        assert!(!next.mux.is_closed());
        link.mux.close();
        next.mux.close();
    }

    #[tokio::test]
    async fn forced_close_does_not_let_a_waiting_update_reconnect() {
        use std::task::{Context, Waker};

        for shutdown in [false, true] {
            let workers = test_table();
            let (link, _peer) = unanswered();
            let pending = installed(&workers, &link).await;
            // Block an unintended reconnect before it could start a real SSH process.
            let gate = Arc::new(tokio::sync::Mutex::new(()));
            let _blocked = gate.lock().await;
            workers
                .gates
                .lock()
                .unwrap()
                .insert("box".into(), Arc::clone(&gate));
            let (tx, _rx) = watch::channel(None);
            let _request = link.begin().unwrap();
            let applying = workers.apply(&link, &tx);
            tokio::pin!(applying);
            let mut cx = Context::from_waker(Waker::noop());
            assert!(applying.as_mut().poll(&mut cx).is_pending());
            if shutdown {
                workers.shutdown().await;
            } else {
                workers.disconnect("box").await;
            }
            assert!(link.mux.is_closed());
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(1), applying)
                    .await
                    .unwrap(),
                pending.outcome
            );
            assert!(workers.live("box").is_none());
            assert_eq!(workers.records().get("box").unwrap().state, State::Idle);
        }
    }

    /// A link to an in-process worker whose `hello` names `command` and a layout environment.
    #[cfg(unix)]
    fn worker(root: &Path, command: &str) -> Arc<Link> {
        let env = [
            ("HOME", root.join("home")),
            ("XDG_STATE_HOME", root.join("state")),
            ("XDG_DATA_HOME", root.join("data")),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.display().to_string()))
        .collect();
        let hello = Hello {
            protocol: crate::worker::PROTOCOL,
            bridge: crate::hub::bridge::PROTOCOL,
            command: Some(command.to_string()),
            env,
            ..Hello::default()
        };
        served_with(root, hello).0
    }

    /// A stand-in for the worker's `cataly` that records its arguments and environment beside
    /// itself, then runs `tail`.
    #[cfg(unix)]
    fn fake(path: &Path, tail: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            path,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$0.args\"\nprintf '%s|%s|%s\\n' \"$HOME\" \
                 \"$XDG_STATE_HOME\" \"$XDG_DATA_HOME\" > \"$0.env\"\n{tail}\n"
            ),
        )
        .unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    /// The worker's own `cataly update` runs for the hub's tag without a restart, with the HOME
    /// and XDG folders worker mode reported; its failure is said in its last line.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_named_cataly_updates_with_the_workers_layout() {
        let root = crate::sys::fs::tests::scratch("worker-update");
        let command = root.join("bin/cataly");
        fake(&command, "exit 0");
        let link = worker(&root, &command.display().to_string());
        assert_eq!(install(&link, "v9.9.9").await, Ok(()));
        let args = std::fs::read_to_string(root.join("bin/cataly.args")).unwrap();
        assert_eq!(args, "update --tag v9.9.9 --no-restart\n");
        let env = std::fs::read_to_string(root.join("bin/cataly.env")).unwrap();
        assert_eq!(
            env,
            format!(
                "{}|{}|{}\n",
                root.join("home").display(),
                root.join("state").display(),
                root.join("data").display()
            )
        );

        // Each worker its own root: a second `serve` on one root takes over from the first.
        let other = crate::sys::fs::tests::scratch("worker-update-failing");
        let failing = other.join("bin/cataly");
        fake(&failing, "echo 'held: no network' >&2\nexit 3");
        let link = worker(&other, &failing.display().to_string());
        assert_eq!(
            install(&link, "v9.9.9").await,
            Err(Outcome::Failed {
                reason: "held: no network".into()
            })
        );
    }

    /// An npm or Bun install is left to its package manager: nothing runs on the worker.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_package_install_is_not_run() {
        let root = crate::sys::fs::tests::scratch("worker-update-package");
        let command = root.join("lib/node_modules/cataly-linux-x64/cataly");
        fake(&command, "exit 0");
        let link = worker(&root, &command.display().to_string());
        assert_eq!(install(&link, "v9.9.9").await, Err(Outcome::Package));
        assert!(
            !root
                .join("lib/node_modules/cataly-linux-x64/cataly.args")
                .exists()
        );
    }

    /// The result survives a 0.2.9 reader, which ignores the field, and reads back whole.
    #[test]
    fn the_record_field_is_additive() {
        let record = super::super::Record {
            update: Some(Update {
                at_ms: 5,
                outcome: Outcome::Pending {
                    from: "0.2.9".into(),
                    to: "0.3.0".into(),
                },
            }),
            ..super::super::Record::default()
        };
        let doc = serde_json::to_value(&record).unwrap();
        assert_eq!(
            doc["update"],
            serde_json::json!({"at_ms": 5, "result": "pending", "from": "0.2.9", "to": "0.3.0"})
        );
        let back: super::super::Record = serde_json::from_value(doc).unwrap();
        assert_eq!(back.update, record.update);
        let old: super::super::Record =
            serde_json::from_str(r#"{"state":"idle","changed_ms":1}"#).unwrap();
        assert_eq!(old.update, None);
    }
}
