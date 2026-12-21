//! The hub's store maintenance task (DESIGN 7.2): the first pass ten minutes after start prunes the
//! store and removes the files of what it pruned.

use std::time::Duration;

use tokio::sync::watch;

use super::{MAINTENANCE_FIRST, maintenance};
use crate::store::tests::{event, open_temp};
use crate::store::{Apply, OutputCleanup, RunStart, Store};

#[tokio::test(start_paused = true)]
async fn the_first_pass_prunes_the_store_and_removes_the_pruned_files() {
    let (store, _writer, dir) = open_temp("hub-maintenance");
    let (old, recent) = (dir.join("old.txt"), dir.join("recent.txt"));
    std::fs::write(&old, "old").unwrap();
    std::fs::write(&recent, "recent").unwrap();
    // Two events more than the backlog keeps: the oldest two go, the first with its file.
    let mut events: Vec<_> = (0..1002)
        .map(|_| event("hub", "stream.line", &[]))
        .collect();
    events[0].body_path = Some(old.display().to_string());
    events[1001].body_path = Some(recent.display().to_string());
    store.append_events(events).await.unwrap();
    let kept = || async { store.read(|r| r.events_after(0, 2000)).await.unwrap().len() };

    let (stop, stopped) = watch::channel(false);
    let (ctx, _shutdown) = crate::jobs::tests::ctx_in(store.clone(), &dir, "");
    let task = tokio::spawn(maintenance(ctx, stopped));
    tokio::time::sleep(MAINTENANCE_FIRST.saturating_sub(Duration::from_secs(1))).await;
    assert_eq!(kept().await, 1002, "nothing before the first pass is due");
    assert!(old.exists());

    tokio::time::sleep(Duration::from_secs(2)).await;
    // The stop is read only between passes, so the task ends after the pass under way.
    stop.send(true).unwrap();
    task.await.unwrap().unwrap();
    assert_eq!(kept().await, 1000);
    assert!(!old.exists(), "the pruned event's file is removed");
    assert!(recent.exists(), "a kept event's file stays");
}

#[tokio::test]
async fn expired_run_output_survives_until_its_last_retained_event_expires() {
    let (store, _writer, dir) = open_temp("hub-maintenance-shared");
    let now = 31 * 24 * 3600 * 1000;
    let output = dir.join("body");
    std::fs::write(&output, "large run body").unwrap();
    let run = store
        .run_started(RunStart {
            job: "test".into(),
            dry: false,
            scheduled_ms: 1,
            started_ms: 1,
            stdout_path: output.display().to_string(),
            stderr_path: None,
            consume: false,
        })
        .await
        .unwrap();
    store
        .apply(Apply {
            run: Some(run),
            ..Apply::default()
        })
        .await
        .unwrap();
    store
        .run_started(RunStart {
            job: "test".into(),
            dry: false,
            scheduled_ms: now,
            started_ms: now,
            stdout_path: dir.join("newest").display().to_string(),
            stderr_path: None,
            consume: false,
        })
        .await
        .unwrap();
    let mut body = event("test", "run.done", &[]);
    body.body_path = Some(output.display().to_string());
    let events = [body.clone(), body]
        .into_iter()
        .chain((0..999).map(|_| event("test", "run.done", &[])));
    let records = store.append_events(events.collect()).await.unwrap();
    let retained = records[1].id;

    store.maintain(now).await.unwrap();
    assert_eq!(
        store.cleanup_outputs(now).await.unwrap(),
        OutputCleanup::default()
    );
    assert!(
        !store
            .read(move |r| {
                r.0.query_row(
                    "SELECT EXISTS (SELECT 1 FROM job_runs WHERE id = ?1)",
                    [run],
                    |row| row.get::<_, bool>(0),
                )
            })
            .await
            .unwrap(),
        "the run's retention has expired"
    );
    assert!(
        store
            .read(move |r| r.event(retained))
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(std::fs::read_to_string(&output).unwrap(), "large run body");

    store
        .append_events(vec![event("test", "run.done", &[])])
        .await
        .unwrap();
    store.maintain(now).await.unwrap();
    assert_eq!(store.cleanup_outputs(now).await.unwrap().removed, 1);
    assert!(!output.exists());
}

#[tokio::test]
async fn cleanup_retries_only_failed_unlinks_after_restart() {
    let (store, writer, dir) = open_temp("hub-maintenance-retry");
    let [shared, missing, blocked] = ["shared", "missing", "blocked"].map(|name| dir.join(name));
    std::fs::write(&shared, "output").unwrap();
    std::fs::create_dir(&blocked).unwrap();
    let mut outputs_dropped = Vec::new();
    for stderr in [&blocked, &missing] {
        outputs_dropped.push(
            store
                .run_started(RunStart {
                    job: "test".into(),
                    dry: false,
                    scheduled_ms: 1,
                    started_ms: 1,
                    stdout_path: shared.display().to_string(),
                    stderr_path: Some(stderr.display().to_string()),
                    consume: false,
                })
                .await
                .unwrap(),
        );
    }
    store
        .apply(Apply {
            outputs_dropped,
            ..Apply::default()
        })
        .await
        .unwrap();
    // A new reference must not slip in between the final release and the unlink.
    let mut reattach = event("test", "run.done", &[]);
    reattach.body_path = Some(shared.display().to_string());
    assert!(store.append_events(vec![reattach]).await.is_err());
    assert!(shared.exists());
    assert_eq!(
        store.cleanup_outputs(1).await.unwrap(),
        OutputCleanup {
            removed: 1,
            missing: 1,
            failed: 1
        }
    );
    assert!(!shared.exists());
    assert!(blocked.is_dir());
    drop(store);
    tokio::task::spawn_blocking(move || writer.join().unwrap().unwrap())
        .await
        .unwrap();

    std::fs::remove_dir(&blocked).unwrap();
    std::fs::write(&blocked, "now removable").unwrap();
    let (store, _writer) =
        Store::open_in_scratch(&dir, &dir.join("cataly.db"), &dir.join("backup")).unwrap();
    assert_eq!(
        store.cleanup_outputs(2).await.unwrap(),
        OutputCleanup::default()
    );
    assert!(blocked.exists());
    assert_eq!(
        store.cleanup_outputs(3_600_000).await.unwrap(),
        OutputCleanup {
            removed: 1,
            missing: 0,
            failed: 0
        }
    );
    assert!(!blocked.exists());
}
