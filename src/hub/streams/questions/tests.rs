use super::*;
use crate::hub::streams::spec_of;
use crate::jobs::tests::{ctx_with, jobs_of};
use crate::store::relay::RelayWrite;
use serde_json::json;

const ASK: &str = r#"{"type":"message","message":{"role":"assistant","content":[{"type":"toolCall","name":"ask","id":"a","arguments":{"html":"private form"}}]}}"#;
const START: &str = r#"{"type":"custom","customType":"tool_execution_start","data":{"toolName":"ask","toolCallId":"a","intent":"private context"}}"#;
const RESULT: &str = r#"{"type":"message","message":{"role":"toolResult","toolName":"ask","toolCallId":"a","content":"private answer"}}"#;

#[test]
fn only_an_open_question_on_the_current_turn_is_actionable() {
    let read = |input: &str| pending(format!("{input}\n").as_bytes());
    let key = read(ASK);
    assert!(matches!(key, Ok(Some(_))));
    assert_eq!(read(&format!("partial first line\n{START}")), key);
    assert_eq!(read(&format!("{ASK}\n{START}")), key);
    assert_eq!(read(&format!("{START}\n{RESULT}")), Ok(None));
    assert_eq!(read(&format!("{ASK}\n{RESULT}")), Ok(None));
    assert_eq!(
        read(&format!("{ASK}\n{}", RESULT.replace("\"a\"", "\"other\""))),
        key
    );
    assert_eq!(read(&START.replace("ask", "eval")), Ok(None));
    assert_eq!(
        read(&format!("{START}\n{}", ASK.replace("ask", "read"))),
        Ok(None)
    );
    assert_eq!(
        read(&format!(
            "{START}\n{}",
            json!({"type":"custom","activeLeafId":"elsewhere"})
        )),
        Ok(None)
    );
    assert_eq!(pending(format!("{START}\n{{").as_bytes()), key);
    assert_eq!(pending(START.as_bytes()), Err(()));
    assert_eq!(pending(b"bad data\n"), Err(()));
}

const SESSION: &str = "515fa5b2-1621-44d4-bff4-d593ab699986";
const REQUEST: &str = "discord:c/13";

fn local_config(path: &std::path::Path) -> String {
    format!(
        "[omp.journals.desk]\nmessage = '{REQUEST}'\npath = {}\n",
        crate::config::file::toml_string(&path.to_string_lossy())
    )
}

fn journal(dir: &std::path::Path) -> std::path::PathBuf {
    dir.canonicalize()
        .unwrap()
        .join(format!("2026-01-02T03-04-05-678Z_{SESSION}.jsonl"))
}

fn record(path: &std::path::Path, session: &str, entries: &str) {
    let header = json!({"type":"session", "id":session});
    std::fs::write(path, format!("{header}\n{entries}\n")).unwrap();
}

async fn hand(store: &crate::store::Store, message: &str) {
    store
        .relay(RelayWrite::Handed {
            relay: "discord".into(),
            room: "c".into(),
            message: message.into(),
            seq: message.parse().unwrap(),
            target: inbox::LEAD.into(),
            request_id: format!("discord:c:{message}"),
            digest: "d".into(),
            words: Some(crate::store::relay::OwnerWords::Lead {
                text: "watch this terminal".into(),
                original_owner_sent_ms: Some(123),
                superkit_text: None,
            }),
        })
        .await
        .unwrap();
}

fn request() -> Value {
    json!({"op":"job.questions", "name":"desk", "message":REQUEST})
}

#[tokio::test]
async fn unapproved_sources_never_take_a_slot_or_survive_restart() {
    let root = crate::sys::fs::tests::scratch("unapproved");
    let path = journal(&root);
    record(&path, SESSION, START);
    let (ctx, _stop, dir) = ctx_with(&local_config(&path), "question-reject");
    let (_keep, rx) = watch::channel(false);
    let streams = Streams::new(
        jobs_of(&ctx),
        ctx.store.clone(),
        dir.to_path_buf(),
        dir.join("files"),
        rx,
    );
    assert!(
        streams
            .start(&request())
            .await
            .is_err_and(|e| e.contains("not an owner message"))
    );
    hand(&ctx.store, "13").await;
    hand(&ctx.store, "14").await;
    for (key, value) in [
        ("name", json!("other")),
        ("message", json!("discord:c/14")),
        ("argv", json!(["tail", "-c", "65536", path])),
        ("path", json!(path)),
        ("ssh", json!("dev@host")),
        ("low", json!(true)),
    ] {
        let mut bad = request();
        bad[key] = value;
        assert!(streams.start(&bad).await.is_err(), "accepted {key}");
    }
    assert!(streams.lock().is_empty());
    assert!(super::super::tests::kept_specs(&ctx).await.is_empty());
    let events = ctx.store.read(|r| r.events_after(0, 10)).await.unwrap();
    assert_eq!(events, Vec::<crate::store::EventRecord>::new());
}

#[test]
fn legacy_commands_only_restore_as_ordinary_line_jobs() {
    let mut saved = json!({
        "name":"desk", "argv":["tail", "session.jsonl"], "filter":"progress",
        "restarts":5, "delay_s":10, "silence_m":null, "low":false,
    });
    let old: Spec = serde_json::from_value(saved.clone()).unwrap();
    assert!(matches!(&old.filter, Filter::Lines(pattern) if pattern == "progress"));
    assert_eq!(old.argv, ["tail", "session.jsonl"]);
    saved["filter"] = json!({"message":REQUEST, "last":null, "offline":false});
    assert!(serde_json::from_value::<Spec>(saved).is_err());
}

#[tokio::test]
async fn a_restored_watch_cannot_be_redirected_by_reconfiguring_its_name() {
    let first = crate::sys::fs::tests::scratch("before");
    let other = crate::sys::fs::tests::scratch("after");
    let approved = local_config(&journal(&first));
    let path = journal(&other);
    record(&path, SESSION, START);
    let (ctx, _stop, dir) = ctx_with(&local_config(&path), "question-restart");
    let (_keep, rx) = watch::channel(false);
    let streams = Streams::new(
        jobs_of(&ctx),
        ctx.store.clone(),
        dir.to_path_buf(),
        dir.join("files"),
        rx,
    );
    let mut spec = spec_of(&request()).unwrap();
    let Filter::Questions(watch) = &mut spec.filter else {
        unreachable!()
    };
    watch
        .authorize(
            &crate::config::parse(&approved).unwrap(),
            "desk",
            REQUEST.into(),
        )
        .unwrap();
    ctx.store
        .lead(crate::store::lead::LeadWrite::StreamSave {
            name: spec.name.clone(),
            spec: serde_json::to_string(&spec).unwrap(),
        })
        .await
        .unwrap();
    let mut wake = streams.jobs.stream().subscribe();
    streams.resume().await;
    tokio::time::timeout(Duration::from_secs(5), wake.changed())
        .await
        .unwrap()
        .unwrap();
    let events = ctx.store.read(|r| r.events_after(0, 10)).await.unwrap();
    assert!(matches!(events.as_slice(), [e] if e.text.contains("unavailable")));
    streams.stop("desk").await.unwrap();
}

#[test]
fn local_tail_requires_the_right_session_and_reads_only_the_bounded_end() {
    let dir = crate::sys::fs::tests::scratch("bounded");
    let path = journal(&dir);
    let read = || crate::omp::transcript::question_tail(&path, CAP);
    record(&path, "wrong-id", START);
    assert!(read().is_err());
    record(&path, SESSION, &format!("{}\n{START}", "x".repeat(70_000)));
    let bytes = read().unwrap();
    assert_eq!(bytes.len() as u64, CAP);
    assert_eq!(pending(&bytes), pending(format!("{START}\n").as_bytes()));
    #[cfg(unix)]
    {
        let target = dir.join("moved");
        std::fs::rename(&path, &target).unwrap();
        std::os::unix::fs::symlink(target, &path).unwrap();
        assert!(read().is_err());
    }
}

#[test]
fn remote_access_requires_a_separate_pinned_reader() {
    let prefix = crate::config::tests::PATH_PREFIX;
    let host = format!("[omp.journals.desk]\nmessage = '{REQUEST}'\nssh = 'reader@host'\n");
    let key = format!("{host}identity_file = '{prefix}/keys/reader'\n");
    let remote = format!("{key}known_hosts = '{prefix}/keys/pins'\n");
    for invalid in [
        host,
        key,
        format!("{remote}argv = ['other']"),
        format!("{remote}path = '/tmp/other.jsonl'"),
        remote.replace("reader@host", "-bad"),
    ] {
        assert!(crate::config::parse(&invalid).is_err());
    }
    let cfg = crate::config::parse(&remote).unwrap();
    let Source::Remote(args) = &cfg.omp.journals.get("desk").unwrap().source else {
        unreachable!()
    };
    assert!(args.ends_with(&[
        "--".into(),
        "reader@host".into(),
        "cataly-questions-v1".into()
    ]));
    assert!(args.iter().any(|a| a == "StrictHostKeyChecking=yes"));
    assert!(args.iter().any(|a| a == "ClearAllForwardings=yes"));
}

#[tokio::test]
async fn first_snapshot_wakes_once_and_a_reconnect_does_not_replay_it() -> Result<(), String> {
    let root = crate::sys::fs::tests::scratch("journal");
    let path = journal(&root);
    record(&path, SESSION, &format!("{ASK}\n{START}"));
    let (ctx, _stop, dir) = ctx_with(&local_config(&path), "question-watch");
    let (shutdown, rx) = watch::channel(false);
    let streams = Streams::new(
        jobs_of(&ctx),
        ctx.store.clone(),
        dir.to_path_buf(),
        dir.join("files"),
        rx,
    );
    let input = request();
    hand(&ctx.store, "13").await;
    let mut wake = streams.jobs.stream().subscribe();
    streams.start(&input).await?;
    tokio::time::timeout(Duration::from_secs(5), wake.changed())
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
    shutdown.send_replace(true);
    let mut resumed = super::super::tests::kept_specs(&ctx)
        .await
        .pop()
        .ok_or("missing watch")?;
    let (_keep, rx) = watch::channel(false);
    let next = Streams::new(
        jobs_of(&ctx),
        ctx.store.clone(),
        dir.to_path_buf(),
        dir.join("files"),
        rx,
    );
    let _running = next.register(&resumed);
    let seen = pending(format!("{START}\n").as_bytes());
    next.observe(&mut resumed, seen.clone()).await;
    next.observe(&mut resumed, Err(())).await;
    next.observe(&mut resumed, Err(())).await;
    next.observe(&mut resumed, seen.clone()).await;
    next.observe(&mut resumed, seen).await;
    let later = START.replace("\"a\"", "\"b\"");
    next.observe(&mut resumed, pending(format!("{later}\n").as_bytes()))
        .await;
    next.stop("desk").await?;
    next.observe(&mut resumed, Err(())).await;
    let events = ctx
        .store
        .read(|r| r.events_after(0, 10))
        .await
        .map_err(|e| e.to_string())?;
    let [initial, lost, back, second] = events.as_slice() else {
        return Err(format!("unexpected notifications: {events:?}"));
    };
    assert!(initial.text.contains("question pending"));
    assert!(lost.text.contains("unavailable"));
    assert!(back.text.contains("reconnected"));
    assert!(second.text.contains("question pending"));
    for event in events {
        assert!(event.urgent && event.kind == "stream.line");
        assert!(event.text.contains("discord:c/13"));
        assert!(!format!("{event:?}").contains("private"));
        assert!(event.body_path.is_none());
    }
    Ok(())
}
