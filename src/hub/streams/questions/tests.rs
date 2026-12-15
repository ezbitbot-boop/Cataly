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

#[tokio::test]
async fn first_snapshot_wakes_once_and_a_reconnect_does_not_replay_it() -> Result<(), String> {
    let (ctx, _stop, dir) = ctx_with("", "question-watch");
    let (shutdown, rx) = watch::channel(false);
    let streams = Streams::new(
        jobs_of(&ctx),
        ctx.store.clone(),
        dir.to_path_buf(),
        dir.join("files"),
        rx,
    );
    let input = json!({"op":"job.questions", "name":"desk", "argv":["sh", "-c", "printf '%s\\n' \"$1\" \"$2\"", "fixture", ASK, START], "message":"discord:c/13"});
    assert!(
        streams
            .start(&input)
            .await
            .is_err_and(|e| e.contains("not an owner message"))
    );
    ctx.store
        .relay(RelayWrite::Handed {
            relay: "discord".into(),
            room: "c".into(),
            message: "13".into(),
            seq: 13,
            target: inbox::LEAD.into(),
            request_id: "discord:c:13".into(),
            digest: "d".into(),
            owed: Some("watch this terminal".into()),
        })
        .await
        .map_err(|e| e.to_string())?;
    let mut invalid = input.clone();
    invalid["low"] = json!(true);
    assert!(spec_of(&invalid).is_err());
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
