use super::*;
use crate::jobs::tests::{ctx_in, ctx_with};
use crate::relay::http::Base;
use crate::relay::http::tests::canned;
use crate::store::Store;
use crate::store::tests::{event, open_temp};
use crate::sys::fs;

const BOT: &str = "event-retry-test-credential";
const PANEL: &str = "[ops]\ndestination = \"sink\"\n";

fn discord_sink(base: &Base, channel: &str) -> String {
    format!(
        "[discord]\napi_base = \"http://{}/api\"\nguild = \"1\"\n\
         [destinations.sink]\nkind = \"discord\"\nchannel = \"{channel}\"\n",
        base.authority()
    )
}

fn credential(dir: &Path, token: &str) {
    let secrets = dir.join("secrets");
    fs::ensure_private_dir(&secrets).unwrap();
    fs::write_atomic(&secrets.join("discord-token"), token.as_bytes()).unwrap();
}

fn answer(body: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

async fn drain(ctx: &Ctx) {
    let permits = u32::try_from(crate::jobs::DESTINATION_SLOTS).unwrap();
    let _all = timeout(
        Duration::from_secs(5),
        ctx.destination_slots.acquire_many(permits),
    )
    .await
    .unwrap()
    .unwrap();
}

async fn dispatch(ctx: &Arc<Ctx>) {
    deliver_waiting(ctx).await.unwrap();
    drain(ctx).await;
}

async fn enqueue(ctx: &Ctx) -> i64 {
    ctx.stream
        .append(vec![event("j", "run.done", &["sink"])])
        .await
        .unwrap()[0]
        .id
}

async fn interrupt(ctx: &Ctx, id: i64) {
    let waiting = ctx.store.read(|r| r.waiting_deliveries(1)).await.unwrap();
    let (_, proof) = target(ctx, &ctx.config(), &waiting[0]).unwrap();
    ctx.store
        .delivery(id, "sink".into(), Delivery::Attempting, proof)
        .await
        .unwrap();
}

async fn settled(ctx: &Ctx, id: i64, expected: &str) {
    let rows = ctx.store.read(move |r| r.deliveries(id)).await.unwrap();
    assert_eq!(rows[0].1, expected, "{rows:?}");
    assert!(
        ctx.store
            .read(|r| r.waiting_deliveries(1))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn uncertain_post_replays_after_reopening_only_if_the_name_still_resolves_to_the_same_id() {
    for second in ["10", "20"] {
        let (base, seen) = canned(vec![
            answer(r#"[{"id":"10","name":"room"}]"#),
            answer(r#"{"type":0}"#),
            answer("{}"), // a missing receipt after the POST is uncertain
            answer(&format!(r#"[{{"id":"{second}","name":"room"}}]"#)),
            answer(r#"{"type":0}"#),
            answer(r#"{"channel_id":"10","id":"90"}"#),
        ])
        .await;
        let config = discord_sink(&base, "room");
        let (store, writer, dir) = open_temp("route-name-reopen");
        credential(&dir, BOT);
        let (ctx, _stop) = ctx_in(store, &dir, &config);
        let id = enqueue(&ctx).await;
        dispatch(&ctx).await;
        let pending = ctx.store.read(|r| r.waiting_deliveries(1)).await.unwrap();
        assert!(pending[0].uncertain);
        assert!(!pending[0].proof.as_deref().unwrap().contains(BOT));
        drop(ctx);
        writer.join().unwrap().unwrap();

        let (store, _writer) =
            Store::open_in_scratch(&dir, &dir.join("cataly.db"), &dir.join("backup")).unwrap();
        let (ctx, _stop) = ctx_in(store, &dir, &config);
        ctx.store.recover(crate::sys::now_ms()).await.unwrap();
        dispatch(&ctx).await;
        let expected = if second == "10" { "sent" } else { "uncertain" };
        settled(&ctx, id, expected).await;
        let seen = seen.lock().unwrap();
        let posts: Vec<_> = seen.iter().filter(|r| r.starts_with("POST ")).collect();
        assert!(
            posts
                .iter()
                .all(|r| r.starts_with("POST /api/channels/10/messages "))
        );
        if second == "10" {
            assert_eq!(posts.len(), 2);
            let body = |r: &str| {
                serde_json::from_str::<serde_json::Value>(r.split_once("\r\n\r\n").unwrap().1)
                    .unwrap()
            };
            let first = body(posts[0]);
            assert_eq!(first["enforce_nonce"], true);
            assert!(first["nonce"].is_string());
            assert_eq!(first, body(posts[1]));
        } else {
            assert_eq!(posts.len(), 1);
        }
    }
}

#[tokio::test]
async fn interrupted_attempt_is_not_redirected_by_reusing_a_destination_name() {
    let (base, seen) = canned(vec![answer(r#"{"type":0}"#), answer("{}")]).await;
    let direct = discord_sink(&base, "10");
    let panel = format!("{direct}{PANEL}");
    let other = discord_sink(&base, "20");
    let moved = direct.replace("/api\"", "/elsewhere\"");
    let command = "[destinations.sink]\nkind = \"command\"\nargv = [\"false\"]\n";
    let telegram = "[destinations.sink]\nkind = \"telegram\"\nchat = 42\n";
    for (before, after, token) in [
        (command, direct.as_str(), BOT),
        (telegram, &direct, BOT),
        (&panel, &direct, BOT),
        (&direct, &panel, BOT),
        (&direct, &other, BOT),
        (&direct, &moved, BOT),
        (&direct, &direct, "rotated-event-test-credential"),
        (&direct, "", BOT),
    ] {
        let (ctx, _stop, dir) = ctx_with(before, "route-change");
        credential(&dir, BOT);
        let id = enqueue(&ctx).await;
        interrupt(&ctx, id).await;
        let (next, _stop) = ctx_in(ctx.store.clone(), &dir, after);
        credential(&dir, token);
        next.store.recover(crate::sys::now_ms()).await.unwrap();
        dispatch(&next).await;
        settled(&next, id, "uncertain").await;
        assert!(seen.lock().unwrap().is_empty(), "{before} -> {after}");
    }
}

#[tokio::test]
async fn a_legacy_reason_is_not_proof_and_a_crash_during_replay_is_final() {
    let (base, seen) = canned(vec![answer(r#"{"type":0}"#), answer("{}")]).await;
    let (ctx, _stop, dir) = ctx_with(&discord_sink(&base, "10"), "route-one-retry");
    credential(&dir, BOT);
    let id = enqueue(&ctx).await;
    ctx.store
        .delivery(id, "sink".into(), Delivery::Attempting, None)
        .await
        .unwrap();
    ctx.store
        .delivery(
            id,
            "sink".into(),
            Delivery::Uncertain,
            Some("timeout".into()),
        )
        .await
        .unwrap();
    dispatch(&ctx).await;
    settled(&ctx, id, "uncertain").await;

    let id = enqueue(&ctx).await;
    interrupt(&ctx, id).await;
    ctx.store.recover(crate::sys::now_ms()).await.unwrap();
    let before = ctx.store.read(|r| r.waiting_deliveries(1)).await.unwrap();
    assert!(before[0].uncertain && !before[0].retry_done);
    assert!(before[0].attempted_ms.is_some());
    interrupt(&ctx, id).await;
    ctx.store.recover(crate::sys::now_ms()).await.unwrap();
    settled(&ctx, id, "uncertain").await;
    assert!(seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_reload_after_replay_claim_cannot_redirect_the_post() {
    let (base, seen) = canned(vec![
        answer(r#"{"type":0}"#),
        answer(r#"{"channel_id":"10","id":"90"}"#),
    ])
    .await;
    let direct = discord_sink(&base, "10");
    let (ctx, _stop, dir) = ctx_with(&direct, "route-replay-snapshot");
    credential(&dir, BOT);
    let id = enqueue(&ctx).await;
    interrupt(&ctx, id).await;
    ctx.store.recover(crate::sys::now_ms()).await.unwrap();
    // On the current-thread runtime the detached task first runs when we next yield.
    deliver_waiting(&ctx).await.unwrap();
    credential(&dir, "not-the-original-event-bot");
    let panel = crate::config::parse(&format!("{direct}{PANEL}")).unwrap();
    ctx.config_tx.send_replace(Arc::new(panel));
    drain(&ctx).await;
    settled(&ctx, id, "sent").await;
    let requests = seen.lock().unwrap();
    let post = requests.iter().find(|r| r.starts_with("POST ")).unwrap();
    assert!(post.contains(&format!("Bot {BOT}")));
}
