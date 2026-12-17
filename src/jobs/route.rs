//! Event destinations record an attempt before sending. An uncertain delivery gets at most one
//! replay while receiver deduplication is known to apply; otherwise it remains visible and the
//! router continues with other destinations. Local commands are never replayed after uncertainty.
//! Only a direct Discord post has proof: its bot, endpoint, nonce and resolved channel must still
//! match. A missing or legacy receipt, including an ops-panel handoff, never authorizes a replay.

use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::Either;
use tokio::time::timeout;

use crate::config::{Config, Destination};
use crate::log;
use crate::relay::discord::{self, ChannelRef, Rest, Sent, Snowflake};
use crate::relay::text::{DISCORD_LIMIT, utf16_len};
use crate::store::{Delivery, DeliveryAttempt, EventRecord};
use crate::sys::ErrorClass;
use crate::sys::command::{self, KILL_GRACE, Output, Spec};

use super::{Ctx, JobsError};

/// Event commands: 30 s each (DESIGN 9.4).
const DESTINATION_TIMEOUT: Duration = Duration::from_secs(30);
const DESTINATION_OUTPUT_CAP: u64 = 64 * 1024;
/// One messenger delivery, all parts and retries included (WS req. 64).
const DISCORD_DEADLINE: Duration = Duration::from_secs(30);
const PAGE: u32 = 256;
// Change the proof version if event rendering or the per-part nonce protocol changes.
const PROOF_VERSION: &str = "discord-event-v1:";

pub(super) async fn router(ctx: Arc<Ctx>) -> Result<(), JobsError> {
    let mut shutdown = ctx.shutdown.clone();
    loop {
        deliver_waiting(&ctx).await?;
        if *shutdown.borrow() {
            return Ok(());
        }
        tokio::select! {
            () = ctx.route_wake.notified() => {}
            _ = shutdown.changed() => {}
        }
    }
}

async fn deliver_waiting(ctx: &Arc<Ctx>) -> Result<(), JobsError> {
    let waiting = ctx.store.read(|r| r.waiting_deliveries(PAGE)).await?;
    if waiting.is_empty() {
        return Ok(());
    }
    let full_page = waiting.len() == PAGE as usize;
    let mut shutdown = ctx.shutdown.clone();
    let mut waiting = waiting.into_iter().peekable();
    let mut cached: Option<(i64, Option<Arc<EventRecord>>)> = None;
    while let Some(pending) = waiting.next() {
        let event_id = pending.event_id;
        if cached.as_ref().is_some_and(|(id, _)| *id != event_id) {
            cached = None;
        }
        let slot = tokio::select! {
            biased;
            _ = shutdown.wait_for(|stopped| *stopped) => return Ok(()),
            slot = Arc::clone(&ctx.destination_slots).acquire_owned() => slot,
        };
        let Ok(slot) = slot else {
            return Ok(());
        };
        // Take one snapshot after any slot wait. Neither a reload nor a token-file change
        // between the durable claim and the task starting may redirect the send.
        let config = ctx.config();
        let (target, proof) = match target(ctx, &config, &pending) {
            Ok(plan) => plan,
            Err(why) => {
                let state = if pending.uncertain {
                    Delivery::UncertainFinal
                } else {
                    Delivery::Failed
                };
                ctx.store
                    .delivery(event_id, pending.destination, state, Some(why))
                    .await?;
                continue;
            }
        };
        // Waiting deliveries are ordered by event ID. Share a record only when another
        // destination for it remains in this page; singleton records move straight into the task.
        let event = if let Some((_, event)) = &cached {
            event.clone().map(Either::Right)
        } else {
            let event = ctx.store.read(move |r| r.event(event_id)).await?;
            if waiting.peek().is_some_and(|next| next.event_id == event_id) {
                let event = event.map(Arc::new);
                cached = Some((event_id, event.clone()));
                event.map(Either::Right)
            } else {
                event.map(Either::Left)
            }
        };
        let Some(event) = event else {
            continue;
        };
        let destination = pending.destination;
        ctx.store
            .delivery(event_id, destination.clone(), Delivery::Attempting, proof)
            .await?;
        let task_ctx = Arc::clone(ctx);
        crate::sys::spawn_detached(async move {
            let _slot = slot;
            let event = match &event {
                Either::Left(event) => event,
                Either::Right(event) => event.as_ref(),
            };
            let send = attempt(&task_ctx, &config, &destination, target, event);
            tokio::pin!(send);
            let (state, detail) = if pending.uncertain {
                replay_delivery(pending.attempted_ms, send).await
            } else {
                send.await
            };
            if let Err(e) = task_ctx
                .store
                .delivery(event_id, destination.clone(), state, detail)
                .await
            {
                log::warn(
                    "delivery result not recorded",
                    &[("destination", &destination), ("error", &e)],
                );
            }
            if state == Delivery::Uncertain {
                task_ctx.route_wake.notify_one();
            }
        });
    }
    if full_page {
        ctx.route_wake.notify_one();
    }
    Ok(())
}

/// The actual effect, not just a destination name. Only a direct Discord post can have a proof.
enum Target {
    Panel,
    Command(Vec<String>),
    Telegram(i64, Option<i64>),
    Slack(String, Option<String>),
    Discord(DiscordPost),
}

struct DiscordPost {
    rest: Arc<Rest>,
    seed: String,
    channel: ChannelRef,
    /// For a name, the ID bound before the original POST. Re-resolve and compare before replay.
    receiver: Option<Snowflake>,
}

impl DiscordPost {
    /// Bind the resolved receiver and nonce seed to this client without storing the credential
    /// or even a reusable token hash. Rotation conservatively invalidates the proof.
    fn proof(&self, config: &Config, id: Snowflake) -> String {
        use ring::hmac;
        let settings = &config.discord;
        let key = hmac::Key::new(hmac::HMAC_SHA256, self.rest.token().as_bytes());
        let mut scope = format!("{PROOF_VERSION}{}:{id}:", discord::nonce(&self.seed, 0));
        if let Some(guild) = settings.guild {
            let _ = write!(scope, "{guild}");
        }
        scope.push(':');
        if let Some(base) = &settings.api_base {
            let scheme = if base.is_tls() { "https" } else { "http" };
            let _ = write!(scope, "{scheme}://{}{}", base.authority(), base.path());
        } else {
            scope.push_str(discord::API);
        }
        if let ChannelRef::Name(name) = &self.channel {
            let _ = write!(scope, "\n{name}");
        }
        let tag = hmac::sign(&key, scope.as_bytes());
        format!("{PROOF_VERSION}{id}:{}", crate::sys::hex(tag.as_ref()))
    }
}

fn target(
    ctx: &Ctx,
    config: &Config,
    pending: &DeliveryAttempt,
) -> Result<(Target, Option<String>), String> {
    let name = &pending.destination;
    let dest = config.destination(name);
    let panel = config.ops.destination.as_ref() == Some(name);
    let proof = pending
        .proof
        .as_deref()
        .and_then(|detail| detail.lines().next())
        .filter(|proof| proof.starts_with(PROOF_VERSION));
    if pending.uncertain {
        let eligible = !panel
            && matches!(dest, Some(Destination::Discord { .. }))
            && proof.is_some()
            && discord::replay_window(pending.attempted_ms).is_some();
        if !crate::sys::retry_once(pending.retry_done, eligible) {
            return Err("outcome uncertain; no safe replay; other deliveries continue".into());
        }
    }
    let target = match dest {
        None => return Err("destination no longer configured".into()),
        Some(_) if panel => Target::Panel,
        Some(Destination::Command { argv }) => Target::Command(argv),
        Some(Destination::Telegram { chat, topic }) => Target::Telegram(chat, topic),
        Some(Destination::Slack { channel, thread }) => Target::Slack(channel, thread),
        Some(Destination::Discord { channel }) => {
            let receiver = match &channel {
                ChannelRef::Id(id) => Some(*id),
                ChannelRef::Name(_) => proof
                    .and_then(|p| p.strip_prefix(PROOF_VERSION))
                    .and_then(|p| p.split_once(':'))
                    .and_then(|(id, _)| Snowflake::parse(id)),
            };
            let post = DiscordPost {
                rest: ctx.discord(config)?,
                seed: format!("event:{}:{name}", pending.event_id),
                channel,
                receiver,
            };
            let verified = receiver.map(|id| post.proof(config, id));
            if pending.uncertain && verified.as_deref() != proof {
                return Err("outcome uncertain; Discord receiver not verified".into());
            }
            return Ok((Target::Discord(post), verified));
        }
    };
    Ok((target, None))
}

/// A refused repeat says nothing about whether the original send succeeded.
async fn replay_delivery(
    attempted_ms: Option<i64>,
    send: impl Future<Output = (Delivery, Option<String>)>,
) -> (Delivery, Option<String>) {
    match crate::relay::discord::replay(attempted_ms, send).await {
        Some(receipt @ (Delivery::Sent, _)) => receipt,
        Some((_, detail)) => (Delivery::UncertainFinal, detail),
        None => (
            Delivery::UncertainFinal,
            Some("outcome uncertain; nonce window elapsed".into()),
        ),
    }
}

/// Why an attempt did not end confirmed.
struct Undelivered {
    class: ErrorClass,
    detail: String,
}

/// One attempt; the error class decides the receipt: in doubt is recorded as uncertain,
/// anything else as failed. A sent post keeps its message IDs as the receipt. Events for
/// the ops room go to its panel, which words them and decides on an alert.
async fn attempt(
    ctx: &Ctx,
    config: &Config,
    name: &str,
    target: Target,
    event: &EventRecord,
) -> (Delivery, Option<String>) {
    let result = match target {
        Target::Panel => {
            ctx.ops.take(event.clone());
            return (Delivery::Sent, Some("to the ops panel".into()));
        }
        Target::Command(argv) => run_command(&argv, event).await.map(|()| None),
        Target::Discord(post) => post_discord(ctx, config, name, &post, event)
            .await
            .map(Some),
        Target::Telegram(chat, topic) => post_telegram(ctx, config, chat, topic, event)
            .await
            .map(Some),
        Target::Slack(channel, thread) => {
            post_slack(ctx, config, &channel, thread.as_deref(), event)
                .await
                .map(Some)
        }
    };
    match result {
        Ok(receipt) => (Delivery::Sent, receipt),
        Err(u) if u.class == ErrorClass::InDoubt => (Delivery::Uncertain, Some(u.detail)),
        Err(u) => (Delivery::Failed, Some(u.detail)),
    }
}

/// The text of a job post: the event line, then the body in a code block when the whole fits one
/// Discord message, else the command to read the stored body (WS req. 64).
fn post_text(event: &EventRecord) -> String {
    let mut text = event.text.clone();
    if let Some(body) = event
        .body
        .as_deref()
        .map(str::trim_end)
        .filter(|b| !b.is_empty())
    {
        // One UTF-16 unit takes at most three UTF-8 bytes. Replacing backticks preserves length.
        if body.len() <= 3 * DISCORD_LIMIT
            && utf16_len(&text) + 9 + utf16_len(body) <= DISCORD_LIMIT
        {
            let _ = write!(text, "\n```\n{}\n```", body.replace("```", "'''"));
            return text;
        }
        let _ = write!(text, "\n(output: `cataly events --body {}`)", event.id);
    } else if let Some(path) = &event.body_path {
        let _ = write!(text, "\n(output in {path})");
    }
    text
}

/// One Discord post within the delivery deadline. Mentions are never parsed; the nonce comes from
/// the event and destination, so a retry after an uncertain answer cannot duplicate the post.
async fn post_discord(
    ctx: &Ctx,
    config: &Config,
    name: &str,
    post: &DiscordPost,
    event: &EventRecord,
) -> Result<String, Undelivered> {
    let text = post_text(event);
    let posted = timeout(DISCORD_DEADLINE, async {
        let refused = |detail| Undelivered {
            class: ErrorClass::Rejected,
            detail,
        };
        let id = post.rest.resolve(&post.channel).await.map_err(refused)?;
        let receiver = if let Some(original) = post.receiver {
            if id != original {
                return Err(refused("outcome uncertain; Discord channel changed".into()));
            }
            original
        } else {
            // Name lookup is a read. Keep it inside the worker's deadline, not on the router.
            // A crash before binding the ID leaves no proof and cannot authorize a replay.
            ctx.store
                .delivery(
                    event.id,
                    name.into(),
                    Delivery::Resolved,
                    Some(post.proof(config, id)),
                )
                .await
                .map_err(|e| refused(e.to_string()))?;
            id
        };
        Ok(post
            .rest
            .post(
                &ChannelRef::Id(receiver),
                &text,
                &post.seed,
                &config.outgoing,
            )
            .await)
    })
    .await
    .map_err(|_| Undelivered {
        class: ErrorClass::InDoubt,
        detail: "no answer within the 30 s delivery deadline".into(),
    })??;
    let ids: Vec<String> = posted.ids.iter().map(ToString::to_string).collect();
    match posted.outcome {
        Sent::Confirmed => Ok(format!("message {}", ids.join(" "))),
        Sent::Rejected(why) => Err(Undelivered {
            class: ErrorClass::Rejected,
            detail: with_ids(why, &ids),
        }),
        Sent::Uncertain(why) => Err(Undelivered {
            class: ErrorClass::InDoubt,
            detail: with_ids(why, &ids),
        }),
    }
}

/// One Telegram post within the delivery deadline, to the owner's DM or the configured group and
/// topic only (TELE req. 31). Telegram enforces no nonce, so an uncertain part is never repeated.
async fn post_telegram(
    ctx: &Ctx,
    config: &Config,
    chat: i64,
    topic: Option<i64>,
    event: &EventRecord,
) -> Result<String, Undelivered> {
    use crate::relay::telegram::{self, Api, Scope};
    let refused = |detail: String| Undelivered {
        class: ErrorClass::Rejected,
        detail,
    };
    let api = Api::from_config(config, &ctx.config_file).map_err(refused)?;
    let scope = Scope::of(&config.telegram)
        .ok_or_else(|| refused("set [telegram] owner before posting to Telegram".into()))?;
    let text = post_text(event);
    crate::relay::text::check(&text, &config.outgoing)
        .map_err(|e| refused(format!("refused by the outgoing text checks: {e}")))?;
    let sent = timeout(
        DISCORD_DEADLINE,
        telegram::send(&api, &scope, chat, topic, None, &text),
    )
    .await
    .map_err(|_| Undelivered {
        class: ErrorClass::InDoubt,
        detail: "no answer within the 30 s delivery deadline".into(),
    })?;
    let ids = |v: &[i64]| v.iter().map(ToString::to_string).collect::<Vec<_>>();
    match sent {
        telegram::Sent::Confirmed(v) => Ok(format!("message {}", ids(&v).join(" "))),
        telegram::Sent::Rejected(v, why) => Err(refused(with_ids(why, &ids(&v)))),
        telegram::Sent::Uncertain(v, why) => Err(Undelivered {
            class: ErrorClass::InDoubt,
            detail: with_ids(why, &ids(&v)),
        }),
    }
}

/// One Slack post within the delivery deadline; the thread it starts or joins is remembered.
async fn post_slack(
    ctx: &Ctx,
    config: &Config,
    channel: &str,
    thread: Option<&str>,
    event: &EventRecord,
) -> Result<String, Undelivered> {
    use crate::relay::slack::{self, Api};
    let api = Api::from_config(config, &ctx.config_file).map_err(|detail| Undelivered {
        class: ErrorClass::Rejected,
        detail,
    })?;
    let text = post_text(event);
    let sent = timeout(
        DISCORD_DEADLINE,
        slack::send(&api, &ctx.store, channel, thread, &text, &config.outgoing),
    )
    .await
    .map_err(|_| Undelivered {
        class: ErrorClass::InDoubt,
        detail: "no answer within the 30 s delivery deadline".into(),
    })?;
    match sent {
        Ok(ts) => Ok(format!("message {}", ts.join(" "))),
        Err((ts, e)) => Err(Undelivered {
            class: if e.uncertain {
                ErrorClass::InDoubt
            } else {
                ErrorClass::Rejected
            },
            detail: with_ids(e.to_string(), &ts),
        }),
    }
}

fn with_ids(why: String, ids: &[String]) -> String {
    if ids.is_empty() {
        why
    } else {
        format!("{why} (confirmed before it: message {})", ids.join(" "))
    }
}

async fn run_command(argv: &[String], event: &EventRecord) -> Result<(), Undelivered> {
    let json = serde_json::to_string(event).unwrap_or_default();
    let env = [("CATALY_EVENT", json.as_str())];
    let spec = Spec {
        argv,
        cwd: Some(Path::new("/")),
        env: &env,
        timeout: DESTINATION_TIMEOUT,
        kill_grace: KILL_GRACE,
        output_cap: DESTINATION_OUTPUT_CAP,
        output: Output::Capture,
    };
    let done = command::run(&spec).await.map_err(|e| Undelivered {
        class: e.class(),
        detail: e.to_string(),
    })?;
    if done.success() {
        return Ok(());
    }
    if done.timed_out {
        // The command may have acted before its time ran out.
        return Err(Undelivered {
            class: ErrorClass::InDoubt,
            detail: "time limit reached".into(),
        });
    }
    let said = if done.stderr.is_empty() {
        &done.stdout
    } else {
        &done.stderr
    };
    let first = String::from_utf8_lossy(said)
        .lines()
        .next()
        .unwrap_or_default()
        .to_string();
    let detail = format!("{:?}: {}", done.exit, super::event::one_line(&first, 200));
    Err(Undelivered {
        class: ErrorClass::Rejected,
        detail: crate::sys::secrets::mask(&detail).into_owned(),
    })
}

#[cfg(test)]
mod replay_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::file::string_list;
    use crate::jobs::tests::{ctx_with, fixture_shell};
    use crate::store::tests::event;

    // A cold shell can take seconds to launch on a loaded Windows runner. Observe the result
    // within the real delivery and kill budgets plus the time to record the result.
    const DELIVERY_SETTLE: Duration = DESTINATION_TIMEOUT
        .saturating_add(KILL_GRACE)
        .saturating_add(Duration::from_secs(3));

    #[tokio::test]
    async fn full_pages_drain_without_another_event() {
        let (ctx, _stop, _dir) = ctx_with("", "route-pages");
        let events = (0..100)
            .map(|_| event("j", "run.done", &["gone-a", "gone-b", "gone-c"]))
            .collect();
        let records = ctx.stream.append(events).await.unwrap();
        // Consume the batch's wake as an already-running router would.
        ctx.route_wake.notified().await;
        loop {
            deliver_waiting(&ctx).await.unwrap();
            // Drive only the pages the router wakes itself for; do not send another event.
            tokio::select! {
                biased;
                () = ctx.route_wake.notified() => {}
                () = std::future::ready(()) => break,
            }
        }
        let waiting = ctx.store.read(|r| r.waiting_deliveries(300)).await.unwrap();
        assert_eq!(waiting.len(), 0, "every queued destination must be drained");
        let states = ctx
            .store
            .read(move |r| {
                records
                    .into_iter()
                    .map(|record| r.deliveries(record.id))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .await
            .unwrap();
        assert_eq!(states.len(), 100);
        for deliveries in states {
            assert_eq!(deliveries.len(), 3);
            assert!(deliveries.iter().all(|(_, state, _)| state == "failed"));
        }
    }

    #[tokio::test]
    async fn deliveries_without_a_slot_stay_waiting_after_recovery() {
        let (ctx, _stop, _dir) = ctx_with(
            "[destinations.sink]\nkind = \"command\"\nargv = [\"true\"]\n",
            "route-waiting-recovery",
        );
        let events = (0..300)
            .map(|_| event("j", "run.done", &["sink"]))
            .collect();
        ctx.stream.append(events).await.unwrap();
        // Make acquiring a slot fail deterministically, without launching any commands.
        ctx.destination_slots.close();
        deliver_waiting(&ctx).await.unwrap();

        let recovered = ctx.store.recover(0).await.unwrap();
        assert_eq!(recovered.uncertain_deliveries, 0);
        let waiting = ctx.store.read(|r| r.waiting_deliveries(300)).await.unwrap();
        assert_eq!(
            waiting.len(),
            300,
            "unstarted deliveries must remain queued"
        );
    }

    #[tokio::test]
    async fn a_refused_replay_cannot_resolve_the_first_attempt() {
        for (outcome, expected) in [
            (Delivery::Failed, Delivery::UncertainFinal),
            (Delivery::Uncertain, Delivery::UncertainFinal),
            (Delivery::Sent, Delivery::Sent),
        ] {
            let send = std::future::ready((outcome, Some("receipt".into())));
            let receipt = replay_delivery(Some(crate::sys::now_ms()), send).await;
            assert_eq!(receipt, (expected, Some("receipt".into())));
        }
    }

    #[tokio::test]
    async fn interrupted_commands_are_not_replayed() {
        let (ctx, _stop, _dir) = ctx_with(
            "[destinations.sink]\nkind = \"command\"\nargv = [\"false\"]\n",
            "route-retry-recovery",
        );
        let records = ctx
            .stream
            .append(vec![event("j", "run.done", &["sink"])])
            .await
            .unwrap();
        let id = records[0].id;
        ctx.store
            .delivery(id, "sink".into(), Delivery::Attempting, None)
            .await
            .unwrap();
        assert_eq!(ctx.store.recover(0).await.unwrap().uncertain_deliveries, 1);
        deliver_waiting(&ctx).await.unwrap();
        let rows = ctx.store.read(move |r| r.deliveries(id)).await.unwrap();
        assert_eq!(rows[0].1, "uncertain", "the command was not executed again");
        assert!(
            ctx.store
                .read(|r| r.waiting_deliveries(10))
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn long_post_points_to_its_stored_body() {
        let (ctx, _stop, _dir) = ctx_with("", "route-body");
        let mut rich = event("j", "run.done", &[]);
        rich.body = Some("full job output\n".repeat(256));
        let records = ctx.stream.append(vec![rich]).await.unwrap();
        let record = &records[0];

        let posted = post_text(record);

        assert!(posted.contains(&format!("`cataly events --body {}`", record.id)));
        assert!(!posted.contains("full job output"));
        assert!(utf16_len(&posted) <= DISCORD_LIMIT);

        let mut boundary = record.clone();
        boundary.text = "x".into();
        let body = "漢".repeat(DISCORD_LIMIT - 13) + "```";
        boundary.body = Some(format!("{body}  \n"));
        let posted = post_text(&boundary);
        assert_eq!(utf16_len(&posted), DISCORD_LIMIT);
        assert!(posted.ends_with("'''\n```"), "{posted}");
        boundary.body = Some(format!("{body}😀"));
        assert!(post_text(&boundary).contains("cataly events --body"));
        boundary.body = Some("\n ".repeat(DISCORD_LIMIT));
        assert_eq!(post_text(&boundary), "x");
    }

    #[tokio::test]
    async fn command_destination_records_delivery_outcomes() {
        let dir = crate::sys::fs::tests::scratch("route-tmp");
        let target = dir.join("delivered.out");
        let path = target.to_str().unwrap();
        let mut sink = fixture_shell(
            r#"printf %s "$CATALY_EVENT" > "$0""#,
            &format!(
                "[IO.File]::WriteAllText('{}', $env:CATALY_EVENT)",
                path.replace('\'', "''")
            ),
        );
        if cfg!(unix) {
            sink.push(path.into());
        }
        let broken = fixture_shell(
            "echo nope >&2; exit 4",
            "[Console]::Error.WriteLine('nope'); exit 4",
        );
        let cfg = format!(
            "[destinations.sink]\nkind = \"command\"\nargv = {}\n\
             [destinations.broken]\nkind = \"command\"\nargv = {}\n",
            string_list(&sink),
            string_list(&broken),
        );
        let (ctx, stop, _dir) = ctx_with(&cfg, "route");
        ctx.stream
            .append(vec![event("j", "run.done", &["sink", "broken", "gone"])])
            .await
            .unwrap();
        let task = tokio::spawn(router(Arc::clone(&ctx)));
        let states = timeout(DELIVERY_SETTLE, async {
            loop {
                let states = ctx.store.read(|r| r.deliveries(1)).await.unwrap();
                if states.len() == 3
                    && states
                        .iter()
                        .all(|(_, s, _)| s != "waiting" && s != "attempting")
                {
                    break states;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("command deliveries did not settle");
        let by = |d: &str| states.iter().find(|(n, _, _)| n == d).cloned().unwrap();
        assert_eq!(by("sink").1, "sent");
        assert_eq!(by("broken").1, "failed");
        assert!(by("broken").2.unwrap().contains("nope"));
        assert_eq!(by("gone").1, "failed");
        let delivered: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(target).unwrap()).unwrap();
        assert_eq!(delivered["kind"], "run.done");
        stop.send(true).unwrap();
        task.await.unwrap().unwrap();
    }

    fn write_fanout_fixture(name: &str) {
        let event = std::env::var("CATALY_EVENT").expect("the delivery must provide its event");
        let record: EventRecord = serde_json::from_str(&event).unwrap();
        assert!(matches!(
            record.job.as_str(),
            "first-job" | "second-job" | "solo-job"
        ));
        let path = Path::new(&record.text).join(format!("{name}-{}", record.job));
        std::fs::write(path, event).unwrap();
    }

    #[test]
    #[ignore = "subprocess fixture for command fanout"]
    fn fanout_left_child() {
        write_fanout_fixture("left");
    }

    #[test]
    #[ignore = "subprocess fixture for command fanout"]
    fn fanout_right_child() {
        write_fanout_fixture("right");
    }

    #[tokio::test]
    async fn command_fanout_delivers_the_body_of_each_event() {
        let output = crate::sys::fs::tests::scratch("route-fanout-output");
        let dir = output.to_str().unwrap();
        // A real subprocess still receives the environment and writes its own output. Reuse
        // the test executable instead of cold-starting five concurrent PowerShell interpreters.
        let executable = std::env::current_exe().unwrap();
        let argv = |name: &str| {
            string_list(&[
                executable.to_str().unwrap().into(),
                "--exact".into(),
                format!("jobs::route::tests::fanout_{name}_child"),
                "--ignored".into(),
                "--nocapture".into(),
            ])
        };
        let cfg = format!(
            "[destinations.left]\nkind = \"command\"\nargv = {}\n\
             [destinations.right]\nkind = \"command\"\nargv = {}\n",
            argv("left"),
            argv("right"),
        );
        let (ctx, _stop, _dir) = ctx_with(&cfg, "route-fanout");
        let mut first = event("first-job", "run.done", &["left", "right"]);
        first.body = Some("first output\n".into());
        let mut second = event("second-job", "run.done", &["left", "right"]);
        second.body = Some("second output\n".into());
        let mut solo = event("solo-job", "run.done", &["left"]);
        solo.body = Some("solo output\n".into());
        for entry in [&mut first, &mut second, &mut solo] {
            entry.text = dir.into();
        }
        let records = ctx.stream.append(vec![first, second, solo]).await.unwrap();
        let slots = u32::try_from(ctx.destination_slots.available_permits()).unwrap();
        deliver_waiting(&ctx).await.unwrap();
        // A receipt is stored before its task releases the slot.
        let _slots = timeout(DELIVERY_SETTLE, ctx.destination_slots.acquire_many(slots))
            .await
            .expect("the fanout attempts did not release their slots")
            .unwrap();
        for record in records {
            let names: &[&str] = if record.job == "solo-job" {
                &["left"]
            } else {
                &["left", "right"]
            };
            let id = record.id;
            let rows = ctx.store.read(move |r| r.deliveries(id)).await.unwrap();
            assert_eq!(rows.len(), names.len());
            for &name in names {
                assert!(
                    rows.iter()
                        .any(|(d, state, _)| d == name && state == "sent"),
                    "{} to {name}: {rows:?}",
                    record.job
                );
                let delivered: serde_json::Value = serde_json::from_str(
                    &std::fs::read_to_string(output.join(format!("{name}-{}", record.job)))
                        .unwrap(),
                )
                .unwrap();
                assert_eq!(delivered, serde_json::to_value(&record).unwrap());
            }
        }
    }
}
