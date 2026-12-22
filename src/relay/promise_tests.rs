use super::parse::{candidates, cues, read, stops};
use super::*;
use crate::sys::fs::tests::Scratch;

const MIN: i64 = 60_000;
const HOUR: i64 = 60 * MIN;

/// 2026-12-10 20:00 at +09:00.
fn now() -> i64 {
    at("2026-12-10T20:00:00+09:00")
}

fn zone() -> TimeZone {
    TimeZone::fixed(jiff::tz::offset(9))
}

fn at(text: &str) -> i64 {
    text.parse::<Timestamp>().unwrap().as_millisecond()
}

fn kinds(text: &str) -> Vec<Kind> {
    read(text, now(), &zone())
        .into_iter()
        .map(|p| p.kind)
        .collect()
}

/// The answer that left the owner waiting: a check at a time and a word when work ends, both kept.
#[test]
fn a_time_and_an_end_in_one_answer_are_both_promises() {
    assert_eq!(
        kinds("22:25에 직접 확인하고, 그 전에 끝나면 바로 알려 줄게."),
        [Kind::By(at("2026-12-10T22:25:00+09:00")), Kind::When]
    );
    assert_eq!(
        kinds("I'll check it myself at 22:25, and if it finishes before then I'll let you know."),
        [Kind::By(at("2026-12-10T22:25:00+09:00")), Kind::When]
    );
}

#[test]
fn times_of_day_are_read_in_both_languages() {
    let cases = [
        ("오후 3시에 다시 볼게요.", "2026-12-11T15:00:00+09:00"),
        ("10시 반에 결과 올려 드릴게요.", "2026-12-10T22:30:00+09:00"),
        ("내일 9시에 보고하겠습니다.", "2026-12-11T09:00:00+09:00"),
        (
            "밤 11시 20분에 확인해서 알려 줄게",
            "2026-12-10T23:20:00+09:00",
        ),
        ("23:40까지 정리해서 올릴게요", "2026-12-10T23:40:00+09:00"),
        ("I'll check again at 22:25.", "2026-12-10T22:25:00+09:00"),
        ("I will report back by 10pm.", "2026-12-10T22:00:00+09:00"),
        (
            "I'll post an update around 9:30 tonight.",
            "2026-12-10T21:30:00+09:00",
        ),
        (
            "I'll get back to you at 9 tomorrow.",
            "2026-12-11T09:00:00+09:00",
        ),
        (
            "Will check at 7 a.m. and report.",
            "2026-12-11T07:00:00+09:00",
        ),
    ];
    for (text, due) in cases {
        assert_eq!(kinds(text), [Kind::By(at(due))], "{text}");
    }
}

#[test]
fn delays_count_from_the_answer() {
    let cases = [
        ("30분 후에 다시 확인할게.", 30 * MIN),
        ("약 1시간 뒤에 알려 드릴게요.", HOUR),
        ("한 시간 반 뒤에 보고할게요.", 90 * MIN),
        ("20분 안에 올릴게", 20 * MIN),
        ("2시간 정도 후에 결과 공유하겠습니다.", 2 * HOUR),
        ("I'll get back to you in 30 minutes.", 30 * MIN),
        ("I will check again in about an hour.", HOUR),
        ("I'll post the numbers within 15 mins.", 15 * MIN),
        ("I'll report in half an hour.", 30 * MIN),
    ];
    for (text, delay) in cases {
        assert_eq!(kinds(text), [Kind::By(now() + delay)], "{text}");
    }
}

#[test]
fn repeats_are_read_in_both_languages() {
    let cases = [
        ("30분마다 한 줄씩 보고할게요.", 30 * MIN),
        ("30분마다 한 줄", 30 * MIN),
        ("30분마다 확인하고 알려드릴게요", 30 * MIN),
        ("1시간마다 보고 드릴게요", HOUR),
        ("1시간마다 진행 상황 올릴게", HOUR),
        ("매시간 확인하겠습니다.", HOUR),
        ("2시간 간격으로 알려 드릴게요.", 2 * HOUR),
        ("I'll post an update every hour.", HOUR),
        ("Every 30 minutes, I'll post an update.", 30 * MIN),
        ("I will report every 30 minutes until it is done.", 30 * MIN),
        ("I'll send an hourly update.", HOUR),
    ];
    for (text, period) in cases {
        assert_eq!(kinds(text), [Kind::Every(period)], "{text}");
    }
}

#[test]
fn a_word_when_work_ends_is_read_in_both_languages() {
    for text in [
        "끝나면 바로 알려 줄게.",
        "결과 나오는 대로 올릴게요.",
        "완료되자마자 보고하겠습니다.",
        "작업 세션이 보고하면 바로 알려 드릴게요",
        "작업이 종료되면 바로 보고할게요",
        "레인 보고 오면 알려드릴게요.",
        "결과 받으면 바로 알려드릴게요.",
        "답이 오면 알려드릴게요.",
        "다 되면 알려드릴게요.",
        "CI 통과하면 말씀드릴게요.",
        "I'll let you know when it finishes.",
        "I'll update you when the work session reports back",
        "I'll update you when I hear back.",
        "Once the run is done, I'll post the numbers.",
        "I will report as soon as CI passes.",
        "If it ends early I'll tell you.",
    ] {
        assert_eq!(kinds(text), [Kind::When], "{text}");
        assert_eq!(candidates(text).len(), 1, "{text}");
    }
}

/// A time told in the past, an estimate with no word of the speaker's own, or a time a promise
/// does not go with is no promise.
#[test]
fn past_times_and_estimates_promise_nothing() {
    for text in [
        "22:25에 확인했어요.",
        "21:15에 끝났습니다.",
        "학습은 23:00 종료 예정입니다.",
        "ETA 23:00",
        "어제 3시에 보고했습니다.",
        "1시간 동안 돌렸어요.",
        "The job finished at 21:15.",
        "Training ETA is 23:00.",
        "I checked at 9:30 and it was fine.",
        "The run is expected to end in 40 minutes.",
        "알게 되면 좋겠네요.",
        "main에 직접 푸시되면 안 되니까 PR로 올릴게.",
        "It runs every hour on its own.",
        "version 2.10 is out",
    ] {
        assert_eq!(kinds(text), [], "{text}: {:?}", kinds(text));
    }
}

#[test]
fn a_past_clause_beside_a_promise_leaves_the_promise() {
    assert_eq!(
        kinds("21:15에 끝났고 22:00에 로그를 다시 볼게요."),
        [Kind::By(at("2026-12-10T22:00:00+09:00"))]
    );
    assert_eq!(
        kinds("The run ended at 21:15; I'll check the logs again at 22:00."),
        [Kind::By(at("2026-12-10T22:00:00+09:00"))]
    );
    for (text, minutes) in [
        ("돌려놨으니 30분 뒤에 확인할게요.", 30),
        (
            "작업 세션을 띄웠으니 1시간 뒤에 결과 확인해서 알려드릴게요.",
            60,
        ),
        ("올렸으니까 10분 뒤 확인할게요.", 10),
        ("I started the build so I'll check in 20 minutes.", 20),
        ("I checked at 19:15 so I'll check again in 20 minutes.", 20),
    ] {
        assert_eq!(kinds(text), [Kind::By(now() + minutes * MIN)], "{text}");
    }
}

#[test]
fn every_time_is_kept_and_the_shortest_repeat_wins() {
    assert_eq!(
        kinds("23시에 볼게요. 그 전에 30분 뒤에 한 번 확인할게요."),
        [
            Kind::By(now() + 30 * MIN),
            Kind::By(at("2026-12-10T23:00:00+09:00"))
        ]
    );
    assert_eq!(
        kinds("학습 끝나는 00:20쯤과 결과판 나오는 02:10쯤에 각각 알려 줄게."),
        [
            Kind::By(at("2026-12-11T00:20:00+09:00")),
            Kind::By(at("2026-12-11T02:10:00+09:00")),
        ]
    );
    assert_eq!(
        kinds("I'll update every hour.\nIf it is busy I'll update every 30 minutes."),
        [Kind::Every(30 * MIN)]
    );
}

/// What is checked may be told in the past (`끝났는지`, `whether it finished`); the check is still
/// promised for its time.
#[test]
fn an_indirect_question_keeps_the_time() {
    let cases = [
        ("22:25에 끝났나 확인할게요.", "2026-12-10T22:25:00+09:00"),
        (
            "I'll check at 22:25 that it finished.",
            "2026-12-10T22:25:00+09:00",
        ),
        (
            "22:25에 끝났는지 확인하고 알려 줄게.",
            "2026-12-10T22:25:00+09:00",
        ),
        (
            "30분 뒤에 결과가 나왔는지 확인할게요.",
            "2026-12-10T20:30:00+09:00",
        ),
        ("23시에 다 됐는지 볼게요.", "2026-12-10T23:00:00+09:00"),
        (
            "21:30에 학습이 돌기 시작했는지 직접 볼게",
            "2026-12-10T21:30:00+09:00",
        ),
        (
            "I'll check at 22:25 whether the run finished and let you know.",
            "2026-12-10T22:25:00+09:00",
        ),
    ];
    for (text, due) in cases {
        assert_eq!(kinds(text)[0], Kind::By(at(due)), "{text}");
    }
}

#[test]
fn completed_objects_do_not_move_a_future_english_commitment_into_the_past() {
    for text in [
        "I'll follow up in 30 minutes with the confirmed numbers.",
        "I'll send the verified build in 30 minutes.",
    ] {
        assert_eq!(kinds(text), [Kind::By(now() + 30 * MIN)], "{text}");
    }
    let text = "I'll post the results at 22:25 once I've verified the fix.";
    assert!(kinds(text).contains(&Kind::By(at("2026-12-10T22:25:00+09:00"))));
}

#[test]
fn the_time_of_a_completed_action_is_not_a_new_promise() {
    for text in [
        "14:05에 시작한 학습이 끝나면 알려드릴게요.",
        "14:05에 시작한 뒤로 계속 돌고 있는데, 끝나면 알려드릴게요.",
        "19:30에 올린 PR 리뷰 결과 나오면 공유할게요.",
        "I'll tell you when the run that started at 19:10 finishes.",
    ] {
        assert_eq!(kinds(text), [Kind::When], "{text}");
    }
    for text in [
        "I'll summarize the job that finished at 19:30.",
        "I'll get back to you about the job that finished at 19:30.",
        "I'll have a look at what they posted at 19:30.",
        "I'll review the message you sent at 19:30.",
    ] {
        assert_eq!(kinds(text), [], "{text}");
    }
    for text in [
        "I've verified it at 19:30 and will report again at 21:00.",
        "I ran it at 19:00 and I'll report at 21:00.",
        "I'll check at 21:00 what was posted at 19:30.",
        "When the build started at 19:00 it failed, so I'll report by 21:00.",
        "19:30에 확인한 후로 변화가 없어서, 21:00에 다시 볼게요.",
    ] {
        assert_eq!(
            kinds(text),
            [Kind::By(at("2026-12-10T21:00:00+09:00"))],
            "{text}"
        );
    }
}

#[test]
fn future_perfect_clauses_keep_the_promised_time() {
    for (text, time) in [
        ("21:00에 확인한 후 알려드릴게요.", "21:00"),
        ("21:00에 확인한 후엔 알려드릴게요.", "21:00"),
        ("밤 10시에 돌린 뒤 결과 알려드릴게요.", "22:00"),
        ("I'll have it finished by 21:00.", "21:00"),
        ("I'll have posted it by 21:00.", "21:00"),
        ("I'll have the results posted by 9pm.", "21:00"),
        ("I'll get it verified by 21:00.", "21:00"),
        ("I'll keep you posted at 21:00.", "21:00"),
        ("I'll get you started at 21:00.", "21:00"),
        ("We'll be finished by 21:00 and I'll report.", "21:00"),
        ("I'll make sure it's posted by 21:00.", "21:00"),
        (
            "Once I have checked the logs at 21:00, I'll report.",
            "21:00",
        ),
        ("Once I have checked at 21:00, I'll report.", "21:00"),
        ("Once I've checked at 21:00, I'll report.", "21:00"),
    ] {
        assert!(
            kinds(text).contains(&Kind::By(at(&format!("2026-12-10T{time}:00+09:00")))),
            "{text}"
        );
    }
}

#[test]
fn night_hours_are_read_after_midnight() {
    let late = at("2026-12-10T23:00:00+09:00");
    let read_at = |text: &str| {
        read(text, late, &zone())
            .into_iter()
            .map(|p| p.kind)
            .collect::<Vec<_>>()
    };
    for (text, due) in [
        ("밤 1시에 확인하고 알려 줄게.", "2026-12-11T01:00:00+09:00"),
        ("밤 12시 반에 볼게요.", "2026-12-11T00:30:00+09:00"),
        ("I'll check tonight at 12:30.", "2026-12-11T00:30:00+09:00"),
        ("밤 11시 반에 볼게요.", "2026-12-10T23:30:00+09:00"),
    ] {
        assert_eq!(read_at(text), [Kind::By(at(due))], "{text}");
    }
    let morning = at("2026-12-10T08:00:00+09:00");
    let found = read("I'll check at 10 tonight.", morning, &zone());
    assert_eq!(found[0].kind, Kind::By(at("2026-12-10T22:00:00+09:00")));
}

/// A repeat that describes something else, a negation, a start time or a duration promises
/// nothing.
#[test]
fn look_alikes_promise_nothing() {
    for text in [
        "10분마다 갱신되는 현황 파일로 바로 답할게.",
        "The dashboard refreshes every 5 minutes, I'll keep it open.",
        "10시까지는 기다리지 않을게요.",
        "빌드는 오래 걸릴 거야.",
        "결과는 내일 나올 예정입니다.",
        "40분 안팎이면 될 거예요.",
        "17:26부터 다듬는 중이고 계속 할게.",
        "I won't check again at 22:00.",
        "I'll fix 2, 3 and 4 by 2, then rest.",
        "99999999999999999999분 뒤에 확인할게요.",
        "I'll report in 99999999999999999999 minutes.",
    ] {
        assert_eq!(kinds(text), [], "{text}");
    }
}

#[test]
fn the_end_of_a_repeat_is_read_and_starts_nothing() {
    for text in [
        "보고는 여기서 그만할게요.",
        "이제 1시간마다 하던 보고는 그만할게요.",
        "이번이 마지막 보고입니다.",
        "더 이상 보고하지 않을게요.",
        "This is the final update.",
        "OK, no more hourly updates.",
        "I'll stop the hourly updates now.",
    ] {
        assert!(stops(text), "{text}");
        assert_eq!(kinds(text), [], "{text}");
    }
    for text in [
        "30분마다 보고할게요.",
        "마지막 보고 시각: 21:10",
        "Since my last update nothing changed.",
        "보고서 작성을 마칠게요.",
        "I won't stop the hourly updates.",
        "Please let me know if I should stop the updates.",
        "There are no more updates from upstream; I'll post here every hour.",
    ] {
        assert!(!stops(text), "{text}");
    }
    assert_eq!(
        kinds("There are no more updates from upstream; I'll post here every hour."),
        [Kind::Every(HOUR)]
    );
}

/// A span told in parts is one cue of its whole length, for the rules and for Jev alike.
#[test]
fn a_span_in_parts_is_read_whole() {
    let cases = [
        ("1시간 30분마다 보고할게요.", Kind::Every(90 * MIN)),
        (
            "한 시간 반마다 확인하고 알려드릴게요.",
            Kind::Every(90 * MIN),
        ),
        (
            "I'll post an update every 1 hour and 30 minutes.",
            Kind::Every(90 * MIN),
        ),
        (
            "I'll post an update every hour and thirty minutes.",
            Kind::Every(90 * MIN),
        ),
        (
            "Every hour and a half, I'll post an update.",
            Kind::Every(90 * MIN),
        ),
        ("1시간 30분 뒤에 확인할게요.", Kind::By(now() + 90 * MIN)),
        (
            "I'll check in 1 hour and 30 minutes.",
            Kind::By(now() + 90 * MIN),
        ),
        (
            "I'll check in one hour and thirty minutes.",
            Kind::By(now() + 90 * MIN),
        ),
        (
            "I'll report back in an hour and a half.",
            Kind::By(now() + 90 * MIN),
        ),
    ];
    for (text, kind) in cases {
        assert_eq!(kinds(text), [kind], "{text}");
        assert_eq!(cues(text, now(), &zone()), [kind], "{text}");
    }
}

/// An `and` that does not join the parts of a span still ends its clause.
#[test]
fn a_span_leaves_a_plain_and_a_clause_end() {
    assert_eq!(
        kinds("I'll check in 1 hour and won't ping you before then."),
        [Kind::By(now() + HOUR)]
    );
    assert_eq!(
        kinds("I'll post every hour and won't ping you in between."),
        [Kind::Every(HOUR)]
    );
    assert_eq!(
        kinds("I'll check in 1 hour and post again in 30 minutes."),
        [Kind::By(now() + 30 * MIN), Kind::By(now() + HOUR)]
    );
    assert_eq!(
        cues(
            "I'll check in 1 hour and post again in 30 minutes.",
            now(),
            &zone()
        ),
        [Kind::By(now() + HOUR), Kind::By(now() + 30 * MIN)]
    );
}

/// Candidates are whole sentences, trimmed, in the order said: the caller cuts what it sends.
#[test]
fn candidates_are_wider_than_promises() {
    let long = format!("{} 끝나면 공유.", "가".repeat(300));
    let found = candidates(&format!(
        "  학습은 23:00 종료 예정입니다.  \n아무 시각 없는 줄.\n{long}"
    ));
    assert_eq!(found, ["학습은 23:00 종료 예정입니다.".to_string(), long]);
}

#[test]
fn a_work_session_is_named_only_as_a_word() {
    assert!(named("i'll report when ci finishes", "ci"));
    assert!(named("w2 is done. next", "w2"));
    assert!(!named("i'll send the decision when it finishes", "ci"));
    assert!(!named("see w2-extra", "w2"));
    assert!(!named("see ci.build", "ci"));
}

// The watch passes through the same Outbox/PartState/PartDone writes as a live relay.

fn held(tag: &str) -> (Store, Jobs, Scratch, watch::Sender<bool>) {
    let (ctx, stop, dir) = crate::jobs::tests::ctx_with("", tag);
    (
        ctx.store.clone(),
        crate::jobs::tests::jobs_of(&ctx),
        dir,
        stop,
    )
}

async fn due_events(store: &Store) -> Vec<crate::store::EventRecord> {
    store
        .read(|r| r.events_after(0, 100))
        .await
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == EventKind::PromiseDue.name())
        .collect()
}

async fn kept(store: &Store) -> Vec<Kept> {
    store
        .read(|r| r.coord_all(PROMISE))
        .await
        .unwrap()
        .into_iter()
        .map(|d| serde_json::from_str(&d.body).unwrap())
        .collect()
}

async fn post(store: &Store, source: &str, to: &str, text: &str, confirm: bool) {
    let message = source.split('~').next().unwrap();
    store
        .relay(RelayWrite::Handed {
            relay: "discord".into(),
            room: "channel".into(),
            message: message.into(),
            seq: message.parse().unwrap(),
            target: crate::host::inbox::LEAD.into(),
            request_id: format!("discord:channel:{message}"),
            digest: "d".into(),
            words: None,
        })
        .await
        .unwrap();
    store
        .relay(RelayWrite::Outbox {
            recall: None,
            relay: "discord".into(),
            room: "channel".into(),
            source: source.into(),
            parts: vec![(format!("n{source}"), text.into(), false)],
            to: Some(to.into()),
            files: None,
        })
        .await
        .unwrap();
    if confirm {
        store
            .relay(RelayWrite::PartDone {
                relay: "discord".into(),
                room: "channel".into(),
                source: source.into(),
                idx: 0,
                remote: "m".into(),
                linked: true,
            })
            .await
            .unwrap();
    }
}

async fn pending(store: &Store) -> Vec<PostedPart> {
    store.read(|r| r.pending_answers(100)).await.unwrap()
}

async fn notices(store: &Store) -> Vec<crate::store::promise::PromiseNotice> {
    store
        .read(|r| r.promise_notices("discord", 100))
        .await
        .unwrap()
}

async fn drain(store: &Store) {
    for p in pending(store).await {
        classify(store, note(p, false), None, Language::Korean)
            .await
            .unwrap();
    }
}

fn due(p: &Kept) -> i64 {
    match p.watch {
        Schedule::By { at } | Schedule::Every { due: at, .. } => at + GRACE_MS,
        Schedule::When { .. } => panic!("not a time promise"),
    }
}

#[tokio::test]
async fn only_a_confirmed_post_in_the_promising_answers_destination_keeps_a_watch() {
    for (i, (to, confirmed, wakes)) in [
        ("thread-b", true, false),
        ("thread-b", false, true),
        ("thread-a", true, true),
        ("channel", true, true),
    ]
    .into_iter()
    .enumerate()
    {
        let (store, jobs, _dir, _stop) = held(&format!("promise-dest-{i}"));
        post(&store, "13", "thread-a", "Starting.", true).await;
        post(
            &store,
            "13~draft",
            "thread-b",
            "30분 뒤에 다시 볼게요.",
            true,
        )
        .await;
        // Record the follow-up before classification, as after a hub restart.
        post(&store, "13~done", to, "Done.", confirmed).await;
        drain(&store).await;
        let all = kept(&store).await;
        assert_eq!(all.len(), 1);
        check(&store, &jobs, due(&all[0]) - 1).await.unwrap();
        assert_eq!(due_events(&store).await.len(), 0);
        check(&store, &jobs, due(&all[0])).await.unwrap();
        let events = due_events(&store).await;
        assert_eq!(
            events.len(),
            usize::from(wakes),
            "{to} confirmed={confirmed}"
        );
        if wakes {
            assert!(events[0].urgent);
            assert_eq!(
                crate::jobs::event::field(events[0].fields.as_deref(), "room").as_deref(),
                Some("thread-b")
            );
        }
        assert_eq!(kept(&store).await.len(), 0);
    }
}

#[tokio::test]
async fn unfinished_post_is_not_a_promise_and_a_retried_read_does_not_replace_it() {
    let (store, _, _dir, _stop) = held("promise-pending");
    post(&store, "13", "channel", "I'll report in 30 minutes.", false).await;
    assert_eq!(pending(&store).await.len(), 0);
    post(&store, "13", "channel", "I'll report in 30 minutes.", true).await;
    let p = pending(&store).await.remove(0);
    for _ in 0..2 {
        classify(&store, note(p.clone(), false), None, Language::Korean)
            .await
            .unwrap();
    }
    assert_eq!(kept(&store).await.len(), 1);
    assert_eq!(notices(&store).await.len(), 1);
    assert_eq!(pending(&store).await.len(), 0);
}

#[tokio::test]
async fn an_expired_promise_is_not_the_timers_follow_up() {
    let (store, jobs, _dir, _stop) = held("promise-expired-timer");
    post(&store, "13", "origin-thread", "The work has started.", true).await;
    drain(&store).await;
    let mark = store.read(Reads::last_post_id).await.unwrap();
    post(
        &store,
        "13~promise",
        "other-thread",
        "I'll report in 30 minutes.",
        true,
    )
    .await;
    drain(&store).await;
    check(&store, &jobs, due(&kept(&store).await[0]))
        .await
        .unwrap();
    assert_eq!(kept(&store).await.len(), 0);

    post(
        &store,
        "14",
        "origin-thread",
        "A different room's update.",
        true,
    )
    .await;
    drain(&store).await;
    let followed = || {
        timer_followed(
            &store,
            "discord".into(),
            "channel".into(),
            "13".into(),
            mark,
        )
    };
    assert!(!followed().await.unwrap());
    post(&store, "15", "other-thread", "The results are in.", true).await;
    drain(&store).await;
    assert!(followed().await.unwrap());
}

#[tokio::test]
async fn a_due_promise_keeps_an_old_request_answerable_after_the_watch_ends() {
    let (store, jobs, dir, _stop) = held("promise-retention");
    post(&store, "13", "thread", "The work has started.", true).await;
    post(&store, "14", "other", "The work has started.", true).await;
    for message in ["13", "14"] {
        store
            .relay(RelayWrite::Finish {
                relay: "discord".into(),
                room: "channel".into(),
                message: message.into(),
                state: Some("delivered".into()),
            })
            .await
            .unwrap();
    }
    store
        .relay(RelayWrite::Baseline {
            relay: "discord".into(),
            room: "channel".into(),
            position: 14,
            parent: None,
        })
        .await
        .unwrap();
    post(
        &store,
        "13~promise",
        "thread",
        "I'll report in 30 minutes.",
        true,
    )
    .await;
    drain(&store).await;
    let watch = kept(&store).await.remove(0);

    // A recent follow-up made a promise on a request already just past its retention cutoff.
    let now = now_ms();
    let old = now - 7 * 24 * HOUR - 1;
    let db = rusqlite::Connection::open(dir.join("cataly.db")).unwrap();
    db.execute("UPDATE handoffs SET updated_ms = ?1", [old])
        .unwrap();
    db.execute(
        "UPDATE outbox_parts SET updated_ms = ?1 WHERE source IN ('13', '14')",
        [old],
    )
    .unwrap();
    store.maintain(now).await.unwrap();
    assert!(
        store
            .read(|r| r.handoff("discord", "channel", "14"))
            .await
            .unwrap()
            .is_none()
    );

    check(&store, &jobs, due(&watch)).await.unwrap();
    assert_eq!(due_events(&store).await.len(), 1);
    assert!(kept(&store).await.is_empty());
    store.maintain(now).await.unwrap();
    let (handoff, parts) = store
        .read(|r| {
            Ok((
                r.handoff("discord", "channel", "13")?,
                r.parts("discord", "channel", "13")?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(handoff.unwrap().answer, "posted");
    assert_eq!(parts[0].destination.as_deref(), Some("thread"));
}

#[tokio::test]
async fn a_promise_does_not_wake_for_a_deleted_request() {
    let (store, jobs, _dir, _stop) = held("promise-deleted");
    post(&store, "13", "thread", "I'll report in 30 minutes.", true).await;
    drain(&store).await;
    let deadline = due(&kept(&store).await[0]);
    store
        .relay(RelayWrite::Answer {
            relay: "discord".into(),
            room: "channel".into(),
            message: "13".into(),
            answer: "dropped".into(),
        })
        .await
        .unwrap();
    check(&store, &jobs, deadline).await.unwrap();
    assert_eq!(due_events(&store).await.len(), 0);
    assert_eq!(kept(&store).await.len(), 0);
}

#[tokio::test]
async fn repeats_end_on_a_real_stop_or_two_missed_periods() {
    let (store, jobs, _dir, _stop) = held("promise-repeat");
    post(&store, "13", "channel", "1시간마다 보고 드릴게요.", true).await;
    post(
        &store,
        "14",
        "channel",
        "I won't stop the hourly updates.",
        true,
    )
    .await;
    drain(&store).await;
    // The negative statement is not a stop, and counts as a post in the right room.
    let first = due(&kept(&store).await[0]);
    check(&store, &jobs, first).await.unwrap();
    assert_eq!(due_events(&store).await.len(), 0);
    let second = due(&kept(&store).await[0]);
    check(&store, &jobs, second).await.unwrap();
    assert_eq!(due_events(&store).await.len(), 1);
    let third = due(&kept(&store).await[0]);
    check(&store, &jobs, third).await.unwrap();
    let events = due_events(&store).await;
    let ids: Vec<_> = events
        .iter()
        .filter_map(|event| crate::jobs::event::field(event.fields.as_deref(), "id"))
        .collect();
    assert!(matches!(ids.as_slice(), [first, second] if first != second));
    assert_eq!(kept(&store).await.len(), 0);
    post(&store, "15", "channel", "I'll report every hour.", true).await;
    post(&store, "16", "channel", "This is the final update.", true).await;
    drain(&store).await;
    assert_eq!(kept(&store).await.len(), 0);
}

#[tokio::test]
async fn an_idle_poll_picks_up_the_first_answer_then_its_watch_and_expired_stop_marks() {
    let (store, jobs, _dir, _stop) = held("promise-poll");
    let poll = |before| store.read(move |r| r.promise_poll(PAGE, END, before));
    assert_eq!(poll(0).await.unwrap(), (Vec::new(), false));
    post(&store, "13", "thread", "I'll report in 30 minutes.", true).await;
    let (mut answers, _) = poll(0).await.unwrap();
    let answer = answers.pop().unwrap();
    assert_eq!(answer.text.as_deref(), Some("I'll report in 30 minutes."));
    classify(&store, note(answer, false), None, Language::English)
        .await
        .unwrap();
    assert_eq!(poll(0).await.unwrap(), (Vec::new(), true));

    end(&store, "discord:channel/13").await.unwrap();
    let marks = store.read(|r| r.coord_all(END)).await.unwrap();
    let oldest = marks.iter().map(|doc| doc.at_ms).min().unwrap();
    let newest = marks.iter().map(|doc| doc.at_ms).max().unwrap();
    assert_eq!(poll(oldest).await.unwrap(), (Vec::new(), false));
    assert_eq!(poll(oldest + 1).await.unwrap(), (Vec::new(), true));
    check(&store, &jobs, newest + WATCH_MS * 2 + 1)
        .await
        .unwrap();
    assert_eq!(store.read(|r| r.coord_all(END)).await.unwrap(), Vec::new());
}

#[tokio::test]
async fn end_records_a_barrier_even_before_any_watch_exists() {
    let (store, _, _dir, _stop) = held("promise-end-pending");
    post(&store, "13", "thread", "I'll report in 30 minutes.", true).await;
    assert!(
        end(&store, "discord:channel/13")
            .await
            .unwrap()
            .starts_with('0')
    );
    drain(&store).await;
    assert_eq!(kept(&store).await.len(), 0);
    assert_eq!(notices(&store).await.len(), 0);
    post(
        &store,
        "13~second",
        "thread",
        "I'll report in an hour.",
        true,
    )
    .await;
    drain(&store).await;
    assert_eq!(kept(&store).await.len(), 1);
}

#[tokio::test]
async fn a_work_report_starts_the_grace_window_for_the_actual_thread() {
    let (store, jobs, dir, _stop) = held("promise-work-report");
    let db = rusqlite::Connection::open(dir.join("cataly.db")).unwrap();
    db.execute(
        "INSERT INTO lanes (key,state,thread,opened_ms,revision,record)
        VALUES ('w1','running','discord:thread',1,0,'{}')",
        [],
    )
    .unwrap();
    let answer = "푸시되면 그 SHA로 깨울게. 다른 레인 결과는 05:25~05:35로 예상해.";
    assert_eq!(
        read(answer, at("2026-12-10T05:12:00+09:00"), &zone())
            .into_iter()
            .map(|p| p.kind)
            .collect::<Vec<_>>(),
        [Kind::When]
    );
    post(&store, "13", "thread", answer, true).await;
    drain(&store).await;
    let watches = kept(&store).await;
    assert!(
        matches!(&watches[..], [watch] if matches!(watch.watch, Schedule::When { .. })),
        "{watches:?}"
    );
    let report = watches[0].anchor.at_ms + 30 * MIN;
    check(&store, &jobs, report - 1).await.unwrap();
    assert_eq!(due_events(&store).await.len(), 0);
    db.execute(
        "INSERT INTO reports (key,number,run_id,at_ms,kind,text,evidence,new_items,relay)
        VALUES ('w1',1,'r',?1,'progress','ready','{}',0,'not posted')",
        [report],
    )
    .unwrap();
    check(&store, &jobs, report + GRACE_MS - 1).await.unwrap();
    assert_eq!(due_events(&store).await.len(), 0);
    check(&store, &jobs, report + GRACE_MS).await.unwrap();
    let events = due_events(&store).await;
    assert_eq!(events.len(), 1);
    assert!(events[0].text.contains("work.report"), "{}", events[0].text);
}

#[tokio::test]
async fn password_is_masked_before_rule_or_model_reading() {
    let (store, _, _dir, _stop) = held("promise-mask");
    let secret = "sample-private-value";
    post(
        &store,
        "13",
        "channel",
        &format!("I'll check password={secret} in 30 minutes."),
        true,
    )
    .await;
    let candidate = note(pending(&store).await.remove(0), true);
    assert!(
        candidate
            .sentences
            .sentences()
            .iter()
            .all(|s| !s.contains(secret))
    );
    classify(&store, candidate, None, Language::Korean)
        .await
        .unwrap();
    assert_eq!(kept(&store).await.len(), 1);
    assert!(!kept(&store).await[0].said.contains(secret));
}

#[tokio::test]
async fn jev_decides_when_it_answers_and_rules_apply_when_it_does_not() {
    for (i, (text, choice, expected)) in [
        ("결과 공유는 30분 뒤로.", Some("yes"), true),
        ("I'll check in 30 minutes.", Some("no"), false),
        ("I'll check in 30 minutes.", None, true),
    ]
    .into_iter()
    .enumerate()
    {
        let (store, _, _dir, _stop) = held(&format!("promise-jev-{i}"));
        let text = format!(
            "{} **Password:** `synthetic-fig-value` and `Authorization: Basic ZXhhbXBsZTphYmMxMjM=`.\nThis unrelated line must stay local.",
            text.trim_end_matches('.'),
        );
        post(&store, "13", "thread-b", &text, true).await;
        let candidate = note(pending(&store).await.remove(0), true);
        let due = candidate.post.at_ms + 30 * MIN;
        let response = choice.map_or_else(String::new, |choice| {
            let body = serde_json::json!({
                "model": "test-judge",
                "answers": {"s1c1": {
                    "type": "choice", "choice": choice,
                    "confidence": 1.0, "probabilities": {"yes": 0.5, "no": 0.5}
                }},
                "usage": {"input_tokens": 1, "output_tokens": 1}
            })
            .to_string();
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
        });
        let (base, seen) = crate::relay::http::tests::canned(vec![response]).await;
        let judge = Judge::for_test(base, Duration::from_secs(2));
        classify(&store, candidate, Some(judge), Language::Korean)
            .await
            .unwrap();
        let watches = kept(&store).await;
        let saved_notices = notices(&store).await;
        if expected {
            assert!(
                matches!(&watches[..], [watch] if matches!(watch.watch, Schedule::By { at } if at == due)),
                "{watches:?}"
            );
            assert!(
                matches!(&saved_notices[..], [notice] if notice.destination == "thread-b" && notice.text.starts_with("약속이 등록되었습니다 · ")),
                "{saved_notices:?}"
            );
        } else {
            assert_eq!(watches.len(), 0);
            assert_eq!(saved_notices.len(), 0);
        }
        assert_eq!(pending(&store).await.len(), 0);
        let calls = seen.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert!(!calls[0].contains("unrelated line"));
        assert!(calls[0].contains("[masked]"));
        assert!(!calls[0].contains("synthetic-fig-value"));
        assert!(!calls[0].contains("ZXhhbXBsZTphYmMxMjM="));
    }
}

/// A loopback Jev receives only the masked candidate sentences, not the other lines or credentials.
#[tokio::test]
async fn jev_receives_only_the_masked_candidate_sentence() {
    let (store, _, _dir, _stop) = held("promise-jev-basic");
    let basic = "ZGVwbG95OnN5bnRoZXRpYzEyMzQ=";
    let password = "hunter2-sample";
    let text = format!(
        "The deploy finished and the logs are clean.\n\
         Authorization: Basic {basic}\n\
         Proxy: https://deploy:{password}@proxy.example:8080\n\
         I'll retry the call with `Authorization: Basic {basic}` against \
         https://deploy:{password}@api.example/v1 and report in 30 minutes.\n\
         I'll check https://opaque@host.example with Authorization: Basic YTpi \
         and Authorization: Bearer short.key in 10 minutes.\n\
         Nothing else changed today."
    );
    post(&store, "13", "thread-b", &text, true).await;
    let candidate = note(pending(&store).await.remove(0), true);
    // The lines of their own name no time, so only the masked text shows them.
    for line in [
        "\nAuthorization: Basic [masked]\n",
        "\nProxy: https://[masked]@proxy.example:8080\n",
    ] {
        assert!(candidate.text.contains(line), "{}", candidate.text);
    }
    assert!(!candidate.text.contains(basic), "{}", candidate.text);
    assert!(!candidate.text.contains(password), "{}", candidate.text);
    let only = "i'll retry the call with authorization: basic [masked] against \
                https://[masked]@api.example/v1 and report in 30 minutes.";
    let short = "i'll check https://[masked]@host.example with authorization: basic [masked] \
                 and authorization: bearer [masked] in 10 minutes.";
    assert_eq!(candidate.sentences.sentences(), [only, short]);
    let body = serde_json::json!({
        "model": "test-judge",
        "answers": {"s1c1": {
            "type": "choice", "choice": "yes",
            "confidence": 1.0, "probabilities": {"yes": 1.0, "no": 0.0}
        }, "s2c1": {
            "type": "choice", "choice": "no",
            "confidence": 1.0, "probabilities": {"yes": 0.0, "no": 1.0}
        }},
        "usage": {"input_tokens": 1, "output_tokens": 1}
    })
    .to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let (base, seen) = crate::relay::http::tests::canned(vec![response]).await;
    let judge = Judge::for_test(base, Duration::from_secs(2));
    classify(&store, candidate, Some(judge), Language::English)
        .await
        .unwrap();
    let calls = seen.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    let request = &calls[0];
    let (_, sent) = request.split_once("\r\n\r\n").unwrap();
    let sent: serde_json::Value = serde_json::from_str(sent).unwrap();
    assert_eq!(
        sent["state"],
        format!(
            "1. {}\n2. {}",
            serde_json::json!(only),
            serde_json::json!(short)
        )
    );
    assert_eq!(
        sent["questions"]
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        ["s1c1", "s2c1"]
    );
    let lower = request.to_lowercase();
    for absent in [
        basic.to_lowercase(),
        password.to_string(),
        "the deploy finished".into(),
        "proxy.example".into(),
        "nothing else changed".into(),
        "opaque".into(),
        "ytpi".into(),
        "short.key".into(),
    ] {
        assert!(!lower.contains(&absent), "{absent}: {request}");
    }
    let watches = kept(&store).await;
    assert_eq!(watches.len(), 1);
    assert!(!watches[0].said.contains(password), "{}", watches[0].said);
}
