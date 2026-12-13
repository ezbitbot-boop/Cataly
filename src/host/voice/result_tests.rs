use std::sync::atomic::{AtomicBool, Ordering};

use super::*;
use crate::host::inbox::{LEAD, Mailbox};
use crate::relay::http::tests::{Seen, canned};
use crate::store::tests::open_temp;

const REQUEST: &str = "v-codex:1234567890abcdef1234567890abcdef1234567890abcdef";
const ROOM: &str = "100000000000000004";
const CHANNEL: &str = r#"{"id":"100000000000000004","type":0,"guild_id":"100000000000000001"}"#;
const ACK: &str = r#"{"id":"101","channel_id":"100000000000000004"}"#;

fn config() -> Arc<Config> {
    Arc::new(
        crate::config::parse(
            r#"
[discord]
guild = "100000000000000001"
owner = "100000000000000002"
channels = ["100000000000000004"]
[voice]
enabled = true
provider = "codex"
voice_channel = "100000000000000003"
text_channel = "100000000000000004"
"#,
        )
        .unwrap(),
    )
}

async fn admit(store: &Store) {
    Mailbox {
        store: store.clone(),
        target: LEAD.into(),
    }
    .admit(&Message {
        sender: "voice".into(),
        text: format!(
            "[Codex voice route 100000000000000001:100000000000000002:{ROOM}]\n{}",
            cataly_voice::lead_request(REQUEST, "Do the work", true),
        ),
        urgent: true,
        owner: true,
        identity: None,
        request_id: Some(REQUEST.into()),
    })
    .await
    .unwrap();
}

async fn discord(replies: &[(u16, &str)]) -> (RestNow, Seen) {
    let (base, seen) = canned(
        replies
            .iter()
            .map(|(status, body)| {
                format!(
                    "HTTP/1.1 {status} fixture\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len(),
                )
            })
            .collect(),
    )
    .await;
    let rest = Arc::new(Rest::new(base, "fixture", None).unwrap());
    (Arc::new(move || Ok(Arc::clone(&rest))), seen)
}

fn posts(seen: &Seen) -> Vec<Value> {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|request| request.starts_with("POST "))
        .map(|request| {
            assert!(request.starts_with(&format!("POST /api/channels/{ROOM}/messages ")));
            serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap()
        })
        .collect()
}

#[tokio::test]
async fn codex_result_allows_correction_after_validation_and_definite_rejection() {
    let (store, writer, _dir) = open_temp("voice-result-correction");
    admit(&store).await;
    let (_config_tx, config) = watch::channel(config());
    let (rest, seen) = discord(&[(200, CHANNEL), (403, "{}"), (200, CHANNEL), (200, ACK)]).await;
    let result = CodexResult {
        store: &store,
        config: &config,
        rest: &rest,
    };

    let invalid = result.post(REQUEST, "", "Hello {name}").await.unwrap_err();
    assert!(
        invalid.contains("unfilled template field {name}"),
        "{invalid}"
    );
    assert_eq!(posts(&seen), Vec::<Value>::new());
    let rejected = result.post(REQUEST, "", "Work finished").await.unwrap_err();
    assert!(rejected.contains("403"), "{rejected}");
    result
        .post(REQUEST, "Summary", "Corrected work result")
        .await
        .unwrap();
    let repeated = result.post(REQUEST, "", "Duplicate").await.unwrap_err();
    assert!(repeated.contains("already attempted"), "{repeated}");

    let requests = posts(&seen);
    assert_eq!(requests.len(), 2, "only the rejected and corrected posts");
    assert_eq!(
        requests[1]["content"],
        "[Voice work result] Summary\nCorrected work result"
    );
    assert_eq!(requests[0]["nonce"], requests[1]["nonce"]);
    assert_eq!(requests[1]["enforce_nonce"], true);
    drop(store);
    writer.join().unwrap().unwrap();
}

#[tokio::test]
async fn codex_result_allows_manual_reply_after_config_changes_before_post() {
    let (store, writer, _dir) = open_temp("voice-result-config");
    admit(&store).await;
    let (config_tx, config_rx) = watch::channel(config());
    let (rest, seen) = discord(&[(200, CHANNEL), (200, CHANNEL), (200, ACK)]).await;
    let change = AtomicBool::new(true);
    let rest: RestNow = Arc::new(move || {
        if change.swap(false, Ordering::Relaxed) {
            config_tx.send_replace(config());
        }
        rest()
    });
    let result = CodexResult {
        store: &store,
        config: &config_rx,
        rest: &rest,
    };

    let changed = result.post(REQUEST, "", "Before reload").await.unwrap_err();
    assert!(
        changed.contains("configuration changed before"),
        "{changed}"
    );
    assert_eq!(posts(&seen), Vec::<Value>::new());
    result.post(REQUEST, "", "After reload").await.unwrap();
    let requests = posts(&seen);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["content"], "[Voice work result]\nAfter reload");
    drop(store);
    writer.join().unwrap().unwrap();
}

#[tokio::test]
async fn codex_result_returns_a_rate_limit_without_retrying_the_post() {
    let (store, writer, _dir) = open_temp("voice-result-rate-limit");
    admit(&store).await;
    let (_config_tx, config) = watch::channel(config());
    let (rest, seen) = discord(&[
        (200, CHANNEL),
        (429, r#"{"retry_after":5}"#),
        (200, CHANNEL),
        (200, ACK),
    ])
    .await;
    let result = CodexResult {
        store: &store,
        config: &config,
        rest: &rest,
    };
    let limited = tokio::time::timeout(Duration::from_secs(2), result.post(REQUEST, "", "First"))
        .await
        .unwrap()
        .unwrap_err();
    assert!(limited.contains("rate limited"), "{limited}");
    result.post(REQUEST, "", "Retry after limit").await.unwrap();
    assert_eq!(posts(&seen).len(), 2);
    drop(store);
    writer.join().unwrap().unwrap();
}

#[tokio::test]
async fn codex_result_never_repeats_after_a_confirmed_part_or_uncertain_post() {
    for (name, text, replies, expected_posts, error) in [
        (
            "partial",
            "finished work ".repeat(220),
            vec![(200, CHANNEL), (200, ACK), (403, "{}")],
            2,
            "some parts were posted",
        ),
        (
            "uncertain",
            "finished work".into(),
            vec![(200, CHANNEL), (502, "{}"), (200, ACK)],
            1,
            "uncertain: HTTP 502",
        ),
    ] {
        let (store, writer, dir) = open_temp(name);
        admit(&store).await;
        let (_config_tx, config) = watch::channel(config());
        let (rest, seen) = discord(&replies).await;
        let result = CodexResult {
            store: &store,
            config: &config,
            rest: &rest,
        };
        let failure = result.post(REQUEST, "", &text).await.unwrap_err();
        assert!(failure.contains(error), "{name}: {failure}");
        drop(store);
        writer.join().unwrap().unwrap();

        let (store, writer) =
            Store::open_in_scratch(&dir, &dir.join("cataly.db"), &dir.join("backup")).unwrap();
        let result = CodexResult {
            store: &store,
            config: &config,
            rest: &rest,
        };
        let repeated = result.post(REQUEST, "", "Repeat?").await.unwrap_err();
        assert!(repeated.contains("already attempted"), "{name}: {repeated}");
        assert_eq!(posts(&seen).len(), expected_posts, "{name}");
        drop(store);
        writer.join().unwrap().unwrap();
    }
}
