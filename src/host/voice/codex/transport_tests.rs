use super::*;
use crate::relay::http::tests::canned;

const OFFER: &str = "v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\n";
const ANSWER: &str = "v=0\r\nm=audio 49170 UDP/TLS/RTP/SAVPF 111\r\n";

fn fixture_login() -> Login {
    Login {
        token: "fixture.subscription.token".into(),
        account: "fixture-account".into(),
    }
}

fn response(status: &str, header: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\n{header}content-length: {}\r\n\r\n{body}",
        body.len()
    )
}

#[tokio::test]
async fn sends_the_literal_subscription_offer_and_scopes_sideband_to_the_fixed_origin() {
    let login = fixture_login();
    let headers = identity_headers(&login).unwrap();
    let (base, seen) = canned(vec![response(
        "201 Created",
        "location: https://chatgpt.com/provider/location/rtc_fixture\r\nopenai-session-id: rtc_fixture\r\n",
        ANSWER,
    )]).await;
    let (answer, id) = post_offer(
        &base,
        OFFER,
        "cove",
        "Fixture instructions",
        &headers,
        &login,
    )
    .await
    .unwrap();
    assert_eq!(answer, ANSWER);
    let requests = seen.lock().unwrap();
    let [raw] = requests.as_slice() else {
        panic!("expected one offer POST")
    };
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("POST /api/backend-api/codex/realtime/calls?intent=quicksilver&architecture=avas HTTP/1.1\r\n"));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(body).unwrap(),
        json!({
            "sdp": OFFER,
            "session": {
                "model": "gpt-live-1-codex",
                "instructions": "Fixture instructions",
                "audio": {
                    "input": {"transcription": {"model": "gpt-4o-mini-transcribe"}},
                    "output": {"voice": "cove"}
                },
                "delegation": {"type": "client"}
            }
        })
    );
    let upgrade = control_request(&id, headers).unwrap();
    assert_eq!(upgrade.uri(), "wss://api.openai.com/v1/live/rtc_fixture");
    for name in [
        "authorization",
        "chatgpt-account-id",
        "openai-alpha",
        "session-id",
        "thread-id",
        "x-session-id",
    ] {
        let value = upgrade.headers().get(name).unwrap();
        assert!(
            head.lines()
                .any(|line| line == format!("{name}: {}", value.to_str().unwrap()))
        );
    }
    assert_eq!(
        upgrade.headers()[AUTHORIZATION],
        "Bearer fixture.subscription.token"
    );
    assert_eq!(upgrade.headers()["chatgpt-account-id"], "fixture-account");
    assert_eq!(upgrade.headers()["openai-alpha"], "quicksilver=v2");
    assert!(upgrade.headers()[AUTHORIZATION].is_sensitive());
    assert!(upgrade.headers()["chatgpt-account-id"].is_sensitive());
}

#[tokio::test]
async fn declines_redirects_and_credentials_reflected_in_answers_or_call_identifiers() {
    let login = fixture_login();
    let headers = identity_headers(&login).unwrap();
    for (wire, expected) in [
        (
            response(
                "307 Temporary Redirect",
                "location: /rtc_fixture\r\n",
                "fixture.subscription.token",
            ),
            "Codex subscription voice offer redirect was refused",
        ),
        (
            response(
                "200 OK",
                "openai-session-id: rtc_fixture-account\r\n",
                ANSWER,
            ),
            "Invalid Codex subscription voice answer",
        ),
        (
            response(
                "201 Created",
                "openai-session-id: rtc_fixture\r\n",
                &format!("{ANSWER}a=fixture.subscription.token\r\n"),
            ),
            "Invalid Codex subscription voice answer",
        ),
    ] {
        let (base, seen) = canned(vec![wire]).await;
        let error = post_offer(
            &base,
            OFFER,
            "cove",
            "Fixture instructions",
            &headers,
            &login,
        )
        .await
        .unwrap_err();
        assert_eq!(error, expected);
        assert_eq!(seen.lock().unwrap().len(), 1);
    }
}

#[test]
fn rejects_ambiguous_or_non_official_location_metadata() {
    let mut headers = HeaderMap::new();
    headers.insert("openai-session-id", HeaderValue::from_static("rtc_fixture"));
    for bad in [
        "https://chatgpt.com@somewhere.invalid/rtc_fixture",
        "//somewhere.invalid/rtc_fixture",
        "/rtc_fixture?credential=fixture",
        "/rtc_other",
        "/rtc_%2f",
    ] {
        headers.insert(LOCATION, HeaderValue::from_static(bad));
        assert!(call_id(&headers).is_err(), "accepted {bad}");
    }
    headers.insert(LOCATION, HeaderValue::from_static("/rtc_fixture"));
    assert_eq!(call_id(&headers).unwrap(), "rtc_fixture");
    headers.append(LOCATION, HeaderValue::from_static("/rtc_fixture"));
    assert!(call_id(&headers).is_err());
}
