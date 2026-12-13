//! One subscription POST and the corresponding authenticated sideband upgrade.

use std::time::Duration;

use cataly_voice::{CodexConnection, Io};
use hyper::Method;
use hyper::header::{ACCEPT_ENCODING, AUTHORIZATION, HeaderMap, HeaderName, HeaderValue, LOCATION};
use ring::rand::{SecureRandom as _, SystemRandom};
use serde_json::json;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::{
    client::IntoClientRequest, handshake::client, protocol::WebSocketConfig,
};

use crate::relay::http::{self, Base, Kind, Outcome, Policy, Request};

use super::account::{Login, valid_identifier};

const CALL_ORIGIN: &str = "https://chatgpt.com";
const CALL_PATH: &str = "/backend-api/codex/realtime/calls?intent=quicksilver&architecture=avas";
const CONTROL_HOST: &str = "api.openai.com";
const WIRE_CAP: usize = 256 * 1024;
const INVALID_LOCATION: &str = "Invalid Codex voice call location";

pub(super) fn validate_offer(offer: &str, voice: &str) -> Result<(), String> {
    if !valid_sdp(offer)
        || !matches!(
            voice,
            "arbor" | "breeze" | "cove" | "ember" | "juniper" | "maple" | "sol" | "spruce" | "vale"
        )
    {
        return Err("Invalid Codex subscription voice offer".into());
    }
    Ok(())
}

pub(super) async fn connect(
    offer: &str,
    voice: &str,
    instructions: &str,
    login: Login,
) -> Result<CodexConnection, String> {
    let base = Base::parse(CALL_ORIGIN).map_err(|_| "Invalid Codex voice origin")?;
    let headers = identity_headers(&login)?;
    let (answer, id) = post_offer(&base, offer, voice, instructions, &headers, &login).await?;
    let request = control_request(&id, headers)?;
    let config = WebSocketConfig::default()
        .read_buffer_size(8 * 1024)
        .write_buffer_size(0)
        .max_write_buffer_size(8 * 1024)
        .max_message_size(Some(WIRE_CAP))
        .max_frame_size(Some(WIRE_CAP));
    let (control, _) = timeout(Duration::from_secs(8), async {
        let io = http::connect(true, CONTROL_HOST, 443)
            .await
            .map_err(|_| ())?;
        let io: Box<dyn Io> = Box::new(io);
        tokio_tungstenite::client_async_with_config(request, io, Some(config))
            .await
            .map_err(|_| ())
    })
    .await
    .map_err(|_| "Codex voice sideband connection timed out")?
    .map_err(|()| "Codex voice sideband connection failed")?;
    Ok(CodexConnection::new(
        answer,
        control,
        login.token,
        login.account,
    ))
}

async fn post_offer(
    base: &Base,
    offer: &str,
    voice: &str,
    instructions: &str,
    headers: &[(HeaderName, HeaderValue)],
    login: &Login,
) -> Result<(String, String), String> {
    let mut headers = headers.to_vec();
    headers.push((ACCEPT_ENCODING, HeaderValue::from_static("identity")));
    let body = json!({
        "sdp": offer,
        "session": {
            "model": "gpt-live-1-codex",
            "instructions": instructions,
            "audio": {
                "input": {"transcription": {"model": "gpt-4o-mini-transcribe"}},
                "output": {"voice": voice}
            },
            "delegation": {"type": "client"}
        }
    });
    let request = Request {
        method: Method::POST,
        path: CALL_PATH,
        headers,
        json: Some(body.to_string().into()),
        kind: Kind::Once,
    };
    let policy = Policy {
        attempt: Duration::from_secs(24),
        attempts: 1,
        budget: Duration::ZERO,
    };
    let response = match http::call(base, &request, policy, |_| {}).await {
        Outcome::Done(response) if matches!(response.status, 200 | 201) => response,
        Outcome::Rejected(response) if (300..400).contains(&response.status) => {
            return Err("Codex subscription voice offer redirect was refused".into());
        }
        Outcome::Rejected(_) | Outcome::Done(_) => {
            return Err("OpenAI declined subscription voice access".into());
        }
        Outcome::RateLimited(_) | Outcome::Uncertain(_) | Outcome::Failed(_) => {
            return Err("Codex subscription voice offer failed".into());
        }
    };
    let id = call_id(&response.headers)?;
    let answer =
        std::str::from_utf8(&response.body).map_err(|_| "Invalid Codex voice answer encoding")?;
    if !valid_sdp(answer) || login.reflected_in(answer) || login.reflected_in(id) {
        return Err("Invalid Codex subscription voice answer".into());
    }
    Ok((answer.to_owned(), id.to_owned()))
}

fn identity_headers(login: &Login) -> Result<Vec<(HeaderName, HeaderValue)>, String> {
    let mut bearer = HeaderValue::from_str(&format!("Bearer {}", login.token))
        .map_err(|_| "Invalid Codex voice authorization header")?;
    let mut account =
        HeaderValue::from_str(&login.account).map_err(|_| "Invalid Codex voice account header")?;
    bearer.set_sensitive(true);
    account.set_sensitive(true);
    let mut headers = vec![
        (AUTHORIZATION, bearer),
        (HeaderName::from_static("chatgpt-account-id"), account),
        (
            HeaderName::from_static("openai-alpha"),
            HeaderValue::from_static("quicksilver=v2"),
        ),
    ];
    for name in ["session-id", "thread-id", "x-session-id"] {
        let mut bytes = [0; 16];
        SystemRandom::new()
            .fill(&mut bytes)
            .map_err(|_| "Could not create a Codex voice correlation ID")?;
        let [
            time_low_a,
            time_low_b,
            time_low_c,
            time_low_d,
            time_mid_a,
            time_mid_b,
            version,
            version_tail,
            variant,
            variant_tail,
            suffix @ ..,
        ] = bytes;
        let uuid = format!(
            "{}-{}-{}-{}-{}",
            crate::sys::hex(&[time_low_a, time_low_b, time_low_c, time_low_d]),
            crate::sys::hex(&[time_mid_a, time_mid_b]),
            crate::sys::hex(&[(version & 0x0f) | 0x40, version_tail]),
            crate::sys::hex(&[(variant & 0x3f) | 0x80, variant_tail]),
            crate::sys::hex(&suffix),
        );
        let value =
            HeaderValue::from_str(&uuid).map_err(|_| "Invalid Codex voice correlation header")?;
        headers.push((HeaderName::from_static(name), value));
    }
    Ok(headers)
}

fn control_request(
    id: &str,
    headers: Vec<(HeaderName, HeaderValue)>,
) -> Result<client::Request, String> {
    // The validated ID is the only part of the response allowed to influence this request.
    let mut request = format!("wss://{CONTROL_HOST}/v1/live/{id}")
        .into_client_request()
        .map_err(|_| "Invalid Codex voice sideband request")?;
    request.headers_mut().extend(headers);
    Ok(request)
}

fn valid_sdp(sdp: &str) -> bool {
    let mut lines = sdp.lines();
    if sdp.len() > WIRE_CAP || sdp.contains('\0') || lines.next() != Some("v=0") {
        return false;
    }
    let mut media = lines.filter(|line| line.starts_with("m="));
    media
        .next()
        .is_some_and(|line| line.starts_with("m=audio "))
        && media.next().is_none()
}

fn call_id(headers: &HeaderMap) -> Result<&str, &'static str> {
    let single = |name| {
        let all = headers.get_all(name);
        let mut values = all.iter();
        let first = values.next();
        if values.next().is_some() {
            return Err("Duplicate Codex voice call identifier header");
        }
        first
            .map(|value| {
                value
                    .to_str()
                    .map_err(|_| "Invalid Codex voice call identifier header")
            })
            .transpose()
    };
    let header = single("openai-session-id")?;
    let id = if let Some(location) = single(LOCATION.as_str())? {
        let id = location_id(location)?;
        if header.is_some_and(|candidate| candidate != id) {
            return Err("Conflicting Codex voice call identifiers");
        }
        id
    } else {
        header.ok_or("Missing Codex voice call identifier")?
    };
    if id
        .strip_prefix("rtc_")
        .is_some_and(|part| part.len() <= 128 && valid_identifier(part))
        || is_uuid(id)
    {
        Ok(id)
    } else {
        Err("Invalid Codex voice call identifier")
    }
}

fn location_id(location: &str) -> Result<&str, &'static str> {
    if location.is_empty()
        || location.len() > 512
        || location
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
        || location.contains(['?', '#', '\\', ','])
    {
        return Err(INVALID_LOCATION);
    }
    let path = if let Some(authority) = location
        .strip_prefix("https://")
        .or_else(|| location.strip_prefix("//"))
    {
        let (host, path) = authority.split_once('/').ok_or(INVALID_LOCATION)?;
        if !matches!(host, "chatgpt.com" | CONTROL_HOST) {
            return Err(INVALID_LOCATION);
        }
        path
    } else {
        if location
            .split('/')
            .next()
            .is_some_and(|segment| segment.contains(':'))
        {
            return Err(INVALID_LOCATION);
        }
        location
    };
    path.trim_end_matches('/')
        .rsplit('/')
        .next()
        .ok_or(INVALID_LOCATION)
}

fn is_uuid(id: &str) -> bool {
    id.len() == 36
        && id.bytes().enumerate().all(|(i, byte)| match i {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => byte.is_ascii_hexdigit(),
        })
}

#[cfg(test)]
#[path = "transport_tests.rs"]
mod tests;
