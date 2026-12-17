//! The WebSocket transport: `wss://<api>/v1/live/sessions`, `session.start` first, audio as base64
//! PCM in `session.input_audio.append` and `session.output_audio.delta`.

use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

use super::{
    Endpoint, Link, LinkEvent, Out, RealtimeLink, SESSIONS_PATH, WRITE, classify, open_socket,
};
use crate::audio::samples;
use crate::host::VoiceHost;
use crate::text::short;

/// The WebSocket transport.
pub struct WebSocket;

impl RealtimeLink for WebSocket {
    async fn open<H: VoiceHost>(
        host: &Arc<H>,
        endpoint: &Endpoint,
        key: &str,
        session: Value,
    ) -> Result<Link, String> {
        let start =
            json!({"type": "session.start", "event_id": "cataly_start", "session": session});
        let mut ws = open_socket(
            host.as_ref(),
            endpoint,
            SESSIONS_PATH,
            ("authorization", &format!("Bearer {key}")),
            &start,
            "session.start",
        )
        .await?;
        let (mut link, mut out_rx, in_tx) = Link::new();
        link.task = tokio::spawn(async move {
            let reason = loop {
                tokio::select! {
                    out = out_rx.recv() => {
                        let msg = match out {
                            None | Some(Out::Close) => break "closed by the session".to_string(),
                            Some(Out::Event(v)) => v.to_string(),
                            Some(Out::Audio(pcm)) => json!({
                                "type": "session.input_audio.append",
                                "audio": crate::b64::encode(&pcm),
                            })
                            .to_string(),
                        };
                        match timeout(WRITE, ws.send(Message::text(msg))).await {
                            Ok(Ok(())) => {}
                            Ok(Err(e)) => break format!("write failed: {e}"),
                            Err(_) => break "write took over 5 s".into(),
                        }
                    }
                    incoming = ws.next() => {
                        let event = match incoming {
                            None => break "the provider closed the socket".into(),
                            Some(Err(e)) => break format!("socket error: {}", short(&e.to_string())),
                            Some(Ok(Message::Close(c))) => {
                                break format!("closed by the provider ({})",
                                    c.map_or(0, |c| u16::from(c.code)));
                            }
                            Some(Ok(Message::Text(text))) => decode(text.as_str()),
                            Some(Ok(Message::Binary(_))) => LinkEvent::Malformed,
                            Some(Ok(_)) => continue,
                        };
                        if in_tx.send(event).await.is_err() {
                            break "session gone".into();
                        }
                    }
                }
            };
            let _ = in_tx.send(LinkEvent::Closed(reason)).await;
            let _ = timeout(WRITE, ws.close(None)).await;
        });
        Ok(link)
    }
}

/// Output audio becomes samples; everything else stays an event.
fn decode(text: &str) -> LinkEvent {
    match classify(text) {
        LinkEvent::Event(v)
            if v.get("type").and_then(Value::as_str) == Some("session.output_audio.delta") =>
        {
            match v
                .get("delta")
                .and_then(Value::as_str)
                .and_then(crate::b64::decode)
            {
                Some(bytes) => LinkEvent::Audio(samples(&bytes)),
                None => LinkEvent::Malformed,
            }
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_audio_is_decoded() {
        let t = json!({"type": "session.output_audio.delta",
            "delta": crate::b64::encode(&[1, 0, 2, 0])})
        .to_string();
        assert!(matches!(decode(&t), LinkEvent::Audio(s) if s == vec![1, 2]));
        let bad = json!({"type": "session.output_audio.delta", "delta": "!"}).to_string();
        assert!(matches!(decode(&bad), LinkEvent::Malformed));
    }
}
