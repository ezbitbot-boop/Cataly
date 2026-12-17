//! The realtime model link (VOICE-11, VOICE-12; owner decision 11). One session logic talks to the
//! provider through a [`Link`]: JSON messages both ways, 24 kHz mono PCM in and out. The
//! [`RealtimeLink`] transports differ only in how they start the session and carry those:
//!
//! - [`WebSocket`] (GPT-Live): `session.start` as the first event; audio as base64 PCM inside JSON
//!   events.
//! - [`WebRtc`] (GPT-Live): the session configuration and an SDP offer in one HTTPS POST; audio as
//!   Opus over SRTP; events over the `oai-events` data channel (str0m, sans-I/O).
//! - [`Gemini`] (Gemini Live): `setup` as the first message; audio as base64 PCM inside JSON
//!   messages; each connection is resumed on a new one before the server ends it.
//!
//! Config selects the provider and transport; no other is ever started.

mod codex;
pub(crate) use codex::INSTRUCTIONS as CODEX_INSTRUCTIONS;
mod gemini;
mod rtc;
mod ws;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::SinkExt;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

use crate::host::{Io, VoiceHost};
use crate::settings::{Provider, Transport};
use crate::text::short;

pub use gemini::{GEMINI_PATH, Gemini};
pub use rtc::WebRtc;
pub use ws::WebSocket;

/// Events and audio buffered towards the provider before the link counts as stuck.
const OUT_QUEUE: usize = 512;
/// Events and audio buffered from the provider.
const IN_QUEUE: usize = 1024;
/// Path of the GPT-Live session endpoint.
pub const SESSIONS_PATH: &str = "/v1/live/sessions";
/// WebSocket handshake deadline after the connection is open; Gemini gives a resumed connection
/// the same until its `setupComplete`.
const HANDSHAKE: Duration = Duration::from_secs(10);
/// One WebSocket write may take this long.
const WRITE: Duration = Duration::from_secs(5);
/// Largest provider message over a WebSocket.
const FRAME_MAX: usize = 16 * 1024 * 1024;

/// A WebSocket transport's connection.
type Socket = WebSocketStream<Box<dyn Io>>;

/// Opens a WebSocket to `path` with the key in the `auth` header (name, value) and sends `first`,
/// the message that starts the session; `what` names it in errors.
async fn open_socket<H: VoiceHost>(
    host: &H,
    endpoint: &Endpoint,
    path: &str,
    (name, value): (&'static str, &str),
    first: &Value,
    what: &str,
) -> Result<Socket, String> {
    let io = host
        .connect(endpoint.tls, &endpoint.host, endpoint.port)
        .await?;
    let scheme = if endpoint.tls { "wss" } else { "ws" };
    let mut request = format!("{scheme}://{}:{}{path}", endpoint.host, endpoint.port)
        .into_client_request()
        .map_err(|e| format!("bad realtime URL: {e}"))?;
    let value = HeaderValue::from_str(value)
        .map_err(|_| "the key holds characters a header cannot carry".to_string())?;
    request.headers_mut().insert(name, value);
    let config = WebSocketConfig::default()
        .max_message_size(Some(FRAME_MAX))
        .max_frame_size(Some(FRAME_MAX));
    let (mut ws, _) = timeout(
        HANDSHAKE,
        tokio_tungstenite::client_async_with_config(request, io, Some(config)),
    )
    .await
    .map_err(|_| "realtime handshake timed out".to_string())?
    .map_err(|e| format!("realtime handshake failed: {}", short(&e.to_string())))?;
    timeout(WRITE, ws.send(Message::text(first.to_string())))
        .await
        .map_err(|_| format!("{what} write timed out"))?
        .map_err(|e| format!("{what} write failed: {e}"))?;
    Ok(ws)
}

/// What the provider sent.
#[derive(Debug, Clone)]
pub enum LinkEvent {
    /// A JSON event or message (other than output audio).
    Event(Value),
    /// Output audio, 24 kHz mono.
    Audio(Vec<i16>),
    /// An event that is not a JSON object with a `type`: a provider failure (VOICE req. 64).
    Malformed,
    /// The link ended.
    Closed(String),
}

/// What the session sends.
#[derive(Debug)]
pub(crate) enum Out {
    Event(Value),
    /// Input audio, 24 kHz mono 16-bit little-endian.
    Audio(Vec<u8>),
    /// Ends the transport at once.
    Close,
}

/// A running link.
pub struct Link {
    tx: mpsc::Sender<Out>,
    rx: mpsc::Receiver<LinkEvent>,
    task: JoinHandle<()>,
    busy: Arc<AtomicBool>,
}

impl Link {
    fn new() -> (Self, mpsc::Receiver<Out>, mpsc::Sender<LinkEvent>) {
        let (tx, out_rx) = mpsc::channel(OUT_QUEUE);
        let (in_tx, rx) = mpsc::channel(IN_QUEUE);
        let link = Self {
            tx,
            rx,
            task: tokio::spawn(async {}),
            busy: Arc::new(AtomicBool::new(false)),
        };
        (link, out_rx, in_tx)
    }

    /// Queues an event; false when the link is gone or stuck.
    pub(crate) fn send(&self, event: Value) -> bool {
        self.tx.try_send(Out::Event(event)).is_ok()
    }

    /// Queues input audio; false when the link is gone or stuck.
    pub(crate) fn audio(&self, pcm: Vec<u8>) -> bool {
        self.tx.try_send(Out::Audio(pcm)).is_ok()
    }

    pub(crate) fn pending_work(&self) -> bool {
        self.busy.load(Ordering::Acquire)
    }

    /// The next provider event; `Closed` once the link ended.
    pub(crate) async fn recv(&mut self) -> LinkEvent {
        self.rx
            .recv()
            .await
            .unwrap_or_else(|| LinkEvent::Closed("link ended".into()))
    }

    /// Asks the transport to end after what it already received: those events still arrive, then
    /// `Closed`. False when the link is gone or stuck.
    pub(crate) fn end(&self) -> bool {
        self.tx.try_send(Out::Close).is_ok()
    }

    /// Ends the transport now (the force-terminate of VOICE req. 64).
    pub(crate) fn terminate(&self) {
        let _ = self.tx.try_send(Out::Close);
        self.task.abort();
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Where the provider lives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    /// TLS (`https`) or plain loopback (`http`).
    pub tls: bool,
    /// Host name.
    pub host: String,
    /// Port.
    pub port: u16,
}

impl Endpoint {
    /// `https://host[:port]`, or `http://` for a loopback host (tests).
    ///
    /// # Errors
    /// The base is not a scheme and host, or plain HTTP points beyond loopback.
    pub fn parse(base: &str) -> Result<Self, String> {
        let (tls, rest) = if let Some(r) = base.strip_prefix("https://") {
            (true, r)
        } else if let Some(r) = base.strip_prefix("http://") {
            (false, r)
        } else {
            return Err("api_base must start with https://".into());
        };
        let authority = rest.trim_end_matches('/');
        if authority.contains('/') || authority.is_empty() {
            return Err("api_base must be a scheme and host only".into());
        }
        let (host, port) = match authority.rsplit_once(':') {
            Some((h, p)) => (h, p.parse().map_err(|_| "invalid port".to_string())?),
            None => (authority, if tls { 443 } else { 80 }),
        };
        if !tls && !matches!(host, "127.0.0.1" | "localhost" | "[::1]") {
            return Err("plain http is allowed only for a loopback host".into());
        }
        Ok(Self {
            tls,
            host: host.to_string(),
            port,
        })
    }

    /// The base URL again, with `path` appended.
    #[must_use]
    pub fn url(&self, path: &str) -> String {
        let scheme = if self.tls { "https" } else { "http" };
        format!("{scheme}://{}:{}{path}", self.host, self.port)
    }
}

/// A transport that can start a realtime session.
pub trait RealtimeLink {
    /// Starts the session described by `session` (the `session` object of `session.start`, or
    /// Gemini's `setup`) and returns the running link. The link reports the provider's start
    /// (`session.started`, `setupComplete`) like any other event.
    fn open<H: VoiceHost>(
        host: &Arc<H>,
        endpoint: &Endpoint,
        key: &str,
        session: Value,
    ) -> impl Future<Output = Result<Link, String>> + Send;
}

/// Opens the configured provider and transport.
pub(crate) async fn open<H: VoiceHost>(
    provider: &Provider,
    transport: Transport,
    host: &Arc<H>,
    endpoint: &Endpoint,
    key: &str,
    session: Value,
) -> Result<Link, String> {
    match (provider, transport) {
        (Provider::OpenAi { .. }, Transport::WebSocket) => {
            WebSocket::open(host, endpoint, key, session).await
        }
        (Provider::OpenAi { .. }, Transport::WebRtc) => {
            WebRtc::open(host, endpoint, key, session).await
        }
        (Provider::Gemini { .. }, Transport::WebSocket) => {
            Gemini::open(host, endpoint, key, session).await
        }
        (Provider::Gemini { .. }, Transport::WebRtc) => {
            Err("Gemini Live runs over WebSocket only".into())
        }
        (Provider::Codex, Transport::WebRtc) => WebRtc::open_codex(host, endpoint, session).await,
        (Provider::Codex, Transport::WebSocket) => {
            Err("Codex subscription voice requires WebRTC".into())
        }
    }
}

/// Classifies one incoming JSON text.
pub(crate) fn classify(text: &str) -> LinkEvent {
    match serde_json::from_str::<Value>(text) {
        Ok(v) if v.get("type").and_then(Value::as_str).is_some() => LinkEvent::Event(v),
        _ => LinkEvent::Malformed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoints() {
        let e = Endpoint::parse("https://api.openai.com").unwrap();
        assert_eq!(
            (e.tls, e.host.as_str(), e.port),
            (true, "api.openai.com", 443)
        );
        assert_eq!(e.url("/v1/x"), "https://api.openai.com:443/v1/x");
        assert!(Endpoint::parse("http://example.com").is_err());
        assert_eq!(Endpoint::parse("http://127.0.0.1:9").unwrap().port, 9);
        assert!(matches!(classify("{}"), LinkEvent::Malformed));
        assert!(matches!(classify("nope"), LinkEvent::Malformed));
        assert!(matches!(classify(r#"{"type":"x"}"#), LinkEvent::Event(_)));
    }
}
