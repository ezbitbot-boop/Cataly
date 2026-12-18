//! The CLI side of the control socket: one connection, one request, bounded waits.

use std::fmt;
use std::io::ErrorKind;
#[cfg(unix)]
use std::io::{BufRead, BufReader, Read, Write};
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

use serde_json::Value;

use crate::proto::{self, ErrorBody, MAX_LINE, Request, Response};
use crate::sys::fs::FsError;

/// Connecting must succeed within this time.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// A call failed.
#[derive(Debug)]
pub(crate) enum ClientError {
    /// Nothing answers on the socket.
    NoHub,
    Io(std::io::Error),
    /// The hub ended the connection without answering the request it was sent.
    Closed,
    Protocol(String),
    Remote(ErrorBody),
    /// The socket's directory is not the owner's private one; nothing was sent.
    Unsafe(String),
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoHub => f.write_str("the hub is not running"),
            Self::Io(e) => write!(f, "control socket: {e}"),
            Self::Closed => f.write_str("control socket: the hub closed the connection"),
            Self::Protocol(e) => write!(f, "control socket: {e}"),
            Self::Remote(body) => f.write_str(&body.message),
            Self::Unsafe(e) => write!(f, "control socket not used: {e}"),
        }
    }
}

/// Refuses a socket whose directory is not the owner's private one (DESIGN 8): another user who
/// created it first must never receive a request. A missing directory means no hub.
pub(crate) fn check_socket(path: &Path) -> Result<(), ClientError> {
    let dir = path.parent().unwrap_or_else(|| Path::new("/"));
    match crate::sys::fs::check_private_dir(dir) {
        Ok(()) => Ok(()),
        Err(FsError::Io { source, .. }) if source.kind() == ErrorKind::NotFound => {
            Err(ClientError::NoHub)
        }
        Err(e) => Err(ClientError::Unsafe(e.to_string())),
    }
}

/// The launch token this process carries, when it runs inside a session the hub started.
pub(crate) fn launch_token() -> Option<String> {
    std::env::var("CATALY_LAUNCH")
        .ok()
        .filter(|t| !t.is_empty())
}

pub(crate) struct Client {
    #[cfg(unix)]
    reader: BufReader<UnixStream>,
    #[cfg(windows)]
    wire: WindowsClient,
    next_id: u64,
    launch: Option<String>,
}

impl Client {
    pub(crate) fn connect(path: &Path) -> Result<Self, ClientError> {
        check_socket(path)?;
        #[cfg(unix)]
        let reader = {
            let stream = UnixStream::connect(path).map_err(connect_error)?;
            stream
                .set_write_timeout(Some(CONNECT_TIMEOUT))
                .map_err(closed_or_io)?;
            BufReader::new(stream)
        };
        Ok(Self {
            #[cfg(unix)]
            reader,
            #[cfg(windows)]
            wire: WindowsClient::connect(path).map_err(connect_error)?,
            next_id: 1,
            launch: launch_token(),
        })
    }

    fn send(&mut self, method: &str, params: Value) -> Result<u64, ClientError> {
        let id = self.next_id;
        self.next_id += 1;
        let request = Request {
            v: proto::VERSION,
            id,
            method,
            params,
            launch: self.launch.as_deref(),
        };
        let mut line =
            serde_json::to_string(&request).map_err(|e| ClientError::Protocol(e.to_string()))?;
        line.push('\n');
        #[cfg(unix)]
        self.reader
            .get_mut()
            .write_all(line.as_bytes())
            .map_err(closed_or_io)?;
        #[cfg(windows)]
        self.wire.send(&line).map_err(closed_or_io)?;
        Ok(id)
    }

    /// Reads one response line; `None` at end of stream. `timeout: None` waits without a bound (only
    /// for following events, which the owner ends).
    fn receive<'a>(
        &mut self,
        timeout: Option<Duration>,
        line: &'a mut Vec<u8>,
    ) -> Result<Option<&'a [u8]>, ClientError> {
        line.clear();
        let limit = u64::try_from(MAX_LINE).unwrap_or(u64::MAX) + 1;
        #[cfg(unix)]
        let read = self.read_line(timeout, limit, line);
        #[cfg(windows)]
        let read = self.wire.read_line(timeout, limit, line);
        let read = read.map_err(|e| match e.kind() {
            ErrorKind::WouldBlock | ErrorKind::TimedOut => {
                ClientError::Protocol("no answer from the hub in time".into())
            }
            _ => closed_or_io(e),
        })?;
        Ok((read != 0).then_some(line))
    }

    fn decode_response(line: &[u8]) -> Result<Response, ClientError> {
        let response: Response = serde_json::from_slice(line)
            .map_err(|e| ClientError::Protocol(format!("bad reply: {e}")))?;
        if response.v != proto::VERSION {
            return Err(ClientError::Protocol(format!(
                "the hub speaks control protocol v{} and this cataly v{}; restart the hub",
                response.v,
                proto::VERSION
            )));
        }
        Ok(response)
    }

    #[cfg(unix)]
    fn read_line(
        &mut self,
        timeout: Option<Duration>,
        limit: u64,
        line: &mut Vec<u8>,
    ) -> std::io::Result<usize> {
        if let Err(e) = self.reader.get_ref().set_read_timeout(timeout) {
            // macOS refuses socket options with EINVAL once the hub has closed its end. The read
            // below still returns what the hub sent before closing, then the end of the stream.
            if rustix::io::Errno::from_io_error(&e) != Some(rustix::io::Errno::INVAL) {
                return Err(e);
            }
        }
        (&mut self.reader).take(limit).read_until(b'\n', line)
    }

    /// One request, one reply.
    pub(crate) fn call(
        &mut self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, ClientError> {
        let id = self.send(method, params)?;
        let mut line = Vec::new();
        loop {
            let reply = self
                .receive(Some(timeout), &mut line)?
                .ok_or(ClientError::Closed)?;
            let response = Self::decode_response(reply)?;
            if response.id != id && response.id != 0 {
                continue;
            }
            if let Some(err) = response.err {
                return Err(ClientError::Remote(err));
            }
            return Ok(response.ok.unwrap_or(Value::Null));
        }
    }

    /// Streams items until EOF or `each` returns false. For a standard item frame, `each` also
    /// gets the validated JSON slice so that a JSON consumer need not encode the item again.
    pub(crate) fn follow<E: From<ClientError>>(
        &mut self,
        method: &str,
        params: Value,
        mut each: impl FnMut(Value, Option<&str>) -> Result<bool, E>,
    ) -> Result<(), E> {
        let id = self.send(method, params)?;
        let prefix = format!(r#"{{"v":{},"id":{id},"item":"#, proto::VERSION);
        let mut line = Vec::new();
        while let Some(reply) = self.receive(None, &mut line)? {
            // Only borrow the exact Response::item envelope. Parsing the entire interior as
            // one value rules out trailing fields. All other frames use the regular decoder.
            let (item, raw) = if let Some(json) = reply
                .strip_prefix(prefix.as_bytes())
                .and_then(|rest| rest.strip_suffix(b"}\n"))
                .and_then(|bytes| str::from_utf8(bytes).ok())
                && let Ok(item) = serde_json::from_str::<Option<Value>>(json)
            {
                (item, Some(json))
            } else {
                let response = Self::decode_response(reply)?;
                if let Some(err) = response.err {
                    return Err(ClientError::Remote(err).into());
                }
                (response.item, None)
            };
            if let Some(item) = item
                && !each(item, raw)?
            {
                return Ok(());
            }
        }
        Ok(())
    }
}

fn connect_error(e: std::io::Error) -> ClientError {
    match e.kind() {
        ErrorKind::NotFound | ErrorKind::ConnectionRefused => ClientError::NoHub,
        _ => ClientError::Io(e),
    }
}

/// A socket error that means the hub ended the connection is [`ClientError::Closed`], the same on
/// every platform: Linux reports it as EPIPE or ECONNRESET, while macOS can also report a write,
/// a shutdown or a socket option on a connection its peer closed as EINVAL or ENOTCONN. Every other
/// error, and any error std made itself rather than the socket, stays [`ClientError::Io`].
fn closed_or_io(e: std::io::Error) -> ClientError {
    #[cfg(unix)]
    use rustix::io::Errno;
    #[cfg(unix)]
    let closed = Errno::from_io_error(&e).is_some_and(|errno| {
        [
            Errno::PIPE,
            Errno::CONNRESET,
            Errno::CONNABORTED,
            Errno::NOTCONN,
            Errno::INVAL,
        ]
        .contains(&errno)
    });
    #[cfg(windows)]
    let closed = matches!(
        e.kind(),
        ErrorKind::BrokenPipe | ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
    ) || matches!(e.raw_os_error(), Some(232 | 233));
    if closed {
        ClientError::Closed
    } else {
        ClientError::Io(e)
    }
}

#[cfg(windows)]
struct WindowsClient {
    reader: tokio::io::BufReader<crate::sys::pipe::Client>,
    runtime: Option<tokio::runtime::Runtime>,
}

#[cfg(windows)]
impl WindowsClient {
    fn connect(path: &Path) -> std::io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let pipe = windows_block_on(&runtime, async {
            tokio::time::timeout(CONNECT_TIMEOUT, crate::sys::pipe::connect(path)).await?
        });
        match pipe {
            Ok(pipe) => Ok(Self {
                reader: tokio::io::BufReader::new(pipe),
                runtime: Some(runtime),
            }),
            Err(e) => {
                runtime.shutdown_background();
                Err(e)
            }
        }
    }

    fn send(&mut self, line: &str) -> std::io::Result<()> {
        use tokio::io::AsyncWriteExt as _;
        let runtime = self
            .runtime
            .as_ref()
            .ok_or_else(|| std::io::Error::other("no control runtime"))?;
        windows_block_on(runtime, async {
            tokio::time::timeout(
                CONNECT_TIMEOUT,
                self.reader.get_mut().write_all(line.as_bytes()),
            )
            .await?
        })
    }

    fn read_line(
        &mut self,
        timeout: Option<Duration>,
        limit: u64,
        line: &mut Vec<u8>,
    ) -> std::io::Result<usize> {
        use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _};
        let runtime = self
            .runtime
            .as_ref()
            .ok_or_else(|| std::io::Error::other("no control runtime"))?;
        windows_block_on(runtime, async {
            let mut bounded = (&mut self.reader).take(limit);
            let read = bounded.read_until(b'\n', line);
            if let Some(timeout) = timeout {
                tokio::time::timeout(timeout, read).await?
            } else {
                read.await
            }
        })
    }
}

#[cfg(windows)]
impl Drop for WindowsClient {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// A synchronous CLI call can also be made from the installer runtime. Do not nest runtimes.
#[cfg(windows)]
fn windows_block_on<T: Send>(
    runtime: &tokio::runtime::Runtime,
    work: impl Future<Output = std::io::Result<T>> + Send,
) -> std::io::Result<T> {
    if tokio::runtime::Handle::try_current().is_err() {
        return runtime.block_on(work);
    }
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("cataly-control-client".into())
            .spawn_scoped(scope, || runtime.block_on(work))?
            .join()
            .map_err(|_| std::io::Error::other("control client stopped"))?
    })
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    #[test]
    fn a_socket_outside_a_private_directory_is_never_used() {
        let scratch = crate::sys::fs::tests::scratch("client");
        assert!(check_socket(&scratch.join("hub.sock")).is_ok());
        assert!(matches!(
            check_socket(&scratch.join("absent/hub.sock")),
            Err(ClientError::NoHub)
        ));
        let open = scratch.join("open");
        std::fs::create_dir(&open).unwrap();
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(matches!(
            check_socket(&open.join("hub.sock")),
            Err(ClientError::Unsafe(_))
        ));
        let link = scratch.join("link");
        std::os::unix::fs::symlink(&*scratch, &link).unwrap();
        assert!(matches!(
            check_socket(&link.join("hub.sock")),
            Err(ClientError::Unsafe(_))
        ));
        assert!(matches!(
            Client::connect(&open.join("hub.sock")),
            Err(ClientError::Unsafe(_))
        ));
    }

    /// Each errno a platform gives for a connection its peer closed reads as closed without an
    /// answer, so `cataly update` waits for the hub's end on macOS as on Linux.
    #[test]
    fn a_peer_close_reads_the_same_on_every_platform() {
        use rustix::io::Errno;
        for errno in [
            Errno::PIPE,
            Errno::CONNRESET,
            Errno::CONNABORTED,
            Errno::NOTCONN,
            Errno::INVAL,
        ] {
            let e = std::io::Error::from_raw_os_error(errno.raw_os_error());
            let got = closed_or_io(e);
            assert!(matches!(got, ClientError::Closed), "{errno:?}: {got}");
            assert_eq!(
                got.to_string(),
                "control socket: the hub closed the connection"
            );
        }
        for errno in [Errno::ACCESS, Errno::NOBUFS, Errno::BADF] {
            let e = std::io::Error::from_raw_os_error(errno.raw_os_error());
            assert!(matches!(closed_or_io(e), ClientError::Io(_)), "{errno:?}");
        }
        // std's own refusal, not the socket's, is never taken for a close.
        let own = std::io::Error::new(ErrorKind::InvalidInput, "zero duration");
        assert!(matches!(closed_or_io(own), ClientError::Io(_)));
    }

    // Queue the hub's replies before following, with EOF after them. Its reading half
    // stays open so the client's request can still be sent.
    fn scripted_hub(replies: &str) -> (Client, UnixStream) {
        let (stream, mut peer) = UnixStream::pair().unwrap();
        peer.write_all(replies.as_bytes()).unwrap();
        peer.shutdown(std::net::Shutdown::Write).unwrap();
        let client = Client {
            reader: BufReader::new(stream),
            next_id: 1,
            launch: None,
        };
        (client, peer)
    }

    fn event_value() -> Value {
        serde_json::json!({
            "id": 7,
            "at_ms": 0,
            "job": "p",
            "subject": "",
            "kind": "probe.fired",
            "severity": "info",
            "text": "condition met",
            "body": "details",
            "urgent": false,
            "dry": false
        })
    }

    #[test]
    fn events_follow_exits_on_closed_output_pipe() {
        use super::super::follow_events;
        use crate::proto::EventsParams;
        let event = event_value();
        let stream = Response::item(1, event.clone()).to_line() + "not a reply\n";
        // With --since, the client first fixes the newest event and the first matching one,
        // then the follow stream delivers the range.
        let page = serde_json::json!({ "events": [event] });
        let history = Response::ok(1, page.clone()).to_line()
            + &Response::ok(2, page).to_line()
            + &Response::item(3, event.clone()).to_line()
            + "not a reply\n";
        for as_json in [false, true] {
            for (replies, params) in [
                (&stream, EventsParams::default()),
                (
                    &history,
                    EventsParams {
                        since_ms: Some(0),
                        ..EventsParams::default()
                    },
                ),
            ] {
                let (mut client, _peer) = scripted_hub(replies);
                let (consumer, mut output) = std::io::pipe().unwrap();
                drop(consumer);
                // A valid event hits the closed pipe; the following invalid frame must not
                // be consumed. This also covers a --since range delivered by the stream.
                assert!(follow_events(&mut client, params.clone(), as_json, &mut output).is_ok());

                // Buffered output may fail only on flush, rather than on write.
                let (mut client, _peer) = scripted_hub(replies);
                let (consumer, output) = std::io::pipe().unwrap();
                drop(consumer);
                let mut output = std::io::BufWriter::new(output);
                assert!(follow_events(&mut client, params, as_json, &mut output).is_ok());
            }
        }
    }

    #[test]
    fn events_follow_preserves_stream_end_and_faults() {
        use super::super::{Failure, follow_events};
        use crate::proto::EventsParams;
        let event = event_value();
        let first = Response::item(1, event.clone()).to_line();
        for as_json in [false, true] {
            for tail in [
                String::new(),
                "not a reply\n".into(),
                Response::err(1, proto::code::BAD_REQUEST, "cannot follow").to_line(),
            ] {
                let (mut client, _peer) = scripted_hub(&(first.clone() + &tail));
                let mut output = Vec::new();
                let result =
                    follow_events(&mut client, EventsParams::default(), as_json, &mut output);
                if tail.is_empty() {
                    assert!(result.is_ok());
                } else if tail == "not a reply\n" {
                    assert!(matches!(
                        result,
                        Err(Failure::Client(ClientError::Protocol(message))) if message.starts_with("bad reply:")
                    ));
                } else {
                    assert!(matches!(
                        result,
                        Err(Failure::Client(ClientError::Remote(body))) if body.message == "cannot follow"
                    ));
                }
                if as_json {
                    assert_eq!(serde_json::from_slice::<Value>(&output).unwrap(), event);
                } else {
                    assert_eq!(
                        String::from_utf8(output).unwrap(),
                        "#7 1970-01-01T00:00:00Z info      condition met\n    body: cataly events --body 7\n"
                    );
                }
            }
        }
    }

    #[test]
    fn events_follow_emits_one_clean_json_line_per_item() {
        use super::super::follow_events;
        use crate::proto::EventsParams;
        let mut first = event_value();
        first["body"] = Value::String("한글\n\\\"".repeat(128));
        let mut next = event_value();
        next["id"] = Value::from(8);
        next.as_object_mut().unwrap().remove("body");
        let expected = format!("{first}\n{next}\n");
        let replies = Response::item(1, first).to_line() + &Response::item(1, next).to_line();
        let (mut client, _peer) = scripted_hub(&replies);
        let mut output = Vec::new();
        assert!(follow_events(&mut client, EventsParams::default(), true, &mut output).is_ok());
        assert_eq!(output, expected.as_bytes());
    }

    #[test]
    fn events_follow_never_prints_envelope_fields_as_item_json() {
        use super::super::{Failure, follow_events};
        use crate::proto::EventsParams;
        let replies = concat!(
            "{\"v\":1,\"id\":1,\"item\":null}\n",
            "{\"v\":1,\"id\":1,\"item\":{\"id\":7},\"extra\":42}\n",
            "{\"item\":{\"id\":8},\"id\":1,\"v\":1}\n",
            "{\"v\":1,\"id\":1,\"item\":{\"id\":9},\"err\":{\"code\":\"bad\",\"message\":\"stop\"}}\n",
        );
        let (mut client, _peer) = scripted_hub(replies);
        let mut output = Vec::new();
        let result = follow_events(&mut client, EventsParams::default(), true, &mut output);
        assert!(matches!(
            result,
            Err(Failure::Client(ClientError::Remote(body))) if body.message == "stop"
        ));
        assert_eq!(output, b"{\"id\":7}\n{\"id\":8}\n");
    }

    #[test]
    fn events_follow_reports_other_output_errors() {
        use super::super::{Failure, follow_events};
        use crate::proto::EventsParams;
        let replies = Response::item(1, event_value()).to_line();
        for as_json in [false, true] {
            let (mut client, _peer) = scripted_hub(&replies);
            let mut output = std::fs::File::open("/dev/null").unwrap();
            let result = follow_events(&mut client, EventsParams::default(), as_json, &mut output);
            assert!(matches!(
                result,
                Err(Failure::Refused(message)) if message.starts_with("stdout:")
            ));
        }
    }
}
