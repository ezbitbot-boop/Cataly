//! The control socket (DESIGN 8, HOST req. 71-75): one Unix stream socket, mode 0600, in a 0700
//! directory; peer-credential check; newline JSON with a 1 MiB line cap; 64 connections; 60 s idle
//! close; a request runs to completion even if its caller disconnects.

use std::fmt;
#[cfg(unix)]
use std::io::ErrorKind;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufRead, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::Semaphore;

use super::Hub;
use super::dispatch::{self, Authority};
use crate::host::Role;
use crate::log;
use crate::proto::{self, EventsParams, MAX_LINE, Response, code, method};
use crate::store::{EventRecord, FollowRead};
use crate::sys::peer::check_peer;

const MAX_CONNECTIONS: usize = 64;
const IDLE: Duration = Duration::from_secs(60);
/// A follower that does not take a line within this time is dropped.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// Combine only frames already in hand, never wait for another event to fill a write.
const FOLLOW_WRITE_BYTES: usize = 8 * 1024;

#[cfg(unix)]
pub(crate) type Listener = tokio::net::UnixListener;
#[cfg(unix)]
type Stream = tokio::net::UnixStream;
#[cfg(windows)]
pub(crate) type Listener = crate::sys::pipe::Listener;
#[cfg(windows)]
type Stream = crate::sys::pipe::Stream;

/// Binding failed.
#[derive(Debug)]
pub(crate) enum BindError {
    /// Another hub answers on the socket.
    Live,
    Io(std::io::Error),
    #[cfg(unix)]
    Fs(crate::sys::fs::FsError),
}

impl fmt::Display for BindError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Live => f.write_str("another hub answers on the socket"),
            Self::Io(e) => write!(f, "cannot bind the socket: {e}"),
            #[cfg(unix)]
            Self::Fs(e) => e.fmt(f),
        }
    }
}

/// Binds the socket. An existing socket file is removed only when connecting to it is refused.
#[cfg(unix)]
pub(crate) fn bind(path: &Path) -> Result<Listener, BindError> {
    if std::fs::symlink_metadata(path).is_ok() {
        match std::os::unix::net::UnixStream::connect(path) {
            Ok(_) => return Err(BindError::Live),
            Err(e) if matches!(e.kind(), ErrorKind::ConnectionRefused | ErrorKind::NotFound) => {
                log::info(
                    "replacing a stale socket file",
                    &[("path", &path.display())],
                );
                std::fs::remove_file(path).map_err(BindError::Io)?;
            }
            Err(e) => return Err(BindError::Io(e)),
        }
    }
    let listener = Listener::bind(path).map_err(BindError::Io)?;
    crate::sys::fs::set_owner_only(path).map_err(BindError::Fs)?;
    Ok(listener)
}

#[cfg(windows)]
pub(crate) fn bind(path: &Path) -> Result<Listener, BindError> {
    // A first instance rejects a pre-existing pipe, including one owned by another user. Never
    // connect to it to test whether it is a hub; simply refuse to start.
    crate::sys::pipe::bind(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::PermissionDenied {
            BindError::Live
        } else {
            BindError::Io(e)
        }
    })
}

async fn accept(listener: &Listener) -> std::io::Result<Stream> {
    #[cfg(unix)]
    {
        listener.accept().await.map(|(stream, _)| stream)
    }
    #[cfg(windows)]
    {
        listener.accept().await
    }
}

/// The accept loop; ends when the hub shuts down.
pub(crate) async fn serve(hub: Arc<Hub>, listener: Arc<Listener>) -> Result<(), std::io::Error> {
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    #[cfg(unix)]
    let own_uid = crate::sys::own_uid();
    let mut shutdown = hub.shutdown.clone();
    loop {
        let stream = tokio::select! {
            accepted = accept(&listener) => accepted?,
            _ = shutdown.changed() => return Ok(()),
        };
        #[cfg(unix)]
        let checked = check_peer(&stream, own_uid);
        #[cfg(windows)]
        let checked = check_peer(&stream);
        let peer = match checked {
            Ok(peer) => peer,
            Err(refused) => {
                // Closed without a reply.
                log::warn("control connection refused", &[("reason", &refused)]);
                continue;
            }
        };
        let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else {
            let mut stream = stream;
            let line = Response::err(0, code::BUSY, "too many connections").to_line();
            let _ = tokio::time::timeout(Duration::from_secs(1), stream.write_all(line.as_bytes()))
                .await;
            continue;
        };
        log::debug("control connection", &[("pid", &peer.pid.unwrap_or(0))]);
        let hub = Arc::clone(&hub);
        crate::sys::spawn_detached(async move {
            connection(&hub, stream, peer.pid).await;
            drop(permit);
        });
    }
}

pub(super) use crate::proto::Line;

/// Reads one line of at most `MAX_LINE` bytes.
pub(super) async fn read_line<R: AsyncBufRead + Unpin>(reader: &mut R) -> Line {
    crate::proto::read_line(reader, MAX_LINE).await
}

async fn send<W: AsyncWrite + Unpin>(writer: &mut W, response: &Response) -> bool {
    send_lines(writer, response.to_line().as_bytes()).await
}

async fn send_lines(writer: &mut (impl AsyncWrite + Unpin), mut lines: &[u8]) -> bool {
    let mut deadline = tokio::time::Instant::now() + WRITE_TIMEOUT;
    loop {
        let Ok(Ok(n)) = tokio::time::timeout_at(deadline, writer.write(lines)).await else {
            return false;
        };
        if n == 0 {
            return false;
        }
        if n == lines.len() {
            return true;
        }
        // A short write may finish several lines or just part of one. Only a complete
        // line earns a new timeout; trickling bytes cannot keep a stalled line alive.
        let (sent, rest) = lines.split_at(n);
        if sent.contains(&b'\n') {
            deadline = tokio::time::Instant::now() + WRITE_TIMEOUT;
        }
        lines = rest;
    }
}

/// Where a control connection's process stands (DESIGN 8): inside a session the hub runs, by its
/// own process or an ancestor being that session's OMP process, or outside every session.
struct Placement(Option<Authority>);

impl Placement {
    async fn of(hub: &Hub, pid: Option<i32>) -> Self {
        let Some(pid) = pid.and_then(|p| u32::try_from(p).ok()) else {
            return Self(cfg!(windows).then_some(Authority::Unplaced));
        };
        let chain = crate::sys::ancestry::chain(pid).await;
        if !chain.complete {
            log::debug("control caller ancestry incomplete", &[("pid", &pid)]);
        }
        #[cfg(unix)]
        let placed = hub.links.place(&chain.pids);
        #[cfg(windows)]
        let placed = hub
            .links
            .place_instances(&chain.pids, |pid| chain.birth(pid));
        Self(match placed {
            Some((_, Some(Role::Lead))) => Some(Authority::Lead),
            Some((handle, Some(Role::Lane))) => Some(Authority::Lane(
                hub.lanes.key_of(&handle).await.unwrap_or(handle),
            )),
            Some((_, None)) => Some(Authority::Unplaced),
            #[cfg(windows)]
            None if chain.end == crate::sys::ancestry::ChainEnd::Unverified => {
                log::warn(
                    "owner authority unverified on the Windows control pipe",
                    &[
                        ("pid", &pid),
                        ("verified_hops", &chain.pids.len()),
                        ("reason", &chain.issue.as_deref().unwrap_or("not reported")),
                    ],
                );
                Some(Authority::Unplaced)
            }
            None => None,
        })
    }

    /// The caller's authority. A caller that carries a launch token runs inside a session; when its
    /// session cannot be placed it fails closed and is not the owner.
    fn authority(&self, launch: bool) -> Authority {
        match &self.0 {
            Some(role) => role.clone(),
            None if launch => Authority::Unplaced,
            None => Authority::Owner,
        }
    }
}

async fn connection(hub: &Arc<Hub>, stream: Stream, pid: Option<i32>) {
    #[cfg(unix)]
    let (read, writer) = stream.into_split();
    #[cfg(windows)]
    let (read, writer) = tokio::io::split(stream);
    let mut writer = writer;
    let mut reader = BufReader::new(read);
    let mut placement: Option<Placement> = None;
    loop {
        let line = match tokio::time::timeout(IDLE, read_line(&mut reader)).await {
            Ok(Line::Text(line)) => line,
            Ok(Line::TooLong) => {
                let _ = send(
                    &mut writer,
                    &Response::err(0, code::BAD_REQUEST, "request line over 1 MiB"),
                )
                .await;
                return;
            }
            Ok(Line::Closed) | Err(_) => return,
        };
        if line.trim().is_empty() {
            continue;
        }
        let request = match proto::decode(&line) {
            Ok(request) => request,
            Err(reply) => {
                if !send(&mut writer, &reply).await {
                    return;
                }
                continue;
            }
        };
        if request.method == method::EVENTS_FOLLOW {
            follow(hub, request.id, request.params, &mut reader, &mut writer).await;
            return;
        }
        if request.method == super::bridge::HELLO {
            super::bridge::serve(
                hub,
                request.id,
                request.params,
                &mut reader,
                writer,
                pid,
                None,
            )
            .await;
            return;
        }
        if placement.is_none() {
            placement = Some(Placement::of(hub, pid).await);
        }
        let caller = placement.as_ref().map_or(Authority::Unplaced, |p| {
            p.authority(request.launch.is_some())
        });
        let started = Instant::now();
        let stops = request.method == method::HUB_STOP;
        let task_hub = Arc::clone(hub);
        let reply =
            tokio::spawn(async move { dispatch::dispatch(&task_hub, request, caller).await })
                .await
                .unwrap_or_else(|_| Response::err(0, code::INTERNAL, "request handler failed"));
        hub.control_latency.record(started.elapsed());
        let stop = stops.then_some(|| hub.stop());
        if !answer(&mut writer, &reply, stop).await {
            return;
        }
    }
}

/// Writes `reply`, and when it accepts a stop (`stop`, given with `hub.stop`), begins that stop only
/// then, with the acceptance on the wire: the hub may end at once, and the caller still reads it. A
/// caller gone before the reply was written is not stopped for. Whether it was written.
async fn answer(
    writer: &mut (impl AsyncWrite + Unpin),
    reply: &Response,
    stop: Option<impl FnOnce()>,
) -> bool {
    if !send(writer, reply).await {
        return false;
    }
    if reply.err.is_none()
        && let Some(stop) = stop
    {
        stop();
    }
    true
}

/// A failed write ends the subscription immediately, even if the next page is still
/// waiting for a reader. A read failure must not truncate the page already being sent.
async fn send_while_reading<T>(
    read: impl Future<Output = T>,
    transmit: impl Future<Output = bool>,
) -> Option<T> {
    tokio::pin!(read, transmit);
    tokio::select! {
        biased;
        page = &mut read => transmit.await.then_some(page),
        sent = &mut transmit => if sent { Some(read.await) } else { None },
    }
}

/// Streams committed events from the store by cursor until the caller closes the connection.
/// Subscribe before reading the first cursor so a racing commit cannot be missed.
async fn follow(
    hub: &Arc<Hub>,
    id: u64,
    params: serde_json::Value,
    reader: &mut BufReader<impl AsyncRead + Unpin>,
    writer: &mut (impl AsyncWrite + Unpin),
) {
    let params: EventsParams = match serde_json::from_value(params) {
        Ok(p) => p,
        Err(e) => {
            let _ = send(writer, &Response::err(id, code::BAD_REQUEST, e.to_string())).await;
            return;
        }
    };
    let mut live = hub.jobs.stream().subscribe();
    let mut stop = hub.shutdown.clone();
    let (mut last, mut page) = if let Some(after) = params.after {
        let (head, first) = tokio::sync::oneshot::channel();
        let load = hub
            .store
            .read_follower(FollowRead::Wake, move |r| r.follow_batch(after, Some(head)));
        let deliver = async {
            let Ok(event) = first.await else {
                return true; // Empty page or failed read.
            };
            if *stop.borrow() {
                return false;
            }
            emit(writer, id, [event], true).await
        };
        let Some(page) = send_while_reading(load, deliver).await else {
            return;
        };
        (after, page)
    } else {
        // One reader turn, two snapshots: a commit racing the tail lookup can be
        // visible to the first page. Only cursor errors are sent as error frames.
        let start = hub
            .store
            .read_follower(FollowRead::Wake, |r| {
                let last = r.last_event_id()?;
                Ok((last, r.follow_batch(last, None)))
            })
            .await;
        match start {
            Ok((last, page)) => (last, page.map_err(Into::into)),
            Err(e) => {
                let _ = send(
                    writer,
                    &Response::err(id, e.class().as_str(), e.to_string()),
                )
                .await;
                return;
            }
        }
    };
    let mut closed = [0u8; 1];
    let read = |after, mode| {
        hub.store
            .read_follower(mode, move |r| r.follow_batch(after, None))
    };
    let mut flush_first = params.after.is_none();
    while let Ok(batch) = page {
        if *stop.borrow() {
            return;
        }
        last = batch.through.unwrap_or(last);
        let sending = emit(writer, id, batch.events, flush_first);
        flush_first = true;
        if batch.full {
            // Start the next bounded read before encoding this batch. A stalled write can
            // hold only one lookahead, never a database snapshot or an unbounded producer.
            let Some(next) = send_while_reading(read(last, FollowRead::Lookahead), sending).await
            else {
                return;
            };
            page = next;
            continue;
        }
        if !sending.await {
            return;
        }
        tokio::select! {
            wake = live.changed() => if wake.is_err() { return; },
            // Any input or end of input from the follower ends the stream.
            _ = tokio::io::AsyncReadExt::read(reader, &mut closed) => return,
            _ = stop.changed() => return,
        }
        page = read(last, FollowRead::Wake).await;
    }
}

// Match Response::item's sorted JSON keys without allocating a Value tree and
// copying every string. EventRecord's own field order is used by job commands.
#[derive(serde::Serialize)]
#[serde(remote = "EventRecord")]
struct FollowEvent {
    at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    body: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    body_path: Option<String>,
    dry: bool,
    id: i64,
    job: String,
    kind: String,
    severity: String,
    subject: String,
    text: String,
    urgent: bool,
}

#[derive(serde::Serialize)]
struct FollowFrame {
    v: u32,
    id: u64,
    #[serde(with = "FollowEvent")]
    item: EventRecord,
}

/// Flush the head unless it was sent during the read, then group small frames.
async fn emit(
    writer: &mut (impl AsyncWrite + Unpin),
    id: u64,
    events: impl IntoIterator<Item = EventRecord>,
    flush_first: bool,
) -> bool {
    let mut lines = Vec::new();
    for (i, event) in events.into_iter().enumerate() {
        // Leave room for the envelope and metadata after a large string. Otherwise
        // the first trailing field can double the capacity of the whole buffer.
        if let Some(body) = &event.body {
            lines.reserve((body.len() + 256).next_power_of_two());
        }
        if serde_json::to_writer(
            &mut lines,
            &FollowFrame {
                v: proto::VERSION,
                id,
                item: event,
            },
        )
        .is_err()
        {
            return false;
        }
        lines.push(b'\n');
        if (flush_first && i == 0) || lines.len() >= FOLLOW_WRITE_BYTES {
            if !send_lines(writer, &lines).await {
                return false;
            }
            lines.clear();
        }
    }
    lines.is_empty() || send_lines(writer, &lines).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sys::fs::tests::scratch;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    /// The child of [`stale_socket_replaced_live_one_refused`]: binds the socket and exits, leaving
    /// the file behind as a crashed hub would.
    #[test]
    #[cfg(unix)]
    #[ignore = "run by stale_socket_replaced_live_one_refused as a child process"]
    fn stale_socket_child() {
        let Ok(path) = std::env::var("CATALY_STALE_SOCKET") else {
            return;
        };
        let rt = tokio::runtime::Runtime::new().unwrap();
        let _listener = rt.block_on(async { bind(Path::new(&path)).unwrap() });
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn stale_socket_replaced_live_one_refused() {
        let dir = scratch("sock");
        let live = dir.join("live.sock");
        let first = bind(&live).unwrap();
        assert!(matches!(bind(&live), Err(BindError::Live)));
        drop(first);
        // The stale file comes from a process that has exited. A listener closed in this process
        // is not reliably gone: another test thread that forks at that moment holds a copy of
        // every descriptor until its child calls exec, and the socket still accepts meanwhile.
        let path = dir.join("hub.sock");
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "hub::socket::tests::stale_socket_child",
                "--ignored",
                "--test-threads=1",
            ])
            .env("CATALY_STALE_SOCKET", &path)
            .stdout(std::process::Stdio::null())
            .status()
            .unwrap();
        assert!(status.success());
        assert!(path.exists(), "the file remains after its process is gone");
        let second = bind(&path).unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        drop(second);
    }

    #[test]
    fn revoked_session_processes_never_fall_back_to_owner() {
        let revoked = Placement(Some(Authority::Unplaced));
        assert!(matches!(revoked.authority(false), Authority::Unplaced));
        assert!(matches!(revoked.authority(true), Authority::Unplaced));
    }

    #[tokio::test]
    async fn lines_are_bounded() {
        let mut ok = BufReader::new(&b"{\"a\":1}\nrest"[..]);
        assert!(matches!(read_line(&mut ok).await, Line::Text(t) if t == "{\"a\":1}"));
        let long = vec![b'x'; MAX_LINE + 10];
        let mut big = BufReader::new(&long[..]);
        assert!(matches!(read_line(&mut big).await, Line::TooLong));
        let mut empty = BufReader::new(&b""[..]);
        assert!(matches!(read_line(&mut empty).await, Line::Closed));
    }

    fn follow_event(id: i64) -> EventRecord {
        EventRecord {
            id,
            at_ms: 123,
            job: "job".into(),
            subject: "subject".into(),
            kind: "output".into(),
            severity: "info".into(),
            text: "한글\n\"quoted\"".into(),
            body: None,
            body_path: None,
            urgent: true,
            dry: false,
            fields: Some(r#"{"private":true}"#.into()),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn partial_writes_preserve_follow_lines_and_give_each_its_own_deadline() {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt};

        let id = u64::MAX;
        let events = vec![
            follow_event(40),
            follow_event(41),
            EventRecord {
                body: Some("body\n".into()),
                body_path: Some("a\\b".into()),
                ..follow_event(42)
            },
        ];
        let expected: String = events
            .iter()
            .map(|event| Response::item(id, serde_json::to_value(event).unwrap()).to_line())
            .collect();
        let (mut writer, reader) = tokio::io::duplex(32);
        let mut reader = BufReader::new(reader);
        let mut received = String::new();
        // After the initial event, two lines share a write. Each clears in time, but
        // not both together. The pipe is too small for even one full line.
        let send = async move { emit(&mut writer, id, events, true).await };
        let drain = async {
            reader.read_line(&mut received).await.unwrap();
            tokio::time::sleep(WRITE_TIMEOUT * 2 / 3).await;
            reader.read_line(&mut received).await.unwrap();
            tokio::time::sleep(WRITE_TIMEOUT * 2 / 3).await;
            reader.read_to_string(&mut received).await.unwrap();
        };
        let (completed, ()) = tokio::join!(send, drain);
        assert!(completed);
        assert_eq!(received, expected);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_follower_does_not_wait_for_a_queued_read_after_timeout() {
        let readers = Semaphore::new(0);
        let (mut writer, _reader) = tokio::io::duplex(1);
        let send = emit(&mut writer, 7, [follow_event(1)], true);
        let start = tokio::time::Instant::now();
        let result = tokio::time::timeout(
            WRITE_TIMEOUT + Duration::from_secs(1),
            send_while_reading(readers.acquire(), send),
        )
        .await;
        assert!(result.unwrap().is_none());
        assert!(start.elapsed() >= WRITE_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn partial_progress_does_not_extend_a_stalled_follow_line() {
        use tokio::io::AsyncReadExt;

        let (mut writer, mut reader) = tokio::io::duplex(1);
        let start = tokio::time::Instant::now();
        let events = vec![follow_event(1), follow_event(2)];
        let send = async move { emit(&mut writer, 7, events, true).await };
        let stall = async {
            tokio::time::sleep(WRITE_TIMEOUT / 2).await;
            reader.read_u8().await.unwrap();
        };
        let limit = WRITE_TIMEOUT + Duration::from_secs(1);
        let (result, ()) = tokio::join!(tokio::time::timeout(limit, send), stall);
        assert!(!result.unwrap());
        assert!(start.elapsed() >= WRITE_TIMEOUT);
    }

    /// The hub may end the moment an accepted stop begins (0.2.2 ended before writing the
    /// acceptance, and `cataly update` reported the stop as held): by then the caller can already
    /// read the whole acceptance. A refusal begins nothing.
    #[tokio::test]
    #[cfg(unix)]
    async fn an_accepted_stop_begins_only_once_its_answer_is_written() {
        use std::io::Read as _;
        use tokio::net::UnixStream;
        let (caller, hub_end) = std::os::unix::net::UnixStream::pair().unwrap();
        caller.set_nonblocking(true).unwrap();
        hub_end.set_nonblocking(true).unwrap();
        let (_read, mut writer) = UnixStream::from_std(hub_end).unwrap().into_split();
        let accepted = Response::ok(7, serde_json::Value::Null);
        let mut readable = Vec::new();
        let stop = || {
            let mut buf = [0u8; 256];
            let n = (&caller).read(&mut buf).unwrap();
            readable.extend_from_slice(&buf[..n]);
        };
        assert!(answer(&mut writer, &accepted, Some(stop)).await);
        assert_eq!(readable, accepted.to_line().as_bytes());
        let refused = Response::err(8, code::BUSY, "busy: the lead is working");
        let mut began = false;
        assert!(answer(&mut writer, &refused, Some(|| began = true)).await);
        assert!(!began);
    }

    #[tokio::test]
    #[cfg(windows)]
    async fn first_pipe_instance_owns_the_endpoint_and_identifies_its_peer() {
        let dir = scratch("control-pipe");
        let path = dir.join("hub.sock");
        let listener = bind(&path).unwrap();
        assert!(matches!(bind(&path), Err(BindError::Live)));
        let (mut caller, mut server) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::try_join!(crate::sys::pipe::connect(&path), accept(&listener))
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            crate::sys::peer::check_peer(&server).unwrap().pid,
            i32::try_from(std::process::id()).ok()
        );
        let reply = Response::ok(7, serde_json::Value::Null);
        let mut accepted = false;
        assert!(answer(&mut server, &reply, Some(|| accepted = true)).await);
        assert!(accepted);
        let mut read = BufReader::new(&mut caller);
        assert!(
            matches!(read_line(&mut read).await, Line::Text(t) if t == reply.to_line().trim_end())
        );
    }
}
