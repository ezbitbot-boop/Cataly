//! The worker-mode stream (docs/design/workers.md 2.2): one SSH session carries frames
//! `u32 length | u32 channel | u8 kind | payload`, the payload at most 1 MiB. Channel 0 is the worker
//! protocol; the worker opens every other channel (a bridge connection, a spawned OMP). Each channel
//! has 1 MiB of credit per direction, so one slow reader cannot stall the others or grow memory.
//! Both ends ping every 15 s; 45 s without a frame closes the stream, and with it every channel.
//! A spawned OMP's channel ends with one `exit` frame once the worker reaped it (protocol 2): the
//! acknowledgement the hub waits for, since the end of the channel's bytes proves no exit.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream};
use tokio::sync::{Semaphore, mpsc, oneshot, watch};

/// Largest payload of one frame.
pub(crate) const MAX_PAYLOAD: usize = 1024 * 1024;
/// Length, channel and kind.
const HEADER: usize = 9;
/// Bytes one side may send on a channel before the other side returns credit.
pub(crate) const CREDIT: u32 = 1024 * 1024;
/// Largest data frame this side sends: small frames keep channels fair on one stream.
const CHUNK: usize = 64 * 1024;
/// Frames queued for the writer.
const OUT_QUEUE: usize = 64;
/// Channels the other side may open that nobody has taken yet.
const ACCEPT_QUEUE: usize = 16;
/// The control channel.
pub(crate) const CONTROL: u32 = 0;

/// Ping and silence timings.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Timing {
    pub(crate) ping: Duration,
    pub(crate) silent: Duration,
}

impl Timing {
    /// The bridge's own heartbeat rule.
    pub(crate) const STANDARD: Self = Self {
        ping: Duration::from_secs(15),
        silent: Duration::from_secs(45),
    };
}

/// A frame kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A new channel; the payload is a JSON header naming what it carries.
    Open,
    Data,
    /// Credit returned: the payload is a big-endian `u32` byte count.
    Credit,
    /// The sender writes no more on this channel.
    Eof,
    /// The channel is gone in both directions.
    Close,
    Ping,
    /// The worker reaped the channel's OMP: the payload is the JSON acknowledgement. It spends no
    /// credit and may follow the channel's close.
    Exit,
}

impl Kind {
    fn byte(self) -> u8 {
        match self {
            Self::Open => 1,
            Self::Data => 2,
            Self::Credit => 3,
            Self::Eof => 4,
            Self::Close => 5,
            Self::Ping => 6,
            Self::Exit => 7,
        }
    }

    fn of(byte: u8) -> Option<Self> {
        Some(match byte {
            1 => Self::Open,
            2 => Self::Data,
            3 => Self::Credit,
            4 => Self::Eof,
            5 => Self::Close,
            6 => Self::Ping,
            7 => Self::Exit,
            _ => return None,
        })
    }
}

/// One frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Frame {
    pub(crate) channel: u32,
    pub(crate) kind: Kind,
    pub(crate) payload: Vec<u8>,
}

impl Frame {
    fn new(channel: u32, kind: Kind, payload: Vec<u8>) -> Self {
        Self {
            channel,
            kind,
            payload,
        }
    }
}

/// Why the stream cannot be read.
#[derive(Debug)]
pub(crate) enum FrameError {
    TooLarge(usize),
    UnknownKind(u8),
    Io(std::io::Error),
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooLarge(n) => write!(f, "a frame of {n} bytes is over the 1 MiB limit"),
            Self::UnknownKind(k) => write!(f, "unknown frame kind {k}"),
            Self::Io(e) => write!(f, "stream: {e}"),
        }
    }
}

/// Appends one encoded frame to `out`.
pub(crate) fn encode(frame: &Frame, out: &mut Vec<u8>) -> Result<(), FrameError> {
    let len = frame.payload.len();
    if len > MAX_PAYLOAD {
        return Err(FrameError::TooLarge(len));
    }
    let len = u32::try_from(len).map_err(|_| FrameError::TooLarge(len))?;
    out.reserve(HEADER + frame.payload.len());
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&frame.channel.to_be_bytes());
    out.push(frame.kind.byte());
    out.extend_from_slice(&frame.payload);
    Ok(())
}

/// Reads one frame; `None` at a clean end of the stream between frames.
pub(crate) async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Option<Frame>, FrameError> {
    let mut header = [0u8; HEADER];
    let mut got = 0;
    while got < HEADER {
        let n = reader
            .read(header.get_mut(got..).unwrap_or_default())
            .await
            .map_err(FrameError::Io)?;
        if n == 0 {
            return if got == 0 {
                Ok(None)
            } else {
                Err(FrameError::Io(std::io::ErrorKind::UnexpectedEof.into()))
            };
        }
        got += n;
    }
    let [l0, l1, l2, l3, c0, c1, c2, c3, kind] = header;
    let len = usize::try_from(u32::from_be_bytes([l0, l1, l2, l3])).unwrap_or(usize::MAX);
    if len > MAX_PAYLOAD {
        return Err(FrameError::TooLarge(len));
    }
    let kind = Kind::of(kind).ok_or(FrameError::UnknownKind(kind))?;
    let mut payload = vec![0u8; len];
    reader
        .read_exact(&mut payload)
        .await
        .map_err(FrameError::Io)?;
    Ok(Some(Frame::new(
        u32::from_be_bytes([c0, c1, c2, c3]),
        kind,
        payload,
    )))
}

/// What arrives for a channel's reader.
enum Inbound {
    Data(Vec<u8>),
    Eof,
}

/// One channel's state in the table.
struct Chan {
    inbound: mpsc::UnboundedSender<Inbound>,
    /// Credit this side may still spend sending.
    credit: Arc<Semaphore>,
    /// Bytes received and not yet handed on: the other side may never exceed [`CREDIT`].
    unread: Arc<AtomicU32>,
}

struct Shared {
    out: mpsc::Sender<Frame>,
    channels: Mutex<HashMap<u32, Chan>>,
    next: AtomicU32,
    closed: watch::Sender<bool>,
    accept: mpsc::Sender<Accepted>,
    /// Where each accepted channel's exit acknowledgement goes, until it arrives or its receiver
    /// is dropped. Kept apart from the table: the acknowledgement may follow the channel's close.
    exits: Mutex<HashMap<u32, oneshot::Sender<Value>>>,
    /// Each channel that may still queue frames: until both its pumps stopped or its exit
    /// acknowledgement was queued. The receiver ends once the channel's own bytes are all queued.
    sending: Mutex<HashMap<u32, watch::Receiver<()>>>,
}

impl Shared {
    fn table(&self) -> std::sync::MutexGuard<'_, HashMap<u32, Chan>> {
        self.channels.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn exits(&self) -> std::sync::MutexGuard<'_, HashMap<u32, oneshot::Sender<Value>>> {
        self.exits.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn sending(&self) -> std::sync::MutexGuard<'_, HashMap<u32, watch::Receiver<()>>> {
        self.sending.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues a frame of channel `id`; `false` after a close, exit acknowledgement or stream end.
    /// [`Mux::exit`] ends the channel under the same lock, so no pump frame follows it.
    async fn queue(&self, id: u32, kind: Kind, payload: Vec<u8>) -> bool {
        let Ok(slot) = self.out.reserve().await else {
            return false;
        };
        let mut sending = self.sending();
        let open = if kind == Kind::Close {
            // A dropped bridge can still have a sender waiting for a queue slot.
            sending.remove(&id).is_some()
        } else {
            sending.contains_key(&id)
        };
        if open {
            slot.send(Frame::new(id, kind, payload));
        }
        open
    }

    /// Ends the stream: every channel sees its end, every waiter wakes, and no acknowledgement
    /// can arrive any more.
    fn shut(&self) {
        // Keep the closed state even before the reader or writer subscribes.
        self.closed.send_replace(true);
        for (_, chan) in self.table().drain() {
            chan.credit.close();
        }
        self.exits().clear();
    }

    fn forget(&self, id: u32) {
        if let Some(chan) = self.table().remove(&id) {
            chan.credit.close();
        }
    }
}

/// A channel opened by the other side.
pub(crate) struct Accepted {
    pub(crate) channel: u32,
    pub(crate) header: Value,
    pub(crate) stream: DuplexStream,
    /// The channel's `exit` frame payload; an error once the stream ended without one.
    pub(crate) exit: oneshot::Receiver<Value>,
}

/// One end of a worker-mode stream.
#[derive(Clone)]
pub(crate) struct Mux {
    shared: Arc<Shared>,
}

impl Mux {
    /// Starts the reader and writer over the stream. Returns the mux, the control channel and the
    /// channels the other side opens.
    pub(crate) fn start<R, W>(
        read: R,
        write: W,
        timing: Timing,
    ) -> (Self, DuplexStream, mpsc::Receiver<Accepted>)
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (out, out_rx) = mpsc::channel(OUT_QUEUE);
        let (accept, accept_rx) = mpsc::channel(ACCEPT_QUEUE);
        let shared = Arc::new(Shared {
            out,
            channels: Mutex::new(HashMap::new()),
            next: AtomicU32::new(1),
            closed: watch::channel(false).0,
            accept,
            exits: Mutex::new(HashMap::new()),
            sending: Mutex::new(HashMap::new()),
        });
        let mux = Self { shared };
        let control = mux.attach(CONTROL, false);
        crate::sys::spawn_detached(writer(write, out_rx, Arc::clone(&mux.shared), timing.ping));
        crate::sys::spawn_detached(reader(read, Arc::clone(&mux.shared), timing.silent));
        (mux, control, accept_rx)
    }

    /// Opens a channel with a header naming what it carries.
    pub(crate) async fn open(&self, header: &Value) -> Result<(u32, DuplexStream), String> {
        if self.is_closed() {
            return Err("the worker stream is closed".into());
        }
        let id = self.shared.next.fetch_add(1, Ordering::Relaxed);
        let payload = serde_json::to_vec(header).map_err(|e| e.to_string())?;
        // Only the worker's OMP output has a bounded drain in `finish` before its exit.
        let drain_output = header.get("kind").and_then(Value::as_str) == Some("spawn");
        let stream = self.attach(id, drain_output);
        self.shared
            .out
            .send(Frame::new(id, Kind::Open, payload))
            .await
            .map_err(|_| "the worker stream is closed".to_string())?;
        Ok((id, stream))
    }

    /// Queues the exit acknowledgement of channel `id`, the last frame of a spawned OMP's channel:
    /// what its pumps would still queue is dropped. `retire` runs only once the acknowledgement has
    /// its place, and what it returns is held until the acknowledgement is queued, so nobody waiting
    /// for that guard sees the channel retired before.
    pub(crate) async fn exit<G>(
        &self,
        id: u32,
        report: &Value,
        retire: impl FnOnce() -> G,
    ) -> Result<(), String> {
        let payload = serde_json::to_vec(report).map_err(|e| e.to_string())?;
        if id == CONTROL || payload.len() > MAX_PAYLOAD {
            return Err("not an acknowledgement this stream carries".into());
        }
        let slot = tokio::select! {
            biased;
            () = self.closed() => None,
            slot = self.shared.out.reserve() => slot.ok(),
        };
        let slot = slot.ok_or("the worker stream is closed")?;
        let _retired = retire();
        self.shared.sending().remove(&id);
        slot.send(Frame::new(id, Kind::Exit, payload));
        self.shared.forget(id);
        Ok(())
    }

    /// Waits until channel `id` queued its last frame, so an `exit` sent next follows its bytes and
    /// its end. The caller shut its end of the channel down first. Bytes the other side gives no
    /// credit for within `bound` are dropped and the channel closes instead; a closed stream ends
    /// the wait, since nothing reaches the other side any more.
    pub(crate) async fn finish(&self, id: u32, bound: Duration) {
        let Some(mut sent) = self.shared.sending().get(&id).cloned() else {
            return;
        };
        let finished = async {
            if tokio::time::timeout(bound, sent.changed()).await.is_ok() {
                return;
            }
            // Closed credit stops the sender at its next frame.
            self.shared.forget(id);
            let _ = sent.changed().await;
            let _ = self
                .shared
                .out
                .send(Frame::new(id, Kind::Close, Vec::new()))
                .await;
        };
        tokio::select! {
            () = finished => {}
            () = self.closed() => {}
        }
    }

    /// Whether the stream has ended.
    pub(crate) fn is_closed(&self) -> bool {
        *self.shared.closed.borrow()
    }

    /// A bounded command observes stream loss even if it subscribes after the close.
    pub(super) fn cancellation(&self) -> watch::Receiver<bool> {
        self.shared.closed.subscribe()
    }

    /// Waits until the stream ends.
    pub(crate) async fn closed(&self) {
        let mut rx = self.shared.closed.subscribe();
        let _ = rx.wait_for(|c| *c).await;
    }

    /// Ends the stream now.
    pub(crate) fn close(&self) {
        self.shared.shut();
    }

    /// Registers channel `id` and starts its two pumps; returns the user's end.
    fn attach(&self, id: u32, drain_output: bool) -> DuplexStream {
        let (user, far) = tokio::io::duplex(CHUNK);
        let (far_read, far_write) = tokio::io::split(far);
        let (inbound, inbound_rx) = mpsc::unbounded_channel();
        let credit = Arc::new(Semaphore::new(CREDIT as usize));
        let unread = Arc::new(AtomicU32::new(0));
        self.shared.table().insert(
            id,
            Chan {
                inbound,
                credit: Arc::clone(&credit),
                unread: Arc::clone(&unread),
            },
        );
        // Each direction's end counts once; the second removes the channel.
        let ends = Arc::new(AtomicU8::new(0));
        let (sent, sending) = watch::channel(());
        self.shared.sending().insert(id, sending);
        let shared = Arc::clone(&self.shared);
        crate::sys::spawn_detached(async move {
            let delivering = deliver(
                id,
                inbound_rx,
                far_write,
                (Arc::clone(&shared), unread),
                Arc::clone(&ends),
                drain_output,
            );
            let sending = async {
                send(id, far_read, Arc::clone(&shared), credit, ends).await;
                drop(sent);
            };
            tokio::join!(delivering, sending);
            shared.sending().remove(&id);
        });
        user
    }
}

/// One direction of channel `id` ended; the second end removes it from the table.
fn ended(shared: &Shared, id: u32, ends: &AtomicU8) {
    if ends.fetch_add(1, Ordering::AcqRel) == 1 {
        shared.forget(id);
    }
}

/// Hands received bytes to the channel's user, returning credit once the user took them.
async fn deliver(
    id: u32,
    mut inbound: mpsc::UnboundedReceiver<Inbound>,
    mut far: tokio::io::WriteHalf<DuplexStream>,
    (shared, unread): (Arc<Shared>, Arc<AtomicU32>),
    ends: Arc<AtomicU8>,
    drain_output: bool,
) {
    while let Some(item) = inbound.recv().await {
        match item {
            Inbound::Data(bytes) => {
                let n = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
                if far.write_all(&bytes).await.is_err()
                    && (!drain_output || ends.load(Ordering::Acquire) > 0)
                {
                    // A bridge must cancel even when its sender cannot get credit. Only discard
                    // late input while a spawned OMP's final output can still drain.
                    shared.queue(id, Kind::Close, Vec::new()).await;
                    shared.forget(id);
                    return;
                }
                unread.fetch_sub(n, Ordering::AcqRel);
                if !shared
                    .queue(id, Kind::Credit, n.to_be_bytes().to_vec())
                    .await
                {
                    break;
                }
            }
            Inbound::Eof => {
                let _ = far.shutdown().await;
                ended(&shared, id, &ends);
                return;
            }
        }
    }
    // The channel was closed or acknowledged, or the stream ended: the user reads the end.
    let _ = far.shutdown().await;
}

/// Sends what the channel's user writes, within the credit the other side gave.
async fn send(
    id: u32,
    mut far: tokio::io::ReadHalf<DuplexStream>,
    shared: Arc<Shared>,
    credit: Arc<Semaphore>,
    ends: Arc<AtomicU8>,
) {
    let mut buf = vec![0u8; CHUNK];
    loop {
        let n = match far.read(&mut buf).await {
            Ok(0) | Err(_) => {
                shared.queue(id, Kind::Eof, Vec::new()).await;
                ended(&shared, id, &ends);
                return;
            }
            Ok(n) => n,
        };
        let Ok(permits) = credit
            .acquire_many(u32::try_from(n).unwrap_or(u32::MAX))
            .await
        else {
            // The channel or the stream is gone, or the other side's OMP was reaped.
            ended(&shared, id, &ends);
            return;
        };
        permits.forget();
        let data = buf.get(..n).unwrap_or_default().to_vec();
        if !shared.queue(id, Kind::Data, data).await {
            return;
        }
    }
}

async fn writer<W: AsyncWrite + Unpin>(
    mut write: W,
    mut frames: mpsc::Receiver<Frame>,
    shared: Arc<Shared>,
    ping: Duration,
) {
    let mut closed = shared.closed.subscribe();
    let mut bytes = Vec::with_capacity(CHUNK + HEADER);
    loop {
        let frame = tokio::select! {
            f = frames.recv() => match f {
                Some(f) => f,
                None => break,
            },
            () = tokio::time::sleep(ping) => Frame::new(CONTROL, Kind::Ping, Vec::new()),
            _ = closed.wait_for(|c| *c) => break,
        };
        bytes.clear();
        if encode(&frame, &mut bytes).is_err() {
            break;
        }
        let written = tokio::time::timeout(ping * 3, async {
            write.write_all(&bytes).await?;
            write.flush().await
        })
        .await;
        if !matches!(written, Ok(Ok(()))) {
            break;
        }
    }
    let _ = write.shutdown().await;
    shared.shut();
}

async fn reader<R: AsyncRead + Unpin>(mut read: R, shared: Arc<Shared>, silent: Duration) {
    let mut closed = shared.closed.subscribe();
    loop {
        let frame = tokio::select! {
            f = tokio::time::timeout(silent, read_frame(&mut read)) => match f {
                Ok(Ok(Some(frame))) => frame,
                // End of stream, a bad frame, or silence: the stream is over.
                _ => break,
            },
            _ = closed.wait_for(|c| *c) => break,
        };
        if !dispatch(&shared, frame).await {
            break;
        }
    }
    shared.shut();
}

/// Applies one received frame; `false` when the other side broke the protocol.
async fn dispatch(shared: &Arc<Shared>, frame: Frame) -> bool {
    let Frame {
        channel,
        kind,
        payload,
    } = frame;
    match kind {
        Kind::Ping => true,
        Kind::Open => {
            if channel == CONTROL
                || shared.table().contains_key(&channel)
                || shared.exits().contains_key(&channel)
            {
                return false;
            }
            let header = serde_json::from_slice(&payload).unwrap_or(Value::Null);
            let mux = Mux {
                shared: Arc::clone(shared),
            };
            let stream = mux.attach(channel, false);
            let (exit_tx, exit) = oneshot::channel();
            {
                // Channels whose user dropped the receiver (a bridge) never hold a slot for long.
                let mut exits = shared.exits();
                exits.retain(|_, tx| !tx.is_closed());
                exits.insert(channel, exit_tx);
            }
            let accepted = Accepted {
                channel,
                header,
                stream,
                exit,
            };
            if shared.accept.try_send(accepted).is_err() {
                shared.exits().remove(&channel);
                let _ = shared
                    .out
                    .send(Frame::new(channel, Kind::Close, Vec::new()))
                    .await;
                shared.forget(channel);
            }
            true
        }
        Kind::Data => {
            let table = shared.table();
            let Some(chan) = table.get(&channel) else {
                // Data racing a close this side sent.
                return true;
            };
            let n = u32::try_from(payload.len()).unwrap_or(u32::MAX);
            let unread = chan.unread.fetch_add(n, Ordering::AcqRel).saturating_add(n);
            if unread > CREDIT {
                return false;
            }
            let _ = chan.inbound.send(Inbound::Data(payload));
            true
        }
        Kind::Credit => {
            let Ok(bytes) = <[u8; 4]>::try_from(payload.as_slice()) else {
                return false;
            };
            let n = u32::from_be_bytes(bytes) as usize;
            if let Some(chan) = shared.table().get(&channel) {
                if chan.credit.available_permits().saturating_add(n) > CREDIT as usize {
                    return false;
                }
                chan.credit.add_permits(n);
            }
            true
        }
        Kind::Eof => {
            if let Some(chan) = shared.table().get(&channel) {
                let _ = chan.inbound.send(Inbound::Eof);
            }
            true
        }
        Kind::Close => {
            shared.forget(channel);
            true
        }
        Kind::Exit => {
            if channel == CONTROL {
                return false;
            }
            let Ok(report) = serde_json::from_slice::<Value>(&payload) else {
                return false;
            };
            // The reaped OMP reads nothing more and no credit follows: this side stops sending.
            if let Some(chan) = shared.table().get(&channel) {
                chan.credit.close();
            }
            // One acknowledgement per channel: a repeat, or one for a channel this side never
            // accepted, finds no slot.
            if let Some(tx) = shared.exits().remove(&channel) {
                let _ = tx.send(report);
            }
            true
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fast() -> Timing {
        Timing {
            ping: Duration::from_millis(50),
            silent: Duration::from_millis(400),
        }
    }

    /// Two muxes joined by in-memory pipes: (worker, hub, hub's accepted channels).
    fn pair(
        timing: Timing,
    ) -> (
        (Mux, DuplexStream),
        (Mux, DuplexStream),
        mpsc::Receiver<Accepted>,
    ) {
        let (a, b) = tokio::io::duplex(256 * 1024);
        let (ar, aw) = tokio::io::split(a);
        let (br, bw) = tokio::io::split(b);
        let (worker, wc, _) = Mux::start(ar, aw, timing);
        let (hub, hc, accepted) = Mux::start(br, bw, timing);
        ((worker, wc), (hub, hc), accepted)
    }

    #[tokio::test]
    async fn frames_round_trip_and_oversize_is_refused() {
        for (channel, kind, len) in [
            (0, Kind::Ping, 0),
            (5, Kind::Exit, 40),
            (7, Kind::Data, 1),
            (u32::MAX, Kind::Open, 300),
            (3, Kind::Data, MAX_PAYLOAD),
        ] {
            let frame = Frame::new(channel, kind, vec![0xA5; len]);
            let mut bytes = Vec::new();
            encode(&frame, &mut bytes).unwrap();
            assert_eq!(bytes.len(), HEADER + len);
            let mut slice = bytes.as_slice();
            assert_eq!(read_frame(&mut slice).await.unwrap().unwrap(), frame);
            assert!(read_frame(&mut slice).await.unwrap().is_none());
        }
        let big = Frame::new(1, Kind::Data, vec![0; MAX_PAYLOAD + 1]);
        assert!(matches!(
            encode(&big, &mut Vec::new()),
            Err(FrameError::TooLarge(_))
        ));
        let mut forged = Vec::new();
        forged.extend_from_slice(&u32::try_from(MAX_PAYLOAD + 1).unwrap().to_be_bytes());
        forged.extend_from_slice(&[0, 0, 0, 1, 2]);
        assert!(matches!(
            read_frame(&mut forged.as_slice()).await,
            Err(FrameError::TooLarge(_))
        ));
        let unknown = [0, 0, 0, 0, 0, 0, 0, 1, 99];
        assert!(matches!(
            read_frame(&mut unknown.as_slice()).await,
            Err(FrameError::UnknownKind(99))
        ));
        let cut = [0, 0, 0, 4, 0, 0];
        assert!(matches!(
            read_frame(&mut cut.as_slice()).await,
            Err(FrameError::Io(_))
        ));
    }

    #[tokio::test]
    async fn channels_carry_bytes_both_ways_and_end_with_eof() {
        let ((worker, mut wc), (_hub, mut hc), mut accepted) = pair(Timing::STANDARD);
        wc.write_all(b"hello\n").await.unwrap();
        let mut buf = [0u8; 6];
        hc.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hello\n");
        let (id, mut opened) = worker.open(&json!({ "kind": "bridge" })).await.unwrap();
        let mut got = accepted.recv().await.unwrap();
        assert_eq!(
            (got.channel, got.header["kind"].as_str()),
            (id, Some("bridge"))
        );
        got.stream.write_all(b"ping").await.unwrap();
        got.stream.shutdown().await.unwrap();
        let mut text = String::new();
        opened.read_to_string(&mut text).await.unwrap();
        assert_eq!(text, "ping");
        opened.write_all(b"pong").await.unwrap();
        drop(opened);
        let mut back = String::new();
        got.stream.read_to_string(&mut back).await.unwrap();
        assert_eq!(back, "pong");
    }

    #[tokio::test]
    async fn pending_accepts_are_bounded() {
        let (a, mut peer) = tokio::io::duplex(1024);
        let (read, write) = tokio::io::split(a);
        let (_mux, _control, mut accepted) = Mux::start(read, write, Timing::STANDARD);
        let last = u32::try_from(ACCEPT_QUEUE).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut bytes = Vec::new();
            for channel in 1..=last {
                encode(&Frame::new(channel, Kind::Open, b"{}".to_vec()), &mut bytes).unwrap();
            }
            peer.write_all(&bytes).await.unwrap();
            // Let every pending channel reach the receiver without taking any.
            while accepted.len() < ACCEPT_QUEUE {
                tokio::task::yield_now().await;
            }

            let rejected = last + 1;
            bytes.clear();
            encode(
                &Frame::new(rejected, Kind::Open, b"{}".to_vec()),
                &mut bytes,
            )
            .unwrap();
            // A credit reply for this data follows the rejection, so the peer can distinguish
            // a dropped open from one that was silently queued.
            encode(&Frame::new(CONTROL, Kind::Data, vec![1]), &mut bytes).unwrap();
            peer.write_all(&bytes).await.unwrap();
            assert_eq!(
                read_frame(&mut peer).await.unwrap().unwrap(),
                Frame::new(rejected, Kind::Close, Vec::new())
            );
            for channel in 1..=last {
                assert_eq!(accepted.try_recv().unwrap().channel, channel);
            }
            assert!(matches!(
                accepted.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
        })
        .await
        .unwrap();
    }

    /// The exit frame reaches the accepted channel once, after its bytes and even after its
    /// close; a stream that ends first leaves the waiter with no acknowledgement.
    #[tokio::test]
    async fn one_exit_acknowledgement_per_channel_and_none_after_the_end() {
        let ((worker, _wc), (hub, _hc), mut accepted) = pair(Timing::STANDARD);
        let (id, mut opened) = worker.open(&json!({ "kind": "spawn" })).await.unwrap();
        let mut got = accepted.recv().await.unwrap();
        opened.write_all(b"last").await.unwrap();
        drop(opened);
        let mut text = String::new();
        got.stream.read_to_string(&mut text).await.unwrap();
        drop(got.stream);
        assert_eq!(text, "last");
        worker
            .exit(id, &json!({ "attempt": "a1" }), || ())
            .await
            .unwrap();
        worker
            .exit(id, &json!({ "attempt": "again" }), || ())
            .await
            .unwrap();
        assert_eq!(got.exit.await.unwrap(), json!({ "attempt": "a1" }));
        assert!(worker.exit(CONTROL, &json!({}), || ()).await.is_err());
        let (_, _second) = worker.open(&json!({ "kind": "spawn" })).await.unwrap();
        let pending = accepted.recv().await.unwrap();
        hub.close();
        assert!(
            pending.exit.await.is_err(),
            "no acknowledgement arrives after the end"
        );
    }

    /// The frames of channel `id` up to and including its first `last` frame.
    async fn frames_until(peer: &mut DuplexStream, id: u32, last: Kind) -> Vec<Frame> {
        let mut frames = Vec::new();
        loop {
            let frame = read_frame(peer).await.unwrap().unwrap();
            if frame.channel != id {
                continue;
            }
            let done = frame.kind == last;
            frames.push(frame);
            if done {
                return frames;
            }
        }
    }

    /// The frames of channel `id` up to and including its exit acknowledgement.
    async fn frames_until_exit(peer: &mut DuplexStream, id: u32) -> Vec<Frame> {
        frames_until(peer, id, Kind::Exit).await
    }

    fn kinds(frames: &[Frame]) -> Vec<Kind> {
        frames.iter().map(|f| f.kind).collect()
    }

    /// The other side sends `count` full data frames on channel `id`, then a control byte whose
    /// credit shows that all of them were dispatched. Returns what channel `id` sent until then.
    async fn send_data(peer: &mut DuplexStream, id: u32, count: usize) -> Vec<Frame> {
        let mut bytes = Vec::new();
        for _ in 0..count {
            encode(&Frame::new(id, Kind::Data, vec![9; CHUNK]), &mut bytes).unwrap();
        }
        encode(&Frame::new(CONTROL, Kind::Data, vec![1]), &mut bytes).unwrap();
        peer.write_all(&bytes).await.unwrap();
        let mut frames = Vec::new();
        loop {
            let frame = read_frame(peer).await.unwrap().unwrap();
            if frame.channel == CONTROL && frame.kind == Kind::Credit {
                return frames;
            }
            if frame.channel == id {
                frames.push(frame);
            }
        }
    }

    /// What channel `id` still sends until the stream is quiet.
    async fn late_kinds(peer: &mut DuplexStream, id: u32) -> Vec<Kind> {
        let mut late = Vec::new();
        while let Ok(frame) =
            tokio::time::timeout(Duration::from_millis(300), read_frame(peer)).await
        {
            let frame = frame.unwrap().unwrap();
            if frame.channel == id {
                late.push(frame.kind);
            }
        }
        late
    }

    /// When the other side's bytes for a channel meet the end of its OMP.
    #[derive(Clone, Copy, Debug)]
    enum LateInput {
        /// They arrive after the end of output: the refusal goes out before the acknowledgement.
        BeforeExit,
        /// They arrive after the acknowledgement: they are ignored.
        AfterExit,
        /// They wait on a user that takes them only after the acknowledgement.
        Buffered,
    }

    /// Input that arrives late never puts a close or a credit after the acknowledgement, and the
    /// stream goes on.
    #[tokio::test]
    async fn late_input_puts_no_frame_after_the_acknowledgement() {
        let (a, mut peer) = tokio::io::duplex(4 * 1024 * 1024);
        let (read, write) = tokio::io::split(a);
        let (mux, _control, _) = Mux::start(read, write, Timing::STANDARD);
        let mut cases = vec![
            LateInput::BeforeExit,
            LateInput::AfterExit,
            LateInput::Buffered,
        ];
        cases.extend(cases.clone().into_iter().rev());
        tokio::time::timeout(Duration::from_secs(20), async {
            for case in cases {
                let (id, mut opened) = mux.open(&json!({ "kind": "spawn" })).await.unwrap();
                opened.write_all(b"last").await.unwrap();
                opened.shutdown().await.unwrap();
                let user = matches!(case, LateInput::Buffered).then_some(opened);
                let output = frames_until(&mut peer, id, Kind::Eof).await;
                assert_eq!(
                    kinds(&output),
                    [Kind::Open, Kind::Data, Kind::Eof],
                    "{case:?}"
                );
                let mut before = match case {
                    LateInput::BeforeExit => kinds(&send_data(&mut peer, id, 1).await),
                    LateInput::AfterExit => Vec::new(),
                    LateInput::Buffered => kinds(&send_data(&mut peer, id, 2).await),
                };
                mux.finish(id, Duration::from_secs(60)).await;
                mux.exit(id, &json!({ "attempt": "a1" }), || ())
                    .await
                    .unwrap();
                before.extend(kinds(&frames_until_exit(&mut peer, id).await));
                assert_eq!(before.pop(), Some(Kind::Exit), "{case:?}");
                assert!(
                    before.len() <= 1
                        && before
                            .iter()
                            .all(|k| [Kind::Close, Kind::Credit].contains(k)),
                    "{case:?}: {before:?}"
                );
                if let Some(mut user) = user {
                    let mut taken = Vec::new();
                    user.read_to_end(&mut taken).await.unwrap();
                    assert!(taken.len() >= CHUNK, "{case:?}: {}", taken.len());
                }
                let mut late = kinds(&send_data(&mut peer, id, 1).await);
                late.extend(late_kinds(&mut peer, id).await);
                assert!(late.is_empty(), "{case:?}: {late:?}");
                assert!(!mux.is_closed(), "{case:?}");
            }
        })
        .await
        .unwrap();
    }

    /// Neither end of a bridge has an OMP drain deadline. Once delivery fails, it must cancel
    /// the peer without waiting for more outbound credit or granting credit for dropped input.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_bridge_closes_even_when_out_of_credit() {
        for accepting in [false, true] {
            let (a, mut peer) = tokio::io::duplex(2 * CREDIT as usize);
            let (read, write) = tokio::io::split(a);
            let (mux, _control, mut accepted) = Mux::start(read, write, Timing::STANDARD);
            let header = json!({ "kind": "bridge" });
            let (id, mut stream) = if accepting {
                let mut bytes = Vec::new();
                let open = Frame::new(1, Kind::Open, serde_json::to_vec(&header).unwrap());
                encode(&open, &mut bytes).unwrap();
                peer.write_all(&bytes).await.unwrap();
                let got = accepted.recv().await.unwrap();
                (got.channel, got.stream)
            } else {
                let opened = mux.open(&header).await.unwrap();
                let frame = read_frame(&mut peer).await.unwrap().unwrap();
                assert_eq!(frame.kind, Kind::Open);
                opened
            };
            stream
                .write_all(&vec![7; CREDIT as usize + CHUNK])
                .await
                .unwrap();
            drop(stream);
            let mut sent = 0;
            while sent < CREDIT as usize {
                let frame = read_frame(&mut peer).await.unwrap().unwrap();
                assert_eq!((frame.channel, frame.kind), (id, Kind::Data));
                sent += frame.payload.len();
            }
            assert_eq!(sent, CREDIT as usize);
            let mut bytes = Vec::new();
            encode(&Frame::new(id, Kind::Data, vec![1]), &mut bytes).unwrap();
            peer.write_all(&bytes).await.unwrap();
            assert_eq!(
                read_frame(&mut peer).await.unwrap().unwrap(),
                Frame::new(id, Kind::Close, Vec::new())
            );
            assert_eq!(send_data(&mut peer, id, 1).await, Vec::<Frame>::new());
            assert!(!mux.is_closed());
        }
    }

    /// Input that meets a user which left while its last bytes wait for credit does not cut them
    /// off: they follow once credit comes back.
    #[tokio::test]
    async fn late_input_does_not_cut_off_output_waiting_for_credit() {
        let (a, mut peer) = tokio::io::duplex(4 * 1024 * 1024);
        let (read, write) = tokio::io::split(a);
        let (mux, _control, _) = Mux::start(read, write, Timing::STANDARD);
        let total = CREDIT as usize + CHUNK;
        tokio::time::timeout(Duration::from_secs(10), async {
            let (id, mut opened) = mux.open(&json!({ "kind": "spawn" })).await.unwrap();
            opened.write_all(&vec![7; total]).await.unwrap();
            drop(opened);
            let mut frames = send_data(&mut peer, id, 1).await;
            let more = u32::try_from(CHUNK).unwrap().to_be_bytes().to_vec();
            let mut bytes = Vec::new();
            encode(&Frame::new(id, Kind::Credit, more), &mut bytes).unwrap();
            peer.write_all(&bytes).await.unwrap();
            frames.extend(frames_until(&mut peer, id, Kind::Eof).await);
            assert!(!kinds(&frames).contains(&Kind::Close));
            let sent: usize = frames
                .iter()
                .filter(|f| f.kind == Kind::Data)
                .map(|f| f.payload.len())
                .sum();
            assert_eq!(sent, total);
        })
        .await
        .unwrap();
    }

    /// A hub user still writing when its OMP ended waits for credit that no longer comes: the
    /// acknowledgement ends that wait.
    #[tokio::test]
    async fn the_acknowledgement_ends_a_writer_waiting_for_credit() {
        let ((worker, _wc), (_hub, _hc), mut accepted) = pair(Timing::STANDARD);
        let (id, mut opened) = worker.open(&json!({ "kind": "spawn" })).await.unwrap();
        let got = accepted.recv().await.unwrap();
        let mut stream = got.stream;
        let input = vec![7; 2 * CREDIT as usize];
        let writer = tokio::spawn(async move { stream.write_all(&input).await });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!writer.is_finished(), "the writer waits for credit");
        opened.shutdown().await.unwrap();
        worker.finish(id, Duration::from_secs(60)).await;
        let report = json!({ "attempt": "a1" });
        worker.exit(id, &report, || ()).await.unwrap();
        assert_eq!(got.exit.await.unwrap(), report);
        let written = tokio::time::timeout(Duration::from_secs(5), writer)
            .await
            .unwrap()
            .unwrap();
        assert!(written.is_err());
        drop(opened);
    }

    /// While the stream takes no frame, an acknowledgement waits for its place and retires nothing;
    /// the stream's end ends that wait.
    #[tokio::test]
    async fn an_acknowledgement_without_room_ends_with_the_stream() {
        let (a, _peer) = tokio::io::duplex(16);
        let (read, write) = tokio::io::split(a);
        let (mux, _control, _) = Mux::start(read, write, Timing::STANDARD);
        let none = json!({});
        let bound = Duration::from_millis(100);
        while tokio::time::timeout(bound, mux.open(&none)).await.is_ok() {}
        let mut retired = false;
        {
            let mut exit = std::pin::pin!(mux.exit(1, &none, || retired = true));
            assert!(tokio::time::timeout(bound, exit.as_mut()).await.is_err());
            mux.close();
            assert!(
                tokio::time::timeout(Duration::from_secs(5), exit)
                    .await
                    .unwrap()
                    .is_err()
            );
        }
        assert!(!retired);
    }

    /// After `finish`, the acknowledgement follows the channel's last bytes and its end. A peer
    /// that returns no credit holds it only for the bound, and the channel closes before the
    /// acknowledgement; a closed stream ends the wait at once.
    #[tokio::test]
    async fn finish_puts_the_acknowledgement_after_the_channel_end_within_a_bound() {
        let (a, mut peer) = tokio::io::duplex(4 * 1024 * 1024);
        let (read, write) = tokio::io::split(a);
        let (mux, _control, _) = Mux::start(read, write, Timing::STANDARD);
        tokio::time::timeout(Duration::from_secs(10), async {
            let (id, mut opened) = mux.open(&json!({})).await.unwrap();
            opened.write_all(b"last").await.unwrap();
            opened.shutdown().await.unwrap();
            mux.finish(id, Duration::from_secs(60)).await;
            mux.exit(id, &json!({ "attempt": "a1" }), || ())
                .await
                .unwrap();
            let frames = frames_until_exit(&mut peer, id).await;
            let kinds: Vec<Kind> = frames.iter().map(|f| f.kind).collect();
            assert_eq!(kinds, [Kind::Open, Kind::Data, Kind::Eof, Kind::Exit]);
            assert_eq!(frames[1].payload, b"last");

            let (starved, mut opened) = mux.open(&json!({})).await.unwrap();
            opened
                .write_all(&vec![7; CREDIT as usize + CHUNK])
                .await
                .unwrap();
            drop(opened);
            let before_finish = std::time::Instant::now();
            mux.finish(starved, Duration::from_millis(300)).await;
            assert!(before_finish.elapsed() >= Duration::from_millis(300));
            mux.exit(starved, &json!({ "attempt": "a2" }), || ())
                .await
                .unwrap();
            let frames = frames_until_exit(&mut peer, starved).await;
            let data: Vec<&Frame> = frames.iter().filter(|f| f.kind == Kind::Data).collect();
            let mut expected = vec![Kind::Open];
            expected.extend(std::iter::repeat_n(Kind::Data, data.len()));
            expected.extend([Kind::Close, Kind::Exit]);
            let kinds: Vec<Kind> = frames.iter().map(|f| f.kind).collect();
            assert_eq!(kinds, expected);
            let sent: usize = data.iter().map(|f| f.payload.len()).sum();
            assert!(sent > 0 && sent <= CREDIT as usize, "{sent}");

            let (held, mut opened) = mux.open(&json!({})).await.unwrap();
            opened
                .write_all(&vec![7; CREDIT as usize + CHUNK])
                .await
                .unwrap();
            drop(opened);
            mux.close();
            mux.finish(held, Duration::from_secs(60)).await;
        })
        .await
        .unwrap();
    }

    /// A reader that takes nothing holds the sender at 1 MiB on that channel, while another
    /// channel still flows; once read, everything arrives in order.
    #[tokio::test]
    async fn credit_bounds_one_channel_without_stalling_others() {
        let ((worker, _wc), (_hub, mut hc), mut accepted) = pair(Timing::STANDARD);
        let (_, mut slow) = worker.open(&json!({})).await.unwrap();
        let mut slow_far = accepted.recv().await.unwrap().stream;
        let total = 3 * CREDIT as usize;
        let writer = tokio::spawn(async move {
            let data: Vec<u8> = (0..total).map(|i| u8::try_from(i % 251).unwrap()).collect();
            slow.write_all(&data).await.unwrap();
            slow.shutdown().await.unwrap();
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!writer.is_finished(), "the sender waits for credit");
        let (_, mut other) = worker.open(&json!({})).await.unwrap();
        let mut other_far = accepted.recv().await.unwrap().stream;
        other.write_all(b"through").await.unwrap();
        let mut buf = [0u8; 7];
        other_far.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"through");
        let mut received = Vec::new();
        slow_far.read_to_end(&mut received).await.unwrap();
        assert_eq!(received.len(), total);
        assert!(
            received
                .iter()
                .enumerate()
                .all(|(i, b)| usize::from(*b) == i % 251)
        );
        writer.await.unwrap();
        // The control channel is untouched.
        drop(hc.write_all(b"x").await);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn closing_before_reader_and_writer_start_is_remembered() {
        let (a, _peer) = tokio::io::duplex(1024);
        let (ar, aw) = tokio::io::split(a);
        let (mux, _control, _) = Mux::start(ar, aw, Timing::STANDARD);
        // Close and observe the state without yielding to the spawned tasks.
        mux.close();
        assert!(mux.is_closed());
        let closed = mux.closed();
        tokio::pin!(closed);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(closed.as_mut().poll(&mut cx).is_ready());
    }

    #[tokio::test]
    async fn silence_closes_the_stream_and_every_channel() {
        let (a, b) = tokio::io::duplex(1024);
        let (ar, aw) = tokio::io::split(a);
        let (mux, mut control, _) = Mux::start(ar, aw, fast());
        // The far end never writes a frame (not even a ping).
        let _keep = b;
        tokio::time::timeout(Duration::from_secs(5), mux.closed())
            .await
            .unwrap();
        assert!(mux.is_closed());
        let mut rest = Vec::new();
        control.read_to_end(&mut rest).await.unwrap();
        assert!(mux.open(&json!({})).await.is_err());
    }

    #[tokio::test]
    async fn pings_keep_an_idle_stream_open() {
        let ((worker, _wc), (hub, _hc), _accepted) = pair(fast());
        tokio::time::sleep(Duration::from_millis(1000)).await;
        assert!(!worker.is_closed() && !hub.is_closed());
        hub.close();
        tokio::time::timeout(Duration::from_secs(5), worker.closed())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_sender_over_its_credit_breaks_the_stream() {
        let (a, b) = tokio::io::duplex(4 * 1024 * 1024);
        let (ar, aw) = tokio::io::split(a);
        let (mux, _control, _) = Mux::start(ar, aw, Timing::STANDARD);
        let (_br, mut bw) = tokio::io::split(b);
        let mut bytes = Vec::new();
        for _ in 0..17 {
            encode(&Frame::new(CONTROL, Kind::Data, vec![1; CHUNK]), &mut bytes).unwrap();
        }
        bw.write_all(&bytes).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), mux.closed())
            .await
            .unwrap();
    }
}
