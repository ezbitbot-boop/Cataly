//! The tool calls a session's bridge forwarded in this hub run (EXT req. 18), by tool call ID:
//! running ones and the answers of finished ones. A call ID seen again gets the first call's
//! answer and runs nothing twice for the whole hub run, and Cataly can read the answer of a call
//! its bridge stopped waiting for (`call.result`).
//!
//! One mutex decides whether a call is new. Running calls and recent answers stay in memory.
//! Older answers move to an archive: an anonymous SQLite file that SQLite deletes when it closes,
//! holding each answer sealed with a key made for this run and kept only in memory. In memory,
//! each archived call keeps a 32-byte digest of its caller and ID and the ticket of its sealed
//! record, so a repeat is recognised without reading the disk; only a repeat or a `call.result`
//! reads its record back. Each side (Cataly's own calls, or all work sessions' together) has its
//! own limits, so work sessions cannot use up the room for Cataly's calls. A side that has no
//! room left refuses new calls and runs nothing; it never drops a running call or a kept answer.

use std::collections::{HashMap, VecDeque};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use ring::aead::{Aad, CHACHA20_POLY1305, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use ring::digest::{Context, SHA256};
use ring::rand::{SecureRandom, SystemRandom};
use rusqlite::Connection;
use tokio::sync::{Notify, oneshot, watch};

use crate::sys::now_ms;

/// Finished calls whose answers stay in memory per side; beyond half of it, the oldest move to
/// the archive.
const KEPT: usize = 256;
/// Answer bytes those calls hold at most per side.
const KEPT_BYTES: usize = 8 << 20;
/// Calls running at once per side; a call beyond them is refused.
const RUNNING: usize = 256;
/// Calls archived per side in one hub run; each holds a digest and a ticket in memory.
const ARCHIVED: usize = 1 << 17;
/// Sealed bytes archived per side in one hub run.
const ARCHIVED_BYTES: usize = 128 << 20;
/// Answers sent to the archive at once.
const SPILL: usize = 64;
/// Archive jobs waiting at most: answers being written and archived answers being read.
const QUEUE: usize = 1024;

/// Whose call it is. A lookup sees only the calls of its own side: Cataly's calls, or one work
/// session connection's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Caller {
    Lead,
    Lane(String),
}

impl Caller {
    fn is_lane(&self) -> bool {
        matches!(self, Self::Lane(_))
    }
}

/// A finished call's answer, as the bridge was or would have been given it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Answer {
    pub(crate) text: String,
    pub(crate) error: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum State {
    Running,
    Done(Answer),
    /// The call's task ended without an answer (it panicked; the hub went on).
    Lost,
}

/// Where one call stands, as [`Seen::wait`] read it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Done(Answer),
    Running,
    Lost,
}

/// Whether a finished call's answer has a copy in the archive yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kept {
    Unsaved,
    /// Being written under this ticket; the call leaves memory once the write is confirmed.
    Saving(u32),
    /// The archive could not take it; it stays in memory for the rest of the run.
    Pinned,
}

struct Call {
    serial: u64,
    caller: Caller,
    id: String,
    op: String,
    started_ms: i64,
    state: watch::Sender<State>,
    kept: Kept,
}

impl Call {
    fn finished(&self) -> bool {
        *self.state.borrow() != State::Running
    }

    fn bytes(&self) -> usize {
        let text = match &*self.state.borrow() {
            State::Done(answer) => answer.text.len(),
            State::Running | State::Lost => 0,
        };
        text + self.op.len() + self.id.len()
    }
}

/// What one side has archived in this run, and why it can archive no more.
#[derive(Default)]
struct Side {
    archived: usize,
    archived_bytes: usize,
    full: Option<String>,
}

impl Side {
    /// This side archives nothing more in this run; the first reason stays and is logged once.
    fn close(&mut self, lane: bool, why: String) {
        if self.full.is_none() {
            let side = if lane { "work sessions" } else { "cataly" };
            crate::log::error(
                "tool call archive closed; new calls of this side are refused",
                &[("side", &side), ("reason", &why)],
            );
            self.full = Some(why);
        }
    }
}

#[derive(Default)]
struct Hot {
    calls: VecDeque<Call>,
    next: u64,
    /// Archived calls by digest of caller and ID: the ticket of each sealed record.
    index: HashMap<[u8; 32], u32>,
    tickets: u32,
    lead: Side,
    lanes: Side,
    archive: Option<Result<SyncSender<Job>, String>>,
}

impl Hot {
    fn side(&mut self, lane: bool) -> &mut Side {
        if lane {
            &mut self.lanes
        } else {
            &mut self.lead
        }
    }
}

#[derive(Default)]
struct Shared {
    hot: Mutex<Hot>,
    /// Wakes a call waiting for room once an archive write settles.
    settled: Notify,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Hot> {
        self.hot.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The archive confirmed or failed one write: a confirmed call leaves memory for the index.
    fn saved(&self, ticket: u32, saved: Result<(), String>) {
        {
            let mut hot = self.lock();
            if let Some(at) = hot
                .calls
                .iter()
                .position(|c| c.kept == Kept::Saving(ticket))
            {
                match saved {
                    Ok(()) => {
                        if let Some(call) = hot.calls.remove(at) {
                            hot.index.insert(digest(&call.caller, &call.id), ticket);
                        }
                    }
                    Err(why) => {
                        let mut lane = false;
                        if let Some(call) = hot.calls.get_mut(at) {
                            call.kept = Kept::Pinned;
                            lane = call.caller.is_lane();
                        }
                        hot.side(lane).close(lane, why);
                    }
                }
            }
        }
        self.settled.notify_waiters();
    }
}

/// The registry; cheap to share.
#[derive(Clone, Default)]
pub(crate) struct Calls {
    inner: Arc<Shared>,
}

/// A call seen before: what it is and how to wait for its answer.
pub(crate) struct Seen {
    pub(crate) op: String,
    pub(crate) started_ms: i64,
    state: watch::Receiver<State>,
}

impl Seen {
    fn fixed(op: String, started_ms: i64, state: State) -> Self {
        Self {
            op,
            started_ms,
            state: watch::Sender::new(state).subscribe(),
        }
    }

    /// The call's outcome, waiting while it runs: at most `limit`, or until it ends without one.
    pub(crate) async fn wait(mut self, limit: Option<Duration>) -> Outcome {
        let ended = self.state.wait_for(|s| *s != State::Running);
        let state = match limit {
            Some(limit) => match tokio::time::timeout(limit, ended).await {
                Ok(read) => read.map(|s| s.clone()),
                Err(_) => return Outcome::Running,
            },
            None => ended.await.map(|s| s.clone()),
        };
        match state {
            Ok(State::Done(answer)) => Outcome::Done(answer),
            Ok(State::Running) => Outcome::Running,
            Ok(State::Lost) | Err(_) => Outcome::Lost,
        }
    }
}

/// The running call this hub must answer; dropped without [`Running::finish`] it is lost.
pub(crate) struct Running {
    calls: Calls,
    serial: u64,
    done: bool,
}

impl Running {
    pub(crate) fn finish(mut self, answer: Answer) {
        self.calls.set(self.serial, State::Done(answer));
        self.done = true;
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if !self.done {
            self.calls.set(self.serial, State::Lost);
        }
    }
}

/// What [`Calls::begin`] found.
pub(crate) enum Begun {
    /// A new call: run it, then finish it.
    New(Running),
    /// Nothing runs: the answer is the first call's with this call ID, or the refusal of a call
    /// that found no room.
    Answered(Seen),
}

enum Admit {
    Yes,
    /// Room comes once an archive write settles.
    Wait,
    No(String),
}

impl Calls {
    /// Records a call before it runs, unless `caller` sent the same call ID before. Only a repeat
    /// of an archived call, or a call waiting for room, waits; nothing is held while it does.
    pub(crate) async fn begin(&self, caller: &Caller, id: &str, op: &str) -> Begun {
        let ticket = loop {
            let mut settled = std::pin::pin!(self.inner.settled.notified());
            {
                let mut hot = self.inner.lock();
                if let Some(seen) = find(&hot.calls, caller, id) {
                    return Begun::Answered(seen);
                }
                if let Some(&ticket) = archived(&hot, caller, id) {
                    break ticket;
                }
                match self.admit(&mut hot, caller) {
                    Admit::Yes => return Begun::New(self.push(&mut hot, caller, id, op)),
                    Admit::No(why) => {
                        let refused = Answer {
                            text: format!(
                                "Cataly refused call {id} ({op}): {why}. Nothing ran; make it \
                                 again as a new call later"
                            ),
                            error: true,
                        };
                        let refused = State::Done(refused);
                        return Begun::Answered(Seen::fixed(op.into(), now_ms(), refused));
                    }
                    Admit::Wait => {
                        settled.as_mut().enable();
                    }
                }
            }
            settled.await;
        };
        Begun::Answered(match self.read(ticket, caller, id).await {
            Ok(record) => Seen::fixed(record.op, record.started_ms, record.state),
            Err(why) => {
                let unreadable = Answer {
                    text: format!(
                        "call {id} already ran in this hub run, but its answer could not be read \
                         back ({why}); it was not run again. Check what it would have changed \
                         before making a new call"
                    ),
                    error: true,
                };
                Seen::fixed(op.into(), now_ms(), State::Done(unreadable))
            }
        })
    }

    /// A call `caller` sent in this hub run, running or finished. An error means an archived
    /// answer could not be read back.
    pub(crate) async fn lookup(&self, caller: &Caller, id: &str) -> Result<Option<Seen>, String> {
        let ticket = {
            let hot = self.inner.lock();
            if let Some(seen) = find(&hot.calls, caller, id) {
                return Ok(Some(seen));
            }
            match archived(&hot, caller, id) {
                Some(&ticket) => ticket,
                None => return Ok(None),
            }
        };
        let record = self.read(ticket, caller, id).await?;
        Ok(Some(Seen::fixed(
            record.op,
            record.started_ms,
            record.state,
        )))
    }

    fn push(&self, hot: &mut Hot, caller: &Caller, id: &str, op: &str) -> Running {
        let serial = hot.next;
        hot.next += 1;
        hot.calls.push_back(Call {
            serial,
            caller: caller.clone(),
            id: id.to_string(),
            op: op.to_string(),
            started_ms: now_ms(),
            state: watch::Sender::new(State::Running),
            kept: Kept::Unsaved,
        });
        Running {
            calls: self.clone(),
            serial,
            done: false,
        }
    }

    /// Whether `caller`'s side has room for one more call.
    fn admit(&self, hot: &mut Hot, caller: &Caller) -> Admit {
        let lane = caller.is_lane();
        let (mut running, mut kept, mut bytes) = (0, 0, 0);
        for call in hot.calls.iter().filter(|c| c.caller.is_lane() == lane) {
            if call.finished() {
                kept += 1;
                bytes += call.bytes();
            } else {
                running += 1;
            }
        }
        if running >= RUNNING {
            return Admit::No(format!("{RUNNING} calls from this side are still running"));
        }
        if kept < KEPT && bytes < KEPT_BYTES {
            return Admit::Yes;
        }
        self.spill(hot, lane);
        let saving = |c: &Call| c.caller.is_lane() == lane && matches!(c.kept, Kept::Saving(_));
        if hot.calls.iter().any(saving) {
            return Admit::Wait;
        }
        Admit::No(
            hot.side(lane)
                .full
                .clone()
                .unwrap_or_else(|| "its archive of earlier calls takes no more answers".into()),
        )
    }

    fn set(&self, serial: u64, state: State) {
        let mut hot = self.inner.lock();
        let Some(call) = hot.calls.iter().find(|c| c.serial == serial) else {
            return;
        };
        call.state.send_replace(state);
        let lane = call.caller.is_lane();
        self.spill(&mut hot, lane);
    }

    /// Sends the oldest finished answers of one side to the archive while that side keeps more
    /// than half of its in-memory room.
    fn spill(&self, hot: &mut Hot, lane: bool) {
        let unsaved =
            |c: &Call| c.caller.is_lane() == lane && c.kept == Kept::Unsaved && c.finished();
        let (mut kept, mut bytes) = hot
            .calls
            .iter()
            .filter(|c| unsaved(c))
            .fold((0, 0), |(n, b), c| (n + 1, b + c.bytes()));
        let over = |kept: usize, bytes: usize| kept > KEPT / 2 || bytes > KEPT_BYTES / 2;
        if !over(kept, bytes) || hot.side(lane).full.is_some() {
            return;
        }
        let jobs = match self.archive(hot) {
            Ok(jobs) => jobs,
            Err(why) => {
                hot.side(lane).close(lane, why);
                return;
            }
        };
        let Hot {
            calls,
            tickets,
            lead,
            lanes,
            ..
        } = hot;
        let side = if lane { lanes } else { lead };
        for call in calls.iter_mut().filter(|c| unsaved(c)).take(SPILL) {
            if !over(kept, bytes) {
                break;
            }
            let payload_bytes = call.bytes();
            if side.archived >= ARCHIVED || side.archived_bytes + payload_bytes > ARCHIVED_BYTES {
                let why = format!(
                    "its archive of this side's calls is full ({ARCHIVED} calls or {} MiB) until \
                     the hub restarts",
                    ARCHIVED_BYTES >> 20
                );
                side.close(lane, why);
                return;
            }
            let job = Job::Put {
                ticket: *tickets,
                digest: digest(&call.caller, &call.id),
                record: Record {
                    op: call.op.clone(),
                    started_ms: call.started_ms,
                    state: call.state.borrow().clone(),
                },
            };
            match jobs.try_send(job) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => return,
                Err(TrySendError::Disconnected(_)) => {
                    side.close(lane, "its archive of earlier calls stopped".into());
                    return;
                }
            }
            call.kept = Kept::Saving(*tickets);
            *tickets += 1;
            side.archived += 1;
            side.archived_bytes += payload_bytes;
            kept -= 1;
            bytes -= payload_bytes;
        }
    }

    /// The archive's queue, starting its thread on first use.
    fn archive(&self, hot: &mut Hot) -> Result<SyncSender<Job>, String> {
        hot.archive
            .get_or_insert_with(|| {
                let (jobs, queue) = mpsc::sync_channel(QUEUE);
                let shared = Arc::downgrade(&self.inner);
                std::thread::Builder::new()
                    .name("cataly-calls".into())
                    .spawn(move || serve(&queue, &shared))
                    .map(|_| jobs)
                    .map_err(|e| format!("its archive of earlier calls could not start: {e}"))
            })
            .clone()
    }

    /// One archived call's record, read off the hub's threads.
    async fn read(&self, ticket: u32, caller: &Caller, id: &str) -> Result<Record, String> {
        let (reply, answer) = oneshot::channel();
        let job = Job::Get {
            ticket,
            digest: digest(caller, id),
            reply,
        };
        let sent = match &self.inner.lock().archive {
            Some(Ok(jobs)) => jobs.try_send(job).map_err(|e| match e {
                TrySendError::Full(_) => "its archive of earlier calls is busy".to_string(),
                TrySendError::Disconnected(_) => "its archive of earlier calls stopped".to_string(),
            }),
            Some(Err(why)) => Err(why.clone()),
            None => Err("its archive of earlier calls is not open".into()),
        };
        sent?;
        answer
            .await
            .map_err(|_| "its archive of earlier calls stopped".to_string())?
    }
}

fn find(calls: &VecDeque<Call>, caller: &Caller, id: &str) -> Option<Seen> {
    calls
        .iter()
        .find(|c| c.caller == *caller && c.id == id)
        .map(|c| Seen {
            op: c.op.clone(),
            started_ms: c.started_ms,
            state: c.state.subscribe(),
        })
}

fn archived<'a>(hot: &'a Hot, caller: &Caller, id: &str) -> Option<&'a u32> {
    if hot.index.is_empty() {
        return None;
    }
    hot.index.get(&digest(caller, id))
}

/// SHA-256 of the caller's kind, the length and bytes of its name, then the call ID: distinct
/// callers and IDs never share an encoding.
fn digest(caller: &Caller, id: &str) -> [u8; 32] {
    let mut context = Context::new(&SHA256);
    match caller {
        Caller::Lead => context.update(&[0]),
        Caller::Lane(handle) => {
            context.update(&[1]);
            context.update(&handle.len().to_le_bytes());
            context.update(handle.as_bytes());
        }
    }
    context.update(id.as_bytes());
    <[u8; 32]>::try_from(context.finish().as_ref()).unwrap_or_default()
}

/// A finished call as the archive keeps it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Record {
    op: String,
    started_ms: i64,
    state: State,
}

impl Record {
    /// This process's own encoding: the archive lives and dies with the hub run.
    fn encode(&self) -> Vec<u8> {
        let (kind, text) = match &self.state {
            State::Done(answer) => (u8::from(answer.error), answer.text.as_str()),
            State::Running | State::Lost => (2, ""),
        };
        let mut out = Vec::with_capacity(33 + self.op.len() + text.len());
        out.extend_from_slice(&self.started_ms.to_le_bytes());
        out.push(kind);
        out.extend_from_slice(&self.op.len().to_le_bytes());
        out.extend_from_slice(self.op.as_bytes());
        out.extend_from_slice(text.as_bytes());
        out
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let (started, rest) = bytes.split_first_chunk::<8>()?;
        let (&kind, rest) = rest.split_first()?;
        let (len, rest) = rest.split_first_chunk::<{ size_of::<usize>() }>()?;
        let (op, text) = rest.split_at_checked(usize::from_le_bytes(*len))?;
        let text = String::from_utf8(text.to_vec()).ok()?;
        let state = match kind {
            0 | 1 => State::Done(Answer {
                text,
                error: kind == 1,
            }),
            2 => State::Lost,
            _ => return None,
        };
        Some(Self {
            op: String::from_utf8(op.to_vec()).ok()?,
            started_ms: i64::from_le_bytes(*started),
            state,
        })
    }
}

enum Job {
    Put {
        ticket: u32,
        digest: [u8; 32],
        record: Record,
    },
    Get {
        ticket: u32,
        digest: [u8; 32],
        reply: oneshot::Sender<Result<Record, String>>,
    },
}

/// The archive's thread: it owns the database and the key, and ends with the registry.
fn serve(jobs: &Receiver<Job>, shared: &Weak<Shared>) {
    let archive = Archive::open();
    for job in jobs {
        match job {
            Job::Put {
                ticket,
                digest,
                record,
            } => {
                let saved = match &archive {
                    Ok(archive) => archive.put(ticket, &digest, &record),
                    Err(why) => Err(why.clone()),
                };
                let Some(shared) = shared.upgrade() else {
                    return;
                };
                shared.saved(ticket, saved);
            }
            Job::Get {
                ticket,
                digest,
                reply,
            } => {
                let _ = reply.send(match &archive {
                    Ok(archive) => archive.get(ticket, &digest),
                    Err(why) => Err(why.clone()),
                });
            }
        }
    }
}

/// Sealed records by ticket. Nothing in it is readable without the key, which never leaves
/// memory; each ticket seals one record, so no nonce repeats.
struct Archive {
    db: Connection,
    seal: LessSafeKey,
}

impl Archive {
    fn open() -> Result<Self, String> {
        let mut key = [0u8; 32];
        SystemRandom::new()
            .fill(&mut key)
            .map_err(|_| "no secure random key for its archive of earlier calls".to_string())?;
        let seal = UnboundKey::new(&CHACHA20_POLY1305, &key)
            .map(LessSafeKey::new)
            .map_err(|_| "its archive of earlier calls has no key".to_string());
        key.fill(0);
        let seal = seal?;
        // An empty name is a private temporary database, deleted when it closes.
        let db = Connection::open("")
            .and_then(|db| {
                db.execute_batch(
                    "PRAGMA journal_mode = MEMORY; PRAGMA synchronous = OFF; \
                     PRAGMA cache_size = -256; \
                     CREATE TABLE call (ticket INTEGER PRIMARY KEY, sealed BLOB NOT NULL);",
                )?;
                Ok(db)
            })
            .map_err(|e| format!("its archive of earlier calls could not open: {e}"))?;
        Ok(Self { db, seal })
    }

    fn put(&self, ticket: u32, digest: &[u8; 32], record: &Record) -> Result<(), String> {
        let mut sealed = record.encode();
        let tag = self
            .seal
            .seal_in_place_separate_tag(nonce(ticket), aad(ticket, digest), &mut sealed)
            .map_err(|_| "an answer could not be sealed".to_string())?;
        sealed.extend_from_slice(tag.as_ref());
        self.db
            .prepare_cached("INSERT INTO call (ticket, sealed) VALUES (?1, ?2)")
            .and_then(|mut insert| insert.execute((ticket, &sealed)))
            .map(drop)
            .map_err(|e| format!("its archive of earlier calls failed: {e}"))
    }

    fn get(&self, ticket: u32, digest: &[u8; 32]) -> Result<Record, String> {
        let mut sealed: Vec<u8> = self
            .db
            .prepare_cached("SELECT sealed FROM call WHERE ticket = ?1")
            .and_then(|mut select| select.query_row([ticket], |row| row.get(0)))
            .map_err(|e| format!("its archive of earlier calls failed: {e}"))?;
        let plain = self
            .seal
            .open_in_place(nonce(ticket), aad(ticket, digest), &mut sealed)
            .map_err(|_| "the archived answer failed its integrity check".to_string())?;
        Record::decode(plain).ok_or_else(|| "the archived answer is malformed".into())
    }
}

fn nonce(ticket: u32) -> Nonce {
    let mut nonce = [0u8; NONCE_LEN];
    if let Some((_, tail)) = nonce.split_last_chunk_mut::<4>() {
        *tail = ticket.to_le_bytes();
    }
    Nonce::assume_unique_for_key(nonce)
}

/// Binds a record to its ticket and to the call it answers.
fn aad(ticket: u32, digest: &[u8; 32]) -> Aad<[u8; 36]> {
    let mut aad = [0u8; 36];
    if let Some((head, tail)) = aad.split_first_chunk_mut::<4>() {
        *head = ticket.to_le_bytes();
        tail.copy_from_slice(digest);
    }
    Aad::from(aad)
}

#[cfg(test)]
mod tests {
    use futures_util::FutureExt as _;

    use super::*;

    fn answer(text: &str, error: bool) -> Answer {
        Answer {
            text: text.into(),
            error,
        }
    }

    async fn new(calls: &Calls, caller: &Caller, id: &str) -> Running {
        match calls.begin(caller, id, "digest").await {
            Begun::New(running) => running,
            Begun::Answered(seen) => panic!("{id} was not run: {:?}", seen.wait(None).await),
        }
    }

    async fn answered(calls: &Calls, caller: &Caller, id: &str) -> Outcome {
        match calls.begin(caller, id, "digest").await {
            Begun::New(_) => panic!("{id} ran twice"),
            Begun::Answered(seen) => seen.wait(Some(Duration::ZERO)).await,
        }
    }

    async fn read_back(calls: &Calls, caller: &Caller, id: &str) -> Option<Outcome> {
        let seen = calls.lookup(caller, id).await.unwrap()?;
        Some(seen.wait(Some(Duration::ZERO)).await)
    }

    /// Fills `caller`'s side past its in-memory room, so older answers are archived.
    async fn archive_past_memory(calls: &Calls, caller: &Caller, prefix: &str) -> usize {
        let total = KEPT * 2 + 3;
        for n in 0..total {
            let running = new(calls, caller, &format!("{prefix}{n}")).await;
            if n == 1 {
                drop(running);
            } else {
                running.finish(answer(&format!("answer {n}"), n.is_multiple_of(3)));
            }
        }
        total
    }

    fn first(n: usize) -> Outcome {
        if n == 1 {
            Outcome::Lost
        } else {
            Outcome::Done(answer(&format!("answer {n}"), n.is_multiple_of(3)))
        }
    }

    #[tokio::test]
    async fn a_call_is_answered_once_and_read_back_by_its_own_side_only() {
        let calls = Calls::default();
        let Begun::New(running) = calls.begin(&Caller::Lead, "c1", "work.open").await else {
            panic!("a new call ID runs");
        };
        let Begun::Answered(again) = calls.begin(&Caller::Lead, "c1", "work.open").await else {
            panic!("the same call ID does not run twice");
        };
        let seen = calls.lookup(&Caller::Lead, "c1").await.unwrap().unwrap();
        assert_eq!(seen.op, "work.open");
        let lane = Caller::Lane("h".into());
        assert!(calls.lookup(&lane, "c1").await.unwrap().is_none());
        assert!(calls.lookup(&Caller::Lead, "c2").await.unwrap().is_none());
        assert_eq!(
            read_back(&calls, &Caller::Lead, "c1").await,
            Some(Outcome::Running)
        );
        let waiting = tokio::spawn(seen.wait(Some(Duration::from_secs(30))));
        running.finish(answer("opened", false));
        assert_eq!(
            waiting.await.unwrap(),
            Outcome::Done(answer("opened", false))
        );
        assert_eq!(
            again.wait(None).await,
            Outcome::Done(answer("opened", false))
        );
        let Begun::New(failing) = calls.begin(&Caller::Lead, "c2", "work.send").await else {
            panic!("another call ID runs");
        };
        failing.finish(answer("no such work session", true));
        assert_eq!(
            read_back(&calls, &Caller::Lead, "c2").await,
            Some(Outcome::Done(answer("no such work session", true))),
            "an error is an answer too"
        );
    }

    #[tokio::test]
    async fn calls_past_the_memory_room_keep_their_exact_answer_and_never_run_again() {
        let calls = Calls::default();
        let lane = Caller::Lane("h".into());
        let total = archive_past_memory(&calls, &Caller::Lead, "f").await;
        {
            let hot = calls.inner.lock();
            assert!(hot.calls.len() <= KEPT, "{}", hot.calls.len());
            assert!(hot.index.len() >= total - KEPT, "older answers archived");
        }
        for n in [0, 1, 2, 3, KEPT, total - 1] {
            let id = format!("f{n}");
            assert_eq!(answered(&calls, &Caller::Lead, &id).await, first(n), "{id}");
            assert_eq!(
                read_back(&calls, &Caller::Lead, &id).await,
                Some(first(n)),
                "{id}"
            );
        }
        let archived = calls.lookup(&Caller::Lead, "f0").await.unwrap().unwrap();
        assert_eq!(archived.op, "digest");
        assert!(
            read_back(&calls, &lane, "f0").await.is_none(),
            "own side only"
        );
        assert!(read_back(&calls, &Caller::Lead, "never").await.is_none());
        new(&calls, &lane, "f0").await.finish(answer("lane", false));
        assert_eq!(
            answered(&calls, &lane, "f0").await,
            Outcome::Done(answer("lane", false))
        );
        assert_eq!(
            answered(&calls, &Caller::Lead, "f0").await,
            first(0),
            "a lane's call ID never answers for Cataly's"
        );
    }

    #[tokio::test]
    async fn a_large_answer_moves_to_the_archive_and_reads_back_whole() {
        let calls = Calls::default();
        let big = "x".repeat(KEPT_BYTES);
        new(&calls, &Caller::Lead, "big")
            .await
            .finish(answer(&big, false));
        new(&calls, &Caller::Lead, "next")
            .await
            .finish(answer("ok", false));
        assert_eq!(
            calls.inner.lock().index.len(),
            1,
            "over the byte budget, the large answer is archived"
        );
        assert_eq!(
            answered(&calls, &Caller::Lead, "big").await,
            Outcome::Done(answer(&big, false))
        );
    }

    #[tokio::test]
    async fn a_side_with_every_call_running_refuses_new_ones_and_keeps_the_other_side_open() {
        let calls = Calls::default();
        let lane = Caller::Lane("h".into());
        let mut running = Vec::new();
        for n in 0..RUNNING {
            running.push(new(&calls, &lane, &format!("r{n}")).await);
        }
        let Begun::Answered(refused) = calls.begin(&lane, "more", "report").await else {
            panic!("a call beyond every running one is refused");
        };
        let Outcome::Done(Answer { text, error: true }) = refused.wait(None).await else {
            panic!("a refusal is an error");
        };
        assert!(
            text.contains("more") && text.contains("still running"),
            "{text}"
        );
        for n in 0..RUNNING {
            assert_eq!(
                read_back(&calls, &lane, &format!("r{n}")).await,
                Some(Outcome::Running),
                "no running call is dropped"
            );
        }
        new(&calls, &Caller::Lead, "answer")
            .await
            .finish(answer("posted", false));
        assert_eq!(answered(&calls, &lane, "r0").await, Outcome::Running);
        running.remove(0).finish(answer("reported", false));
        new(&calls, &lane, "more").await.finish(answer("ok", false));
        assert_eq!(
            answered(&calls, &lane, "r0").await,
            Outcome::Done(answer("reported", false))
        );
    }

    #[tokio::test]
    async fn a_side_whose_archive_is_full_refuses_new_calls_and_still_reads_back_old_ones() {
        let calls = Calls::default();
        let lane = Caller::Lane("h".into());
        calls.inner.lock().lanes.archived = ARCHIVED;
        for n in 0..KEPT {
            new(&calls, &lane, &format!("l{n}"))
                .await
                .finish(answer("ok", false));
        }
        let Begun::Answered(refused) = calls.begin(&lane, "more", "report").await else {
            panic!("a side with no room left refuses");
        };
        let Outcome::Done(Answer { text, error: true }) = refused.wait(None).await else {
            panic!("a refusal is an error");
        };
        assert!(text.contains("full"), "{text}");
        assert_eq!(
            answered(&calls, &lane, "l0").await,
            Outcome::Done(answer("ok", false)),
            "kept answers stay readable"
        );
        new(&calls, &Caller::Lead, "answer")
            .await
            .finish(answer("posted", false));
    }

    #[tokio::test]
    async fn simultaneous_repeats_run_a_call_once() {
        let calls = Calls::default();
        archive_past_memory(&calls, &Caller::Lead, "f").await;
        for (id, runs) in [("f0", 0), ("fresh", 1)] {
            let (a, b) = tokio::join!(
                calls.begin(&Caller::Lead, id, "digest"),
                calls.begin(&Caller::Lead, id, "digest")
            );
            let new = [&a, &b]
                .iter()
                .filter(|b| matches!(b, Begun::New(_)))
                .count();
            assert_eq!(new, runs, "{id}");
        }
    }

    #[tokio::test]
    async fn a_repeat_dropped_while_reading_or_an_unreadable_archive_never_runs_again() {
        let calls = Calls::default();
        archive_past_memory(&calls, &Caller::Lead, "f").await;
        drop(calls.begin(&Caller::Lead, "f0", "digest").now_or_never());
        assert_eq!(answered(&calls, &Caller::Lead, "f0").await, first(0));
        let (stopped, _) = mpsc::sync_channel(1);
        calls.inner.lock().archive = Some(Ok(stopped));
        let Outcome::Done(Answer { text, error: true }) =
            answered(&calls, &Caller::Lead, "f0").await
        else {
            panic!("an unreadable answer is an error");
        };
        assert!(text.contains("not run again"), "{text}");
        assert!(calls.lookup(&Caller::Lead, "f0").await.is_err());
    }

    #[test]
    fn the_archive_seals_each_answer_to_its_call() {
        let archive = Archive::open().unwrap();
        let record = Record {
            op: "secret.show".into(),
            started_ms: 7,
            state: State::Done(answer("plain secret", false)),
        };
        let key = digest(&Caller::Lead, "c1");
        archive.put(0, &key, &record).unwrap();
        assert_eq!(archive.get(0, &key), Ok(record));
        let stored: Vec<u8> = archive
            .db
            .query_row("SELECT sealed FROM call", [], |row| row.get(0))
            .unwrap();
        assert!(!stored.windows(12).any(|w| w == b"plain secret"));
        assert!(
            archive
                .get(0, &digest(&Caller::Lane(String::new()), "c1"))
                .is_err()
        );
        archive
            .db
            .execute("UPDATE call SET sealed = sealed || x'00'", [])
            .unwrap();
        assert!(
            archive.get(0, &key).is_err(),
            "a changed record fails closed"
        );
        assert_ne!(
            digest(&Caller::Lane("a".into()), "bc"),
            digest(&Caller::Lane("ab".into()), "c")
        );
    }
}
