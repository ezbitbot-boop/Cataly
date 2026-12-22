//! The one bounded subprocess runner (DESIGN 6.2, 9.4; WS req. 59-60): argument vector only, no shell,
//! stdin closed, empty environment plus a short pass-through list, a time limit, an output cap, and
//! platform-specific termination. Unix signals only its own unreaped child; Windows bounds the
//! owned process tree with a Job Object.

use std::ffi::OsStr;
use std::fmt;
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ring::digest;
use tokio::io::{AsyncRead, AsyncReadExt};
#[cfg(unix)]
use tokio::process::Child;
use tokio::process::{ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until, timeout};

#[cfg(windows)]
type Child = Box<dyn process_wrap::tokio::ChildWrapper>;

use super::ErrorClass;
use super::fs::{FsError, create_private};

/// Environment variables a child inherits from the hub; everything else starts empty.
#[cfg(unix)]
pub(crate) const PASS_ENV: [&str; 8] = [
    "PATH", "HOME", "USER", "LOGNAME", "LANG", "LC_ALL", "TMPDIR", "TZ",
];
/// The Windows equivalents are needed by, e.g., Bun and OpenSSH for their user state and temp files.
#[cfg(windows)]
pub(crate) const PASS_ENV: [&str; 18] = [
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "LANG",
    "LC_ALL",
    "TMPDIR",
    "TZ",
    "SystemRoot",
    "SystemDrive",
    "USERPROFILE",
    "HOMEDRIVE",
    "HOMEPATH",
    "APPDATA",
    "LOCALAPPDATA",
    "TEMP",
    "TMP",
    "USERNAME",
];
/// How long a child's pipes may stay open after it exited (a detached grandchild may hold them).
const PIPE_DRAIN: Duration = Duration::from_secs(2);
/// Grace between TERM and KILL.
pub(crate) const KILL_GRACE: Duration = Duration::from_secs(5);

/// Where the child's output goes.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Output<'a> {
    /// Kept in memory, up to the cap per stream.
    Capture,
    /// Written to new owner-only files; `stderr: None` merges stderr into the stdout file.
    Files {
        stdout: &'a Path,
        stderr: Option<&'a Path>,
    },
}

/// One bounded command.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Spec<'a> {
    pub(crate) argv: &'a [String],
    pub(crate) cwd: Option<&'a Path>,
    pub(crate) env: &'a [(&'a str, &'a str)],
    pub(crate) timeout: Duration,
    pub(crate) kill_grace: Duration,
    /// Byte cap per output (per file, or per captured stream).
    pub(crate) output_cap: u64,
    pub(crate) output: Output<'a>,
}

/// How the child ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Exit {
    Code(i32),
    Signal(i32),
    /// The child could not be reaped after KILL.
    Unknown,
}

/// The result of a finished command. The flags are independent facts about one run.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug)]
pub(crate) struct Finished {
    pub(crate) exit: Exit,
    pub(crate) timed_out: bool,
    pub(crate) cancelled: bool,
    /// Captured stdout (capture mode only), at most the cap.
    pub(crate) stdout: Vec<u8>,
    /// Captured stderr (capture mode only), at most the cap.
    pub(crate) stderr: Vec<u8>,
    /// Bytes the child wrote to stdout (merged mode: both streams), including any beyond the cap.
    pub(crate) stdout_bytes: u64,
    /// SHA-256 of exactly the stdout bytes, absent when stdout went over the cap.
    pub(crate) stdout_sha256: Option<[u8; 32]>,
    /// Some output went over the cap and was dropped.
    pub(crate) truncated: bool,
    /// The child exited but something it left behind kept its output open.
    pub(crate) pipes_held: bool,
}

impl Finished {
    pub(crate) fn success(&self) -> bool {
        self.exit == Exit::Code(0) && !self.timed_out && !self.cancelled
    }
}

/// A command could not be started.
#[derive(Debug)]
pub(crate) enum CommandError {
    EmptyArgv,
    Output(FsError),
    Spawn {
        program: String,
        source: std::io::Error,
    },
}

impl CommandError {
    pub(crate) fn class(&self) -> ErrorClass {
        match self {
            Self::EmptyArgv | Self::Spawn { .. } => ErrorClass::Rejected,
            Self::Output(e) => e.class(),
        }
    }
}

impl fmt::Display for CommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyArgv => f.write_str("empty argument vector"),
            Self::Output(e) => write!(f, "output file: {e}"),
            Self::Spawn { program, source } => write!(f, "cannot start {program}: {source}"),
        }
    }
}

impl std::error::Error for CommandError {}

/// A started child with its output readers.
pub(crate) struct Running {
    child: Child,
    pid: Option<u32>,
    deadline: Instant,
    kill_grace: Duration,
    stdout: tokio::task::JoinHandle<Sink>,
    stderr: tokio::task::JoinHandle<Sink>,
}

/// Starts the command. The caller may record [`Running::pid`] before awaiting [`Running::wait`].
pub(crate) fn spawn(spec: &Spec<'_>) -> Result<Running, CommandError> {
    let (out_sink, err_sink) = sinks(spec)?;
    let (mut cmd, program) = command(spec.argv, spec.cwd, spec.env)?;
    cmd.stdin(Stdio::null());
    let Spawned {
        child,
        stdout,
        stderr,
        ..
    } = spawn_child(cmd, program)?;
    let pid = child.id();
    Ok(Running {
        pid,
        deadline: Instant::now() + spec.timeout,
        kill_grace: spec.kill_grace,
        stdout: crate::sys::spawn(pump(stdout, out_sink)),
        stderr: crate::sys::spawn(pump(stderr, err_sink)),
        child,
    })
}

/// The one place a child command is built: argument vector, empty environment plus the pass-through
/// list and the caller's variables, stdout and stderr piped, killed when dropped.
fn command<'a>(
    argv: &'a [String],
    cwd: Option<&Path>,
    env: &[(&str, &str)],
) -> Result<(Command, &'a str), CommandError> {
    let (program, rest) = argv.split_first().ok_or(CommandError::EmptyArgv)?;
    let mut cmd = Command::new(program);
    cmd.args(rest)
        .env_clear()
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    for key in PASS_ENV {
        if let Some(value) = std::env::var_os(key) {
            cmd.env(key, value);
        }
    }
    for (key, value) in env {
        cmd.env(key, OsStr::new(value));
    }
    if let Some(cwd) = cwd {
        cmd.current_dir(cwd);
    }
    Ok((cmd, program))
}

struct Spawned {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: Option<ChildStdout>,
    stderr: Option<ChildStderr>,
}

#[cfg(unix)]
fn spawn_child(mut cmd: Command, program: &str) -> Result<Spawned, CommandError> {
    let mut child = cmd.spawn().map_err(|source| CommandError::Spawn {
        program: program.to_string(),
        source,
    })?;
    Ok(Spawned {
        stdin: child.stdin.take(),
        stdout: child.stdout.take(),
        stderr: child.stderr.take(),
        child,
    })
}

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

#[cfg(windows)]
fn spawn_job(cmd: Command, program: &str, flags: u32) -> Result<Child, CommandError> {
    use process_wrap::tokio::{CommandWrap, CreationFlags, JobObject, KillOnDrop};

    // The wrapper creates the child suspended, assigns it by handle to a fresh job, then
    // resumes it. A child cannot create descendants before it belongs to the job.
    CommandWrap::from(cmd)
        .wrap(CreationFlags(flags))
        .wrap(KillOnDrop)
        .wrap(JobObject)
        .spawn()
        .map_err(|source| CommandError::Spawn {
            program: program.to_string(),
            source,
        })
}

#[cfg(windows)]
fn spawn_child(cmd: Command, program: &str) -> Result<Spawned, CommandError> {
    let mut child = spawn_job(cmd, program, CREATE_NO_WINDOW)?;
    Ok(Spawned {
        stdin: child.stdin().take(),
        stdout: child.stdout().take(),
        stderr: child.stderr().take(),
        child,
    })
}

/// Run a native `ChatGPT` login. The CLI opens the browser and receives its own callback.
#[cfg(windows)]
pub(crate) async fn browser_login(mut cmd: Command) -> Result<(), String> {
    use process_wrap::tokio::{CommandWrap, CreationFlags, JobObject};

    // A browser that the CLI launched can outlive sign-in. Wait for the CLI alone and
    // terminate its job only on cancellation, timeout or a failed wait, not on job close.
    struct Login {
        child: Child,
        finished: bool,
    }

    impl Drop for Login {
        fn drop(&mut self) {
            if !self.finished {
                let _ = self.child.start_kill();
            }
        }
    }

    cmd.stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let child = CommandWrap::from(cmd)
        .wrap(CreationFlags(CREATE_NO_WINDOW))
        .wrap(JobObject)
        .spawn()
        .map_err(|_| "Could not start ChatGPT sign-in.")?;
    let mut login = Login {
        child,
        finished: false,
    };
    // Keep the optional manual callback prompt pending instead of sending EOF on wait.
    let _input = login.child.stdin().take();
    let status = timeout(Duration::from_mins(5), login.child.inner_mut().wait())
        .await
        .map_err(|_| "ChatGPT sign-in timed out. Try signing in again.")?
        .map_err(|_| "Could not check whether ChatGPT sign-in finished.")?;
    login.finished = true;
    if !status.success() {
        return Err("ChatGPT sign-in was cancelled or failed. Try signing in again.".into());
    }
    Ok(())
}

/// Windows' equivalent of `env KEY=VALUE ... omp.exe ...` in a Tern block. Inherit the
/// terminal and its environment, overriding the hub's pins without invoking a command shell.
/// Keep the job alive until OMP exits, not until the last helper it started exits.
#[cfg(windows)]
pub(crate) fn run_in_terminal(
    mut args: impl Iterator<Item = std::ffi::OsString>,
) -> Result<ExitStatus, String> {
    let mut env = Vec::new();
    for arg in args.by_ref() {
        if arg == "--" {
            break;
        }
        let (key, value) = arg
            .to_str()
            .and_then(|s| s.split_once('='))
            .ok_or("invalid Tern environment assignment")?;
        env.push((key.to_string(), value.to_string()));
    }
    let exe = args.next().ok_or("missing Tern session executable")?;
    let program = exe.to_str().ok_or("invalid Tern session executable")?;
    let mut cmd = Command::new(program);
    cmd.args(args).envs(env).env(
        "CATALY_BRIDGE_EXE",
        std::env::current_exe().map_err(|e| e.to_string())?,
    );
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?
        .block_on(async {
            let mut child = spawn_job(cmd, program, 0).map_err(|e| e.to_string())?;
            child.inner_mut().wait().await.map_err(|e| e.to_string())
        })
}

/// Spawns and waits in one call, with no cancellation.
pub(crate) async fn run(spec: &Spec<'_>) -> Result<Finished, CommandError> {
    Ok(spawn(spec)?.wait(None).await)
}

/// A child the caller talks to over its stdin and stdout (OMP in rpc-ui mode). Its stderr goes to an
/// owner-only file capped at `stderr_cap` bytes, or is discarded.
pub(crate) struct Attached {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: Option<ChildStdout>,
    stderr: tokio::task::JoinHandle<Sink>,
    #[cfg(windows)]
    job: Arc<process_wrap::tokio::JobObjectHandle>,
}

/// A worker channel's right to signal an attached Unix child through its single owner.
/// Once the owner reaps the child (or drops), every signal request fails without touching a PID.
#[cfg(unix)]
#[derive(Clone)]
pub(crate) struct SignalHandle(
    tokio::sync::mpsc::Sender<(
        rustix::process::Signal,
        tokio::sync::oneshot::Sender<Result<(), String>>,
    )>,
);

#[cfg(unix)]
pub(crate) struct SignalReceiver(
    tokio::sync::mpsc::Receiver<(
        rustix::process::Signal,
        tokio::sync::oneshot::Sender<Result<(), String>>,
    )>,
);

#[cfg(unix)]
pub(crate) fn signal_channel() -> (SignalHandle, SignalReceiver) {
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    (SignalHandle(tx), SignalReceiver(rx))
}

#[cfg(unix)]
impl SignalHandle {
    pub(crate) async fn send(&self, signal: rustix::process::Signal) -> Result<(), String> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.0
            .send((signal, tx))
            .await
            .map_err(|_| "no child of this hub on that channel".to_string())?;
        self.answer(rx).await
    }

    /// The owner's answer to a queued request. One queued while the owner drops its receiver is
    /// neither read nor dropped while a handle lives, so the closed queue ends the wait too; an
    /// answer the owner gave came before that.
    async fn answer(
        &self,
        mut rx: tokio::sync::oneshot::Receiver<Result<(), String>>,
    ) -> Result<(), String> {
        let answer = tokio::select! {
            biased;
            answer = &mut rx => answer.ok(),
            () = self.0.closed() => rx.try_recv().ok(),
        };
        answer.unwrap_or_else(|| Err("no child of this hub on that channel".into()))
    }
}

#[cfg(unix)]
impl SignalReceiver {
    async fn next(
        &mut self,
    ) -> (
        rustix::process::Signal,
        tokio::sync::oneshot::Sender<Result<(), String>>,
    ) {
        match self.0.recv().await {
            Some(request) => request,
            None => std::future::pending().await,
        }
    }
}

/// A worker channel's right to terminate a Windows job while its attached child is owned.
/// It never keeps a job running when the owner (including a close future) is dropped.
#[cfg(windows)]
#[derive(Clone)]
pub(crate) struct KillHandle(std::sync::Weak<process_wrap::tokio::JobObjectHandle>);

#[cfg(windows)]
impl KillHandle {
    pub(crate) fn start_kill(&self) -> std::io::Result<()> {
        let job = self
            .0
            .upgrade()
            .ok_or_else(|| std::io::Error::other("the owning command has closed"))?;
        job.terminate(1)
    }
}

/// Starts an attached child. An existing `stderr_file` is replaced.
pub(crate) fn attach(
    argv: &[String],
    cwd: Option<&Path>,
    env: &[(&str, &str)],
    stderr_file: Option<&Path>,
    stderr_cap: u64,
) -> Result<Attached, CommandError> {
    let file = match stderr_file {
        Some(path) => {
            let _ = std::fs::remove_file(path);
            Some(create_private(path).map_err(CommandError::Output)?)
        }
        None => None,
    };
    let sink = Sink {
        file,
        buffer: Vec::new(),
        capture: false,
        hash: None,
        cap: stderr_cap,
        seen: Arc::default(),
        write_failed: false,
    };
    let (mut cmd, program) = command(argv, cwd, env)?;
    cmd.stdin(Stdio::piped());
    let Spawned {
        child,
        stdin,
        stdout,
        stderr,
    } = spawn_child(cmd, program)?;
    #[cfg(windows)]
    let job = {
        use process_wrap::tokio::JobObjectChild;

        let wrapped = child.as_ref() as &dyn std::any::Any;
        let wrapped =
            wrapped
                .downcast_ref::<JobObjectChild>()
                .ok_or_else(|| CommandError::Spawn {
                    program: program.to_string(),
                    source: std::io::Error::other("Windows child wrapper did not return its job"),
                })?;
        Arc::new(wrapped.job_handle().clone())
    };
    Ok(Attached {
        stdin,
        stdout,
        stderr: crate::sys::spawn(pump(stderr, sink)),
        child,
        #[cfg(windows)]
        job,
    })
}

/// Which step ended an attached child (DESIGN 4.2: end of input, then termination).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// It exited within the wait after its input closed.
    Input,
    /// It needed TERM.
    #[cfg(unix)]
    Term,
    /// It needed KILL, or could not be reaped.
    Kill,
}

impl Attached {
    pub(crate) fn take_stdin(&mut self) -> Option<ChildStdin> {
        self.stdin.take()
    }

    pub(crate) fn take_stdout(&mut self) -> Option<ChildStdout> {
        self.stdout.take()
    }

    /// The child's PID while it has not been reaped.
    pub(crate) fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    /// The same owned job can be terminated while this attachment is performing a graceful close.
    #[cfg(windows)]
    pub(crate) fn kill_handle(&self) -> KillHandle {
        KillHandle(Arc::downgrade(&self.job))
    }

    /// The ephemeral RPC probe is testing the OMP process, not its helpers. The Windows
    /// job wrapper waits for *all* descendants and can otherwise time out despite OMP
    /// exiting cleanly. Record the leader's exit before terminating any leftover helpers,
    /// and still require the whole job to be reaped. Other attached commands wait as usual.
    #[cfg(windows)]
    pub(crate) async fn close_probe(mut self, wait: Duration, grace: Duration) -> (Exit, Step) {
        drop(self.stdin.take());
        drop(self.stdout.take());
        let exited = matches!(
            timeout(wait, self.child.inner_mut().wait()).await,
            Ok(Ok(_))
        );
        let (exit, step) = self.close(Duration::ZERO, grace).await;
        if exited && exit != Exit::Unknown {
            (exit, Step::Input)
        } else {
            (exit, step)
        }
    }

    /// Closes stdin (the child's signal to finish), waits up to `wait`, then terminates it.
    /// Unix uses TERM then KILL after `grace`; Windows kills the owned job and waits up to `grace`.
    /// The caller keeps reading stdout meanwhile, so a full pipe cannot block the exit.
    pub(crate) async fn close(mut self, wait: Duration, grace: Duration) -> (Exit, Step) {
        drop(self.stdin.take());
        drop(self.stdout.take());
        let (status, step) = match timeout(wait, self.child.wait()).await {
            Ok(Ok(status)) => (Some(status), Step::Input),
            _ => terminate(&mut self.child, grace).await,
        };
        let mut held = false;
        let _ = join_sink(&mut self.stderr, Instant::now() + PIPE_DRAIN, &mut held).await;
        (status.map_or(Exit::Unknown, exit_of), step)
    }

    /// Supervises the child until `closing` finishes, then closes and reaps it like [`Self::close`],
    /// serialising external signals with `wait` in this single owner and revoking signal authority
    /// before draining pipes. Also returns the deadline stderr had, counted from the reap, for the
    /// caller to drain the stdout it took by.
    #[cfg(unix)]
    pub(crate) async fn close_with_signals(
        self,
        wait: Duration,
        grace: Duration,
        signals: SignalReceiver,
        closing: impl Future<Output = ()>,
    ) -> (Exit, Step, Instant) {
        self.close_with_signals_observed(wait, grace, signals, closing, |_, _| {})
            .await
    }

    #[cfg(unix)]
    async fn close_with_signals_observed(
        mut self,
        wait: Duration,
        grace: Duration,
        mut signals: SignalReceiver,
        closing: impl Future<Output = ()>,
        mut on_signal: impl FnMut(Option<u32>, rustix::process::Signal),
    ) -> (Exit, Step, Instant) {
        let mut step = Step::Input;
        let mut killed = false;
        let mut reaped = None;
        {
            let mut closing = std::pin::pin!(closing);
            loop {
                tokio::select! {
                    biased;
                    status = self.child.wait() => {
                        reaped = Some(status.ok());
                        break;
                    }
                    () = &mut closing => break,
                    (signal, reply) = signals.next() => {
                        let result = signal_unreaped(&self.child, signal, &mut on_signal);
                        let ok = result.is_ok();
                        let _ = reply.send(result);
                        if ok && signal == rustix::process::Signal::KILL {
                            step = Step::Kill;
                            killed = true;
                            break;
                        }
                        if ok && signal == rustix::process::Signal::TERM {
                            step = Step::Term;
                        }
                    }
                }
            }
        }
        drop(self.stdin.take());
        drop(self.stdout.take());
        let (status, step) = if let Some(status) = reaped {
            (status, step)
        } else {
            reaped_with_signals(
                &mut self.child,
                wait,
                grace,
                step,
                killed,
                &mut signals,
                &mut on_signal,
            )
            .await
        };
        drop(signals);
        let drain_until = Instant::now() + PIPE_DRAIN;
        let mut held = false;
        let _ = join_sink(&mut self.stderr, drain_until, &mut held).await;
        (status.map_or(Exit::Unknown, exit_of), step, drain_until)
    }
}

enum Ended {
    Exited(Option<ExitStatus>),
    TimedOut,
    Cancelled,
}

impl Running {
    pub(crate) fn pid(&self) -> Option<u32> {
        self.pid
    }

    /// Waits for the child; on the time limit or cancellation terminates it.
    pub(crate) async fn wait(mut self, cancel: Option<watch::Receiver<bool>>) -> Finished {
        let ended = tokio::select! {
            status = self.child.wait() => Ended::Exited(status.ok()),
            () = sleep_until(self.deadline) => Ended::TimedOut,
            () = cancelled(cancel) => Ended::Cancelled,
        };
        let (status, timed_out, was_cancelled) = match ended {
            Ended::Exited(status) => (status, false, false),
            Ended::TimedOut => (
                terminate(&mut self.child, self.kill_grace).await.0,
                true,
                false,
            ),
            Ended::Cancelled => (
                terminate(&mut self.child, self.kill_grace).await.0,
                false,
                true,
            ),
        };
        let exit = status.map_or(Exit::Unknown, exit_of);
        let drain_until = Instant::now() + PIPE_DRAIN;
        let mut pipes_held = false;
        let mut out = join_sink(&mut self.stdout, drain_until, &mut pipes_held).await;
        let err = join_sink(&mut self.stderr, drain_until, &mut pipes_held).await;
        let truncated = out.over_cap() || err.over_cap();
        let stdout_sha256 = if out.over_cap() {
            None
        } else {
            out.hash.take().map(finish_hash)
        };
        Finished {
            exit,
            timed_out,
            cancelled: was_cancelled,
            stdout: std::mem::take(&mut out.buffer),
            stderr: err.buffer,
            stdout_bytes: out.seen.load(Ordering::Relaxed),
            stdout_sha256,
            truncated,
            pipes_held,
        }
    }
}

async fn cancelled(cancel: Option<watch::Receiver<bool>>) {
    let Some(mut rx) = cancel else {
        return std::future::pending().await;
    };
    loop {
        if *rx.borrow_and_update() {
            return;
        }
        if rx.changed().await.is_err() {
            return std::future::pending().await;
        }
    }
}

#[cfg(unix)]
async fn reaped_with_signals(
    child: &mut Child,
    wait: Duration,
    grace: Duration,
    mut step: Step,
    mut killed: bool,
    signals: &mut SignalReceiver,
    on_signal: &mut impl FnMut(Option<u32>, rustix::process::Signal),
) -> (Option<ExitStatus>, Step) {
    if !killed {
        let deadline = Instant::now() + wait;
        let status = loop {
            tokio::select! {
                biased;
                status = child.wait() => break Some(status.ok()),
                () = sleep_until(deadline) => break None,
                (signal, reply) = signals.next() => {
                    let result = signal_unreaped(child, signal, on_signal);
                    let ok = result.is_ok();
                    let _ = reply.send(result);
                    if ok && signal == rustix::process::Signal::KILL {
                        killed = true;
                        break None;
                    }
                    if ok && signal == rustix::process::Signal::TERM {
                        step = Step::Term;
                    }
                }
            }
        };
        if let Some(status) = status {
            return (status, step);
        }
    }
    if !killed {
        let _ = signal_unreaped(child, rustix::process::Signal::TERM, on_signal);
        let deadline = Instant::now() + grace;
        let status = loop {
            tokio::select! {
                biased;
                status = child.wait() => break Some(status.ok()),
                () = sleep_until(deadline) => break None,
                (signal, reply) = signals.next() => {
                    let result = signal_unreaped(child, signal, on_signal);
                    let ok = result.is_ok();
                    let _ = reply.send(result);
                    if ok && signal == rustix::process::Signal::KILL {
                        killed = true;
                        break None;
                    }
                }
            }
        };
        if let Some(status) = status {
            return (status, Step::Term);
        }
    }
    if !killed {
        let _ = signal_unreaped(child, rustix::process::Signal::KILL, on_signal);
    }
    let deadline = Instant::now() + grace;
    let status = loop {
        tokio::select! {
            biased;
            status = child.wait() => break status.ok(),
            () = sleep_until(deadline) => break None,
            (signal, reply) = signals.next() => {
                let _ = reply.send(signal_unreaped(child, signal, on_signal));
            }
        }
    };
    (status, Step::Kill)
}

#[cfg(unix)]
fn signal_unreaped(
    child: &Child,
    signal: rustix::process::Signal,
    on_signal: &mut impl FnMut(Option<u32>, rustix::process::Signal),
) -> Result<(), String> {
    let raw = child.id().ok_or("no child of this hub on that channel")?;
    let pid = i32::try_from(raw)
        .ok()
        .and_then(rustix::process::Pid::from_raw)
        .ok_or("bad child PID")?;
    on_signal(child.id(), signal);
    rustix::process::kill_process(pid, signal).map_err(|e| e.to_string())
}

#[cfg(unix)]
async fn terminate(child: &mut Child, grace: Duration) -> (Option<ExitStatus>, Step) {
    // `id()` is `None` once the child was reaped, so a reused PID is never signalled.
    if let Some(pid) = child
        .id()
        .and_then(|p| i32::try_from(p).ok())
        .and_then(rustix::process::Pid::from_raw)
    {
        let _ = rustix::process::kill_process(pid, rustix::process::Signal::TERM);
    }
    if let Ok(Ok(status)) = timeout(grace, child.wait()).await {
        return (Some(status), Step::Term);
    }
    let _ = child.start_kill();
    (
        timeout(grace, child.wait()).await.ok().and_then(Result::ok),
        Step::Kill,
    )
}

#[cfg(windows)]
async fn terminate(child: &mut Child, grace: Duration) -> (Option<ExitStatus>, Step) {
    // Windows has no per-process TERM. Kill the owned job, not a PID or a console group.
    let _ = child.start_kill();
    (
        timeout(grace, child.wait()).await.ok().and_then(Result::ok),
        Step::Kill,
    )
}

#[cfg(unix)]
fn exit_of(status: ExitStatus) -> Exit {
    use std::os::unix::process::ExitStatusExt;
    match (status.code(), status.signal()) {
        (Some(code), _) => Exit::Code(code),
        (None, Some(signal)) => Exit::Signal(signal),
        (None, None) => Exit::Unknown,
    }
}

#[cfg(windows)]
fn exit_of(status: ExitStatus) -> Exit {
    status.code().map_or(Exit::Unknown, Exit::Code)
}

#[cfg(test)]
#[cfg(windows)]
#[path = "command_windows_tests.rs"]
mod windows_tests;

async fn join_sink(
    handle: &mut tokio::task::JoinHandle<Sink>,
    until: Instant,
    held: &mut bool,
) -> Sink {
    match tokio::time::timeout_at(until, &mut *handle).await {
        Ok(Ok(sink)) => sink,
        Ok(Err(_)) => Sink::empty(),
        Err(_) => {
            handle.abort();
            *held = true;
            Sink::empty()
        }
    }
}

fn finish_hash(ctx: digest::Context) -> [u8; 32] {
    let mut out = [0u8; 32];
    out.copy_from_slice(ctx.finish().as_ref());
    out
}

struct Sink {
    file: Option<File>,
    buffer: Vec<u8>,
    capture: bool,
    hash: Option<digest::Context>,
    cap: u64,
    /// Total bytes seen at this destination; merged streams reserve from the same cap.
    seen: Arc<AtomicU64>,
    write_failed: bool,
}

impl Sink {
    fn empty() -> Self {
        Self {
            file: None,
            buffer: Vec::new(),
            capture: false,
            hash: None,
            cap: 0,
            seen: Arc::default(),
            write_failed: false,
        }
    }

    fn over_cap(&self) -> bool {
        self.write_failed || self.seen.load(Ordering::Relaxed) > self.cap
    }

    fn take(&mut self, chunk: &[u8]) {
        let len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
        let before = self.seen.fetch_add(len, Ordering::Relaxed);
        let room = self.cap.saturating_sub(before);
        let keep = usize::try_from(room.min(len)).unwrap_or(0);
        let Some(kept) = chunk.get(..keep) else {
            return;
        };
        if kept.is_empty() {
            return;
        }
        if let Some(hash) = self.hash.as_mut() {
            hash.update(kept);
        }
        if self.capture {
            self.buffer.extend_from_slice(kept);
        }
        if let Some(file) = self.file.as_mut()
            && file.write_all(kept).is_err()
        {
            self.write_failed = true;
            self.file = None;
        }
    }
}

fn sinks(spec: &Spec<'_>) -> Result<(Sink, Sink), CommandError> {
    let make = |file: Option<File>, capture: bool, hash: bool, seen: Arc<AtomicU64>| Sink {
        file,
        buffer: Vec::new(),
        capture,
        hash: hash.then(|| digest::Context::new(&digest::SHA256)),
        cap: spec.output_cap,
        seen,
        write_failed: false,
    };
    match spec.output {
        Output::Capture => Ok((
            make(None, true, true, Arc::default()),
            make(None, true, false, Arc::default()),
        )),
        Output::Files {
            stdout,
            stderr: None,
        } => {
            let file = create_private(stdout).map_err(CommandError::Output)?;
            let second = file.try_clone().map_err(|source| {
                CommandError::Output(FsError::Io {
                    path: PathBuf::from(stdout),
                    source,
                })
            })?;
            let counter = Arc::<AtomicU64>::default();
            Ok((
                make(Some(file), false, true, Arc::clone(&counter)),
                make(Some(second), false, false, counter),
            ))
        }
        Output::Files {
            stdout,
            stderr: Some(stderr),
        } => Ok((
            make(
                Some(create_private(stdout).map_err(CommandError::Output)?),
                false,
                true,
                Arc::default(),
            ),
            make(
                Some(create_private(stderr).map_err(CommandError::Output)?),
                false,
                false,
                Arc::default(),
            ),
        )),
    }
}

async fn pump<R: AsyncRead + Unpin>(reader: Option<R>, mut sink: Sink) -> Sink {
    let Some(mut reader) = reader else {
        return sink;
    };
    let mut buf = [0u8; 8192];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if let Some(chunk) = buf.get(..n) {
                    sink.take(chunk);
                }
            }
        }
    }
    if let Some(file) = sink.file.as_mut()
        && file.flush().and_then(|()| file.sync_data()).is_err()
    {
        sink.write_failed = true;
    }
    sink
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use std::sync::Mutex;

    use rustix::process::Signal;

    use super::*;
    use crate::sys::fs::tests::scratch;

    fn argv(words: &[&str]) -> Vec<String> {
        words.iter().map(|w| (*w).to_string()).collect()
    }

    fn spec(argv: &[String], timeout: Duration) -> Spec<'_> {
        Spec {
            argv,
            cwd: None,
            env: &[],
            timeout,
            kill_grace: Duration::from_millis(500),
            output_cap: 1024,
            output: Output::Capture,
        }
    }

    #[tokio::test]
    async fn captures_output_and_exit_code() {
        let a = argv(&["sh", "-c", "printf hello; printf oops >&2; exit 3"]);
        let done = run(&spec(&a, Duration::from_secs(10))).await.unwrap();
        assert_eq!(done.exit, Exit::Code(3));
        assert_eq!(done.stdout, b"hello");
        assert_eq!(done.stderr, b"oops");
        assert!(!done.timed_out && !done.truncated);
        let expected = digest::digest(&digest::SHA256, b"hello");
        assert_eq!(done.stdout_sha256.unwrap().as_slice(), expected.as_ref());
    }

    #[tokio::test]
    async fn environment_starts_empty() {
        let a = argv(&["sh", "-c", "printf %s \"${CATALY_SECRET_TEST:-unset}:$X\""]);
        let mut s = spec(&a, Duration::from_secs(10));
        s.env = &[("X", "y")];
        // The parent's variable must not reach the child.
        let done = run(&s).await.unwrap();
        assert_eq!(done.stdout, b"unset:y");
    }

    #[tokio::test]
    async fn timeout_sends_term() {
        let a = argv(&["sleep", "30"]);
        let start = std::time::Instant::now();
        let done = run(&spec(&a, Duration::from_millis(200))).await.unwrap();
        assert!(done.timed_out);
        assert_eq!(done.exit, Exit::Signal(15));
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn term_ignored_then_kill() {
        let a = argv(&["sh", "-c", "trap '' TERM; while :; do sleep 0.05; done"]);
        let start = std::time::Instant::now();
        let done = run(&spec(&a, Duration::from_millis(200))).await.unwrap();
        assert!(done.timed_out);
        assert_eq!(done.exit, Exit::Signal(9));
        assert!(
            start.elapsed() >= Duration::from_millis(650),
            "KILL only after the grace"
        );
    }

    #[tokio::test]
    async fn cancellation_stops_the_child() {
        let a = argv(&["sleep", "30"]);
        let (tx, rx) = watch::channel(false);
        let running = spawn(&spec(&a, Duration::from_secs(30))).unwrap();
        assert!(running.pid().is_some());
        let waiter = tokio::spawn(running.wait(Some(rx)));
        tokio::time::sleep(Duration::from_millis(100)).await;
        tx.send(true).unwrap();
        let done = waiter.await.unwrap();
        assert!(done.cancelled && !done.success());
    }

    #[tokio::test]
    async fn output_cap_truncates_and_drops_hash() {
        let a = argv(&["sh", "-c", "head -c 5000 /dev/zero"]);
        let done = run(&spec(&a, Duration::from_secs(10))).await.unwrap();
        assert_eq!(done.stdout.len(), 1024);
        assert_eq!(done.stdout_bytes, 5000);
        assert!(done.truncated);
        assert!(done.stdout_sha256.is_none());
    }

    #[tokio::test]
    async fn files_are_private_and_merged_or_split() {
        use std::os::unix::fs::MetadataExt;
        let dir = scratch("cmd");
        let a = argv(&["sh", "-c", "printf out; printf err >&2"]);
        let merged = dir.join("merged");
        let mut s = spec(&a, Duration::from_secs(10));
        s.output = Output::Files {
            stdout: &merged,
            stderr: None,
        };
        let done = run(&s).await.unwrap();
        assert_eq!(done.stdout_bytes, 6);
        let text = std::fs::read_to_string(&merged).unwrap();
        assert!(text.contains("out") && text.contains("err"));
        assert_eq!(std::fs::metadata(&merged).unwrap().mode() & 0o777, 0o600);
        let (o, e) = (dir.join("o"), dir.join("e"));
        s.output = Output::Files {
            stdout: &o,
            stderr: Some(&e),
        };
        run(&s).await.unwrap();
        assert_eq!(std::fs::read(&o).unwrap(), b"out");
        assert_eq!(std::fs::read(&e).unwrap(), b"err");
        assert!(
            matches!(run(&s).await, Err(CommandError::Output(_))),
            "never overwrites"
        );
    }

    #[tokio::test]
    async fn spawn_failure_is_an_error() {
        let a = argv(&["/nonexistent/cataly-test-program"]);
        assert!(matches!(
            run(&spec(&a, Duration::from_secs(1))).await,
            Err(CommandError::Spawn { .. })
        ));
        assert!(matches!(
            run(&spec(&[], Duration::from_secs(1))).await,
            Err(CommandError::EmptyArgv)
        ));
    }

    #[tokio::test]
    async fn detached_grandchild_holding_pipes_does_not_block() {
        let a = argv(&["sh", "-c", "sleep 20 & printf done"]);
        let start = std::time::Instant::now();
        let done = run(&spec(&a, Duration::from_secs(10))).await.unwrap();
        assert_eq!(done.exit, Exit::Code(0));
        assert!(done.pipes_held);
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[derive(Clone, Copy, Debug)]
    enum SignalPhase {
        BeforeClose,
        DuringCloseWait,
        RacingExit,
        DuringPostReapStderrDrain,
        AfterClose,
    }

    type ObservedSignals = Arc<Mutex<Vec<(Option<u32>, Signal)>>>;

    fn phase_script(phase: SignalPhase, sig: Signal) -> &'static str {
        match (phase, sig) {
            (SignalPhase::BeforeClose, _) | (SignalPhase::DuringCloseWait, Signal::TERM) => {
                "trap 'exit 0' TERM; printf ready; while :; do sleep 0.02; done"
            }
            (SignalPhase::DuringCloseWait, _) => {
                "trap '' TERM; printf ready; while :; do sleep 0.02; done"
            }
            (SignalPhase::DuringPostReapStderrDrain, _) => {
                "sleep 0.6 </dev/null >&2 2>&2 & printf ready; exit 0"
            }
            // A TERM that wins the race must not decide the exit.
            (SignalPhase::RacingExit, _) => "trap '' TERM; printf ready; exit 0",
            (SignalPhase::AfterClose, _) => "printf ready; exit 0",
        }
    }

    async fn spawn_observed_close(
        script: &str,
    ) -> (
        u32,
        ChildStdin,
        SignalHandle,
        ObservedSignals,
        watch::Sender<bool>,
        tokio::task::JoinHandle<(Exit, Step)>,
    ) {
        let dir = scratch("attached-signals");
        let a = argv(&["sh", "-c", script]);
        let mut child = attach(&a, Some(&dir), &[], Some(&dir.join("err")), 4096).unwrap();
        let pid = child.pid().unwrap();
        let stdin = child.take_stdin().unwrap();
        let mut stdout = child.take_stdout().unwrap();
        let mut ready = [0_u8; 5];
        stdout.read_exact(&mut ready).await.unwrap();
        assert_eq!(&ready, b"ready");
        let (handle, rx) = signal_channel();
        let observed: ObservedSignals = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&observed);
        let (close_tx, mut close_rx) = watch::channel(false);
        let closing = tokio::spawn(async move {
            let (exit, step, _) = child
                .close_with_signals_observed(
                    Duration::from_secs(15),
                    Duration::from_secs(2),
                    rx,
                    async move {
                        let _ = close_rx.wait_for(|done| *done).await;
                    },
                    move |id, s| seen.lock().unwrap().push((id, s)),
                )
                .await;
            (exit, step)
        });
        (pid, stdin, handle, observed, close_tx, closing)
    }

    async fn verify_racing_or_post_reap(
        phase: SignalPhase,
        sig: Signal,
        pid: u32,
        handle: &SignalHandle,
        observed: &ObservedSignals,
        closing: tokio::task::JoinHandle<(Exit, Step)>,
    ) {
        match phase {
            SignalPhase::RacingExit => {
                let mut senders = Vec::new();
                for _ in 0..8 {
                    let h = handle.clone();
                    senders.push(tokio::spawn(async move { h.send(sig).await }));
                }
                let (exit, _) = timeout(Duration::from_secs(5), closing)
                    .await
                    .unwrap()
                    .unwrap();
                if sig == Signal::KILL && !observed.lock().unwrap().is_empty() {
                    assert!(matches!(exit, Exit::Code(0) | Exit::Signal(9)));
                } else {
                    assert_eq!(exit, Exit::Code(0));
                }
                let mut ok_count = 0;
                for task in senders {
                    if task.await.unwrap().is_ok() {
                        ok_count += 1;
                    }
                }
                let calls = observed.lock().unwrap().clone();
                assert_eq!(calls.len(), ok_count);
                assert!(calls.iter().all(|&(id, s)| id == Some(pid) && s == sig));
            }
            SignalPhase::DuringPostReapStderrDrain => {
                let wait_reap = Instant::now() + Duration::from_secs(3);
                while crate::worker::attempt::birth(pid).await.unwrap().is_some() {
                    assert!(Instant::now() < wait_reap, "child not reaped in time");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                assert!(!closing.is_finished());
                assert!(handle.send(sig).await.is_err());
                assert_eq!(observed.lock().unwrap().len(), 0);
                let (exit, step) = timeout(Duration::from_secs(5), closing)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!((exit, step), (Exit::Code(0), Step::Input));
                assert_eq!(observed.lock().unwrap().len(), 0);
            }
            SignalPhase::AfterClose => {
                let (exit, step) = timeout(Duration::from_secs(5), closing)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!((exit, step), (Exit::Code(0), Step::Input));
                assert_eq!(observed.lock().unwrap().len(), 0);
                assert!(handle.send(sig).await.is_err());
                assert_eq!(observed.lock().unwrap().len(), 0);
            }
            SignalPhase::BeforeClose | SignalPhase::DuringCloseWait => {}
        }
    }

    async fn run_signal_phase_case(phase: SignalPhase, sig: Signal) {
        let (pid, _stdin, handle, observed, close_tx, closing) =
            spawn_observed_close(phase_script(phase, sig)).await;
        match phase {
            SignalPhase::BeforeClose => {
                handle.send(sig).await.unwrap();
                let (exit, step) = timeout(Duration::from_secs(5), closing)
                    .await
                    .unwrap()
                    .unwrap();
                let expected = if sig == Signal::TERM {
                    (Exit::Code(0), Step::Term)
                } else {
                    (Exit::Signal(9), Step::Kill)
                };
                assert_eq!((exit, step), expected);
                assert_eq!(*observed.lock().unwrap(), vec![(Some(pid), sig)]);
            }
            SignalPhase::DuringCloseWait => {
                close_tx.send(true).unwrap();
                tokio::task::yield_now().await;
                let started = std::time::Instant::now();
                if sig == Signal::KILL {
                    handle.send(Signal::TERM).await.unwrap();
                }
                handle.send(sig).await.unwrap();
                let (exit, step) = timeout(Duration::from_secs(5), closing)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(started.elapsed() < Duration::from_secs(5));
                if sig == Signal::TERM {
                    assert_eq!((exit, step), (Exit::Code(0), Step::Term));
                    assert_eq!(*observed.lock().unwrap(), vec![(Some(pid), Signal::TERM)]);
                } else {
                    assert_eq!((exit, step), (Exit::Signal(9), Step::Kill));
                    assert_eq!(
                        *observed.lock().unwrap(),
                        vec![(Some(pid), Signal::TERM), (Some(pid), Signal::KILL)]
                    );
                }
            }
            SignalPhase::RacingExit
            | SignalPhase::DuringPostReapStderrDrain
            | SignalPhase::AfterClose => {
                verify_racing_or_post_reap(phase, sig, pid, &handle, &observed, closing).await;
            }
        }
        let before = observed.lock().unwrap().len();
        assert!(handle.send(Signal::TERM).await.is_err());
        assert!(handle.send(Signal::KILL).await.is_err());
        assert_eq!(observed.lock().unwrap().len(), before);
    }

    /// A sender that got its place in the queue just before the owner dropped the receiver queues a
    /// request nobody reads or drops: it is refused, not awaited for ever. An answer the owner gave
    /// before it left still counts.
    #[tokio::test]
    async fn a_signal_queued_as_the_owner_leaves_is_refused() {
        for answered in [false, true, true, false] {
            let (handle, mut receiver) = signal_channel();
            let (reply, answer) = tokio::sync::oneshot::channel();
            let place = handle.0.reserve().await.unwrap();
            if answered {
                place.send((Signal::TERM, reply));
                let (_, reply) = receiver.next().await;
                reply.send(Ok(())).unwrap();
                drop(receiver);
            } else {
                drop(receiver);
                place.send((Signal::TERM, reply));
            }
            let got = timeout(Duration::from_secs(5), handle.answer(answer))
                .await
                .unwrap();
            assert_eq!(got.is_ok(), answered, "{got:?}");
            assert!(handle.send(Signal::KILL).await.is_err());
        }
    }

    #[tokio::test]
    async fn unix_attached_owner_serializes_signals_with_reap_across_phases() {
        let phases = [
            SignalPhase::BeforeClose,
            SignalPhase::DuringCloseWait,
            SignalPhase::RacingExit,
            SignalPhase::DuringPostReapStderrDrain,
            SignalPhase::AfterClose,
        ];
        for reverse in [false, true] {
            let mut cases = Vec::new();
            for phase in phases {
                for sig in [Signal::TERM, Signal::KILL] {
                    cases.push((phase, sig));
                }
            }
            if reverse {
                cases.reverse();
            }
            for (phase, sig) in cases {
                run_signal_phase_case(phase, sig).await;
            }
        }
    }
}
