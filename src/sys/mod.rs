//! Operating-system services: paths, owner-only files, the hub lock, peer credentials, bounded
//! subprocesses, host readers, service-manager notification, the stall detector, secret masking and
//! latency rings.

pub(crate) mod ancestry;
pub(crate) mod backoff;
pub(crate) mod base64;
pub(crate) mod command;
pub(crate) mod fs;
pub(crate) mod host;
pub(crate) mod install;
pub(crate) mod latency;
pub(crate) mod lock;
#[cfg(unix)]
pub(crate) mod notify;
pub(crate) mod package;
pub(crate) mod paths;
pub(crate) mod peer;
#[cfg(windows)]
pub(crate) mod pipe;
pub(crate) mod release;
pub(crate) mod secrets;
pub(crate) mod service;
pub(crate) mod stall;
pub(crate) mod tree;

/// Debug builds only: crash points between durable steps, named by `CATALY_FAULT`, for the crash
/// tests. Release builds hold neither the points nor their names.
#[cfg(debug_assertions)]
pub(crate) mod fault {
    /// Whether `CATALY_FAULT` names this point.
    pub(crate) fn named(point: &str) -> bool {
        std::env::var("CATALY_FAULT").is_ok_and(|v| v == point)
    }

    /// Aborts the process, with no clean-up, when `CATALY_FAULT` names this point.
    pub(crate) fn point(point: &str) {
        if named(point) {
            std::process::abort();
        }
    }
}

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

/// Share Tokio's task machinery across futures with the same output. Box once per task,
/// not per poll. A `JoinSet` takes this future directly so it still owns cancellation.
pub(crate) fn boxed_task<T: 'static>(
    task: impl Future<Output = T> + Send + 'static,
) -> futures_util::future::BoxFuture<'static, T> {
    Box::pin(task)
}

/// Keep the original join and abort handle for a background task.
pub(crate) fn spawn<T: Send + 'static>(
    task: impl Future<Output = T> + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    tokio::spawn(boxed_task(task))
}

/// Only for jobs that nobody joins or aborts.
pub(crate) fn spawn_detached(task: impl Future<Output = ()> + Send + 'static) {
    drop(spawn(task));
}

/// The one decision class every error carries (DESIGN 9.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ErrorClass {
    /// Retry with backoff.
    Transient,
    /// Tell the caller; nothing happened.
    Rejected,
    /// The effect may or may not have happened; never retried.
    InDoubt,
    /// Stop the task.
    Fatal,
}

impl ErrorClass {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Transient => "transient",
            Self::Rejected => "rejected",
            Self::InDoubt => "in_doubt",
            Self::Fatal => "fatal",
        }
    }
}

impl fmt::Display for ErrorClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The real user ID of this process.
#[cfg(unix)]
pub(crate) fn own_uid() -> u32 {
    rustix::process::getuid().as_raw()
}

/// Milliseconds since the Unix epoch, from the wall clock.
pub(crate) fn now_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}

/// A second attempt is allowed only when the receiver can rule out a duplicate effect.
pub(crate) fn retry_once(retry_done: bool, duplicate_safe: bool) -> bool {
    !retry_done && duplicate_safe
}

/// A random fraction in [0, 1) from the system generator, for jitter.
pub(crate) fn random_fraction() -> f64 {
    use ring::rand::SecureRandom as _;
    let mut b = [0u8; 4];
    let _ = ring::rand::SystemRandom::new().fill(&mut b);
    f64::from(u32::from_le_bytes(b)) / (f64::from(u32::MAX) + 1.0)
}

/// The XDG homes the hub's own paths come from, as `lookup` gives them, skipping unset, empty and
/// relative values as path resolution does; the service and OMP children inherit these.
pub(crate) fn xdg_homes<V: AsRef<std::ffi::OsStr>>(
    lookup: impl Fn(&str) -> Option<V>,
) -> impl Iterator<Item = (&'static str, V)> {
    ["XDG_CONFIG_HOME", "XDG_STATE_HOME", "XDG_DATA_HOME"]
        .into_iter()
        .filter_map(move |name| {
            let value = lookup(name).filter(|v| std::path::Path::new(v).is_absolute())?;
            Some((name, value))
        })
}

/// `<now_ms>-<n>`, `n` counting up in this process: a file stem no other call here returns.
pub(crate) fn unique_stem() -> String {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    format!("{}-{}", now_ms(), SEQ.fetch_add(1, Ordering::Relaxed))
}

/// Lower-case hexadecimal of `bytes`.
pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}
