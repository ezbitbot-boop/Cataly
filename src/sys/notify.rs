//! Systemd notification over `NOTIFY_SOCKET` (`Type=notify`, `WatchdogSec`), using a plain Unix
//! datagram. Windows does not use this protocol; its stall detector stays in charge of liveness.

use std::os::unix::net::{SocketAddr, UnixDatagram};
use std::time::Duration;

/// Longest interval between watchdog pings this hub uses (DESIGN 2.2).
const WATCHDOG_PING: Duration = Duration::from_secs(10);

/// Sends state lines to the service manager when one asked for them; otherwise does nothing.
#[derive(Debug, Default)]
pub(crate) struct Notifier {
    target: Option<(UnixDatagram, SocketAddr)>,
    watchdog: Option<Duration>,
}

impl Notifier {
    /// Reads `NOTIFY_SOCKET` and `WATCHDOG_USEC` (honoured only when `WATCHDOG_PID` is absent or ours).
    pub(crate) fn from_env() -> Self {
        let socket = std::env::var_os("NOTIFY_SOCKET").and_then(|s| s.into_string().ok());
        let watchdog_usec = std::env::var("WATCHDOG_USEC").ok();
        // A present but non-UTF-8 PID is invalid, not an absent PID.
        let watchdog_pid = std::env::var_os("WATCHDOG_PID");
        Self::from_env_vars(
            socket.as_deref(),
            watchdog_usec.as_deref(),
            watchdog_pid
                .as_deref()
                .map(|p| p.to_str().unwrap_or_default()),
            std::process::id(),
        )
    }

    fn from_env_vars(
        socket: Option<&str>,
        watchdog_usec: Option<&str>,
        watchdog_pid: Option<&str>,
        our_pid: u32,
    ) -> Self {
        let usec = watchdog_usec.and_then(|v| v.trim().parse::<u64>().ok());
        let pid_ok = watchdog_pid.is_none_or(|p| p.trim().parse::<u32>().ok() == Some(our_pid));
        Self::new(socket, usec.filter(|_| pid_ok))
    }

    pub(crate) fn new(socket: Option<&str>, watchdog_usec: Option<u64>) -> Self {
        let target = socket.and_then(|path| {
            let addr = address(path)?;
            let sock = UnixDatagram::unbound().ok()?;
            // A service manager that stops reading must not stall the hub.
            sock.set_nonblocking(true).ok()?;
            Some((sock, addr))
        });
        let watchdog = watchdog_usec
            .filter(|u| *u > 0 && target.is_some())
            .map(|u| Duration::from_micros(u.div_ceil(2)).min(WATCHDOG_PING));
        Self { target, watchdog }
    }

    /// How often to ping while the main loop moves; `None` when no watchdog is armed.
    pub(crate) fn watchdog_interval(&self) -> Option<Duration> {
        self.watchdog
    }

    pub(crate) fn ready(&self) {
        self.send("READY=1");
    }

    pub(crate) fn stopping(&self) {
        self.send("STOPPING=1");
    }

    pub(crate) fn watchdog(&self) {
        self.send("WATCHDOG=1");
    }

    fn send(&self, line: &str) {
        if let Some((sock, addr)) = &self.target {
            let _ = sock.send_to_addr(line.as_bytes(), addr);
        }
    }
}

fn address(path: &str) -> Option<SocketAddr> {
    // A socket address is exact: trimming can turn a relative path into an absolute one.
    if let Some(name) = path.strip_prefix('@') {
        if name.is_empty() {
            return None;
        }
        abstract_address(name)
    } else if path.starts_with('/') {
        SocketAddr::from_pathname(path).ok()
    } else {
        None
    }
}

#[cfg(target_os = "linux")]
fn abstract_address(name: &str) -> Option<SocketAddr> {
    use std::os::linux::net::SocketAddrExt;
    SocketAddr::from_abstract_name(name.as_bytes()).ok()
}

#[cfg(target_os = "macos")]
fn abstract_address(_name: &str) -> Option<SocketAddr> {
    None
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::sys::fs::tests::scratch;

    #[test]
    fn notification_socket_is_nonblocking() {
        use rustix::fs::{OFlags, fcntl_getfl};

        let dir = scratch("notify-flags");
        let path = dir.join("n.sock");
        let _server = UnixDatagram::bind(&path).unwrap();
        let n = Notifier::new(path.to_str(), None);
        let (sock, _) = n.target.as_ref().unwrap();
        assert!(fcntl_getfl(sock).unwrap().contains(OFlags::NONBLOCK));
    }

    #[test]
    fn sends_state_lines_and_derives_watchdog() {
        let dir = scratch("notify");
        let path = dir.join("n.sock");
        let server = UnixDatagram::bind(&path).unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let n = Notifier::new(path.to_str(), Some(30_000_000));
        assert_eq!(n.watchdog_interval(), Some(Duration::from_secs(10)));
        n.ready();
        n.watchdog();
        let mut buf = [0u8; 64];
        let len = server.recv(&mut buf).unwrap();
        assert_eq!(&buf[..len], b"READY=1");
        let len = server.recv(&mut buf).unwrap();
        assert_eq!(&buf[..len], b"WATCHDOG=1");
        let short = Notifier::new(path.to_str(), Some(4_000_000));
        assert_eq!(short.watchdog_interval(), Some(Duration::from_secs(2)));
    }

    #[test]
    fn without_socket_nothing_is_armed() {
        let n = Notifier::new(None, Some(30_000_000));
        assert_eq!(n.watchdog_interval(), None);
        n.ready();
    }

    #[test]
    fn small_watchdog_floor_and_exact_socket_addresses() {
        let dir = scratch("notify-edge");
        let path = dir.join("n.sock");
        let _server = UnixDatagram::bind(&path).unwrap();

        let tiny = Notifier::new(path.to_str(), Some(1));
        assert_eq!(tiny.watchdog_interval(), Some(Duration::from_micros(1)));

        let padded = format!("  {} \n", path.display());
        for invalid in ["", "   ", "@", " @ ", padded.as_str()] {
            let n = Notifier::new(Some(invalid), Some(4_000_000));
            assert!(n.target.is_none(), "{invalid:?} should be rejected");
            assert_eq!(n.watchdog_interval(), None);
        }
    }

    #[test]
    fn env_parsing_trims_watchdog_values_and_checks_pid() {
        let dir = scratch("notify-env");
        let path = dir.join("n.sock");
        let _server = UnixDatagram::bind(&path).unwrap();
        let socket = path.to_str();

        let valid = Notifier::from_env_vars(socket, Some(" 4000000 \n"), Some(" 42 "), 42);
        assert_eq!(valid.watchdog_interval(), Some(Duration::from_secs(2)));

        let wrong_pid = Notifier::from_env_vars(socket, Some(" 4000000 "), Some(" 99 "), 42);
        assert_eq!(wrong_pid.watchdog_interval(), None);

        let bad_pid = Notifier::from_env_vars(socket, Some("4000000"), Some("not-a-pid"), 42);
        assert_eq!(bad_pid.watchdog_interval(), None);
    }
}
