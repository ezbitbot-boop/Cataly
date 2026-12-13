//! The hub's single-instance guard: an exclusive OS lock on `<state>/hub.lock` (DESIGN 2.1).

#[cfg(unix)]
use std::fs::OpenOptions;
use std::fs::{File, TryLockError};
#[cfg(unix)]
use std::io::Read;
use std::io::{Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use super::fs::FsError;
#[cfg(unix)]
use super::fs::check_private_file;

/// Held for the operation's lifetime; the OS also releases it on process exit.
#[derive(Debug)]
pub(crate) struct HubLock {
    file: File,
    #[cfg(windows)]
    _parents: Vec<File>,
}

#[cfg(unix)]
impl Drop for HubLock {
    fn drop(&mut self) {
        // A child forked by another thread shares the open file description until exec.
        // Closing our descriptor alone would leave the lock held during that interval.
        let _ = self.file.unlock();
    }
}

/// Result of trying to become the one hub.
#[derive(Debug)]
pub(crate) enum LockOutcome {
    Acquired(HubLock),
    /// Another process holds the lock; `pid` is what it wrote into the file, when readable.
    Held {
        pid: Option<u32>,
    },
}

/// Tries to take the lock without waiting. On success the file holds this process's PID.
pub(crate) fn acquire(path: &Path) -> Result<LockOutcome, FsError> {
    let io = |source| FsError::Io {
        path: path.to_path_buf(),
        source,
    };
    #[cfg(unix)]
    let file = {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits().cast_signed())
            .open(path)
            .map_err(io)?;
        let meta = file.metadata().map_err(io)?;
        check_private_file(path, &meta)?;
        file
    };
    #[cfg(windows)]
    let (file, parents) = super::fs::lock_file(path, true).map_err(io)?;
    match file.try_lock() {
        Ok(()) => {
            let mut lock = HubLock {
                file,
                #[cfg(windows)]
                _parents: parents,
            };
            lock.file.set_len(0).map_err(io)?;
            lock.file.seek(SeekFrom::Start(0)).map_err(io)?;
            lock.file
                .write_all(format!("{}\n", std::process::id()).as_bytes())
                .map_err(io)?;
            lock.file.sync_all().map_err(io)?;
            Ok(LockOutcome::Acquired(lock))
        }
        Err(TryLockError::WouldBlock) => {
            #[cfg(unix)]
            let pid = {
                let mut text = String::new();
                (&file)
                    .take(32)
                    .read_to_string(&mut text)
                    .ok()
                    .and_then(|_| text.trim().parse().ok())
            };
            // Win32 enforces byte-range locks on readers too. Never treat stale PID bytes as
            // evidence about an instance that is holding the lock now.
            #[cfg(windows)]
            let pid = None;
            Ok(LockOutcome::Held { pid })
        }
        Err(TryLockError::Error(e)) => Err(io(e)),
    }
}

/// Whether a process holds the lock at `path` now. The probe takes a shared lock for an instant and
/// changes nothing; a missing file is a `NotFound` error.
pub(crate) fn is_held(path: &Path) -> std::io::Result<bool> {
    #[cfg(unix)]
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits().cast_signed())
        .open(path)?;
    #[cfg(windows)]
    let (file, _parents) = super::fs::lock_file(path, false)?;
    match file.try_lock_shared() {
        Ok(()) => Ok(false),
        Err(TryLockError::WouldBlock) => Ok(true),
        Err(TryLockError::Error(e)) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sys::fs::tests::scratch;

    #[test]
    fn second_acquire_reports_the_holder() {
        let dir = scratch("lock");
        let path = dir.join("hub.lock");
        assert_eq!(
            is_held(&path).map_err(|e| e.kind()),
            Err(std::io::ErrorKind::NotFound)
        );
        let first = acquire(&path).unwrap();
        assert!(matches!(first, LockOutcome::Acquired(_)));
        assert!(is_held(&path).unwrap());
        match acquire(&path).unwrap() {
            LockOutcome::Held { pid } => {
                #[cfg(unix)]
                assert_eq!(pid, Some(std::process::id()));
                #[cfg(windows)]
                assert!(pid.is_none());
            }
            LockOutcome::Acquired(_) => panic!("lock taken twice"),
        }
        drop(first);
        assert!(matches!(acquire(&path).unwrap(), LockOutcome::Acquired(_)));
    }

    #[cfg(windows)]
    #[test]
    fn lock_child_fixture() {
        let Some(path) = std::env::var_os("CATALY_TEST_CHILD_LOCK") else {
            return;
        };
        let lock = acquire(Path::new(&path)).unwrap();
        if std::env::var_os("CATALY_TEST_CHILD_LOCK_CRASH").is_some() {
            assert!(matches!(lock, LockOutcome::Acquired(_)));
            // No Drop or explicit unlock; the OS must release the lock at process exit.
            std::process::exit(0);
        }
        assert!(matches!(lock, LockOutcome::Held { .. }));
    }

    #[cfg(windows)]
    #[test]
    fn windows_lock_excludes_another_process_and_is_released_after_exit() {
        let dir = scratch("win-lock-process");
        let path = dir.join("hub.lock");
        let child = |crash: bool| {
            let mut process = std::process::Command::new(std::env::current_exe().unwrap());
            process
                .args(["--exact", "sys::lock::tests::lock_child_fixture"])
                .env("CATALY_TEST_CHILD_LOCK", &path);
            if crash {
                process.env("CATALY_TEST_CHILD_LOCK_CRASH", "1");
            } else {
                process.env_remove("CATALY_TEST_CHILD_LOCK_CRASH");
            }
            let output = process.output().unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("running 1 test"));
        };
        let owner = acquire(&path).unwrap();
        assert!(matches!(owner, LockOutcome::Acquired(_)));
        child(false);
        drop(owner);
        child(true);
        assert!(!is_held(&path).unwrap());
        assert!(matches!(acquire(&path).unwrap(), LockOutcome::Acquired(_)));
    }
}
