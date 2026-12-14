//! Removing a directory tree whose folders may be read-only. Integration tests include this file
//! (`tests/support`), so their sandboxes go the way the program folder and unit scratch dirs do.

use std::fs;
#[cfg(unix)]
use std::fs::Permissions;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

/// Removes a tree whose folders may be read-only (an installed version folder is 0555, which
/// `remove_dir_all` alone cannot empty). An absent path is already removed.
pub(crate) fn make_writable_and_remove(path: &Path) -> Result<(), String> {
    remove_tree(path).map_err(|e| format!("{}: {e}", path.display()))
}

fn remove_tree(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    fn unlock(path: &Path) {
        if let Ok(meta) = fs::symlink_metadata(path)
            && meta.is_dir()
        {
            let _ = fs::set_permissions(path, Permissions::from_mode(0o700));
            if let Ok(dir) = fs::read_dir(path) {
                for e in dir.filter_map(Result::ok) {
                    unlock(&e.path());
                }
            }
        }
    }
    #[cfg(unix)]
    unlock(path);
    // On Windows, std opens children relative to their directory handles without traversing
    // reparse points, and its NTFS disposition ignores read-only attributes. Avoid a path-based
    // permissions walk that could touch a junction's target instead.
    match fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Back-off delays (total ~9.76 s) for lingering Windows handles during test directory teardown.
#[cfg(test)]
#[cfg_attr(not(windows), allow(dead_code))]
const WINDOWS_CLEANUP_RETRY_MS: [u64; 10] = [20, 40, 80, 160, 320, 640, 1000, 1500, 2500, 3500];

/// Windows error codes (`ERROR_ACCESS_DENIED`, `ERROR_SHARING_VIOLATION`, `ERROR_DIR_NOT_EMPTY`)
/// observed while a terminating child process or delete-pending handle drains from a directory tree.
#[cfg(test)]
#[cfg_attr(not(windows), allow(dead_code))]
fn is_transient_windows_cleanup_error(err: &std::io::Error) -> bool {
    matches!(err.raw_os_error(), Some(5 | 32 | 145))
}

#[cfg(test)]
#[cfg_attr(not(windows), allow(dead_code))]
fn retry_transient_cleanup<R, S>(
    initial: std::io::Result<()>,
    delays_ms: &[u64],
    mut remove: R,
    mut sleep: S,
) -> std::io::Result<()>
where
    R: FnMut() -> std::io::Result<()>,
    S: FnMut(u64),
{
    let mut result = initial;
    for &ms in delays_ms {
        if !matches!(&result, Err(e) if is_transient_windows_cleanup_error(e)) {
            break;
        }
        sleep(ms);
        result = remove();
    }
    result
}

/// Removes a test's directory once the test is done with it and every process it started has
/// stopped. A failed test's directory stays when `CATALY_TEST_KEEP=1`, and its path is printed. A
/// directory that cannot be removed fails a test that passed, so none is left behind unnoticed.
#[cfg(test)]
pub(crate) fn release(dir: &Path) {
    let failed = std::thread::panicking();
    if failed && std::env::var_os("CATALY_TEST_KEEP").is_some_and(|v| v == "1") {
        eprintln!("CATALY_TEST_KEEP=1: kept {}", dir.display());
        return;
    }
    let result = remove_tree(dir);
    // Even after the Windows job is empty, a delete-pending file or directory can briefly
    // deny access, sharing, or non-empty removal. Only test cleanup waits for those handles.
    #[cfg(windows)]
    let result = retry_transient_cleanup(
        result,
        &WINDOWS_CLEANUP_RETRY_MS,
        || remove_tree(dir),
        |ms| std::thread::sleep(std::time::Duration::from_millis(ms)),
    );
    if let Err(e) = result {
        if failed {
            eprintln!("test directory left behind: {}: {e}", dir.display());
        } else {
            panic!("test directory left behind: {}: {e}", dir.display());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn os_err(code: i32) -> std::io::Result<()> {
        Err(std::io::Error::from_raw_os_error(code))
    }

    #[test]
    fn clean_first_try_sleeps_zero_times() {
        let mut slept = Vec::new();
        let mut calls = 0;
        let out = retry_transient_cleanup(
            Ok(()),
            &WINDOWS_CLEANUP_RETRY_MS,
            || {
                calls += 1;
                Ok(())
            },
            |ms| slept.push(ms),
        );
        assert!(out.is_ok());
        assert_eq!(calls, 0);
        assert_eq!(slept, Vec::<u64>::new());
    }

    #[test]
    fn retries_and_recovers_from_windows_transient_errors() {
        for code in [5, 32, 145] {
            let mut slept = Vec::new();
            let mut remaining_failures = 2;
            let out = retry_transient_cleanup(
                os_err(code),
                &WINDOWS_CLEANUP_RETRY_MS,
                || {
                    if remaining_failures > 0 {
                        remaining_failures -= 1;
                        os_err(code)
                    } else {
                        Ok(())
                    }
                },
                |ms| slept.push(ms),
            );
            assert!(out.is_ok(), "code {code} should recover: {out:?}");
            assert_eq!(slept, vec![20, 40, 80]);
        }
    }

    #[test]
    fn stops_immediately_on_non_transient_error() {
        let mut slept = Vec::new();
        let mut calls = 0;
        let out = retry_transient_cleanup(
            os_err(2),
            &WINDOWS_CLEANUP_RETRY_MS,
            || {
                calls += 1;
                Ok(())
            },
            |ms| slept.push(ms),
        );
        assert_eq!(out.err().and_then(|e| e.raw_os_error()), Some(2));
        assert_eq!(calls, 0);
        assert_eq!(slept, Vec::<u64>::new());
    }

    #[test]
    fn returns_last_error_after_exhausting_budget() {
        let mut slept = Vec::new();
        let out = retry_transient_cleanup(
            os_err(5),
            &WINDOWS_CLEANUP_RETRY_MS,
            || os_err(145),
            |ms| slept.push(ms),
        );
        assert_eq!(out.err().and_then(|e| e.raw_os_error()), Some(145));
        assert_eq!(slept.as_slice(), WINDOWS_CLEANUP_RETRY_MS.as_slice());
        assert_eq!(slept.iter().sum::<u64>(), 9_760);
    }
}
