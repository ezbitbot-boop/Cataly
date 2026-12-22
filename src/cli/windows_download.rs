//! Stage a pinned Windows tool beside its destination. Nothing runs during installation.

use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use ring::digest::{Context, SHA256};

use crate::relay::http;
use crate::sys::{self, fs as private, release};

fn github(base: &http::Base) -> bool {
    base.is_tls()
        && base.port() == 443
        && matches!(
            base.host(),
            "github.com" | "release-assets.githubusercontent.com"
        )
}

/// An interrupted setup can leave a completed download without a saved config path.
/// Authenticate the private file before running even its version command.
pub(super) fn matches_pin(path: &Path, digest: &str, size: u64) -> bool {
    use std::io::Read;

    let Some(parent) = path.parent() else {
        return false;
    };
    let Ok(_parents) = private::windows_transcript_path(path) else {
        return false;
    };
    if private::check_private_dir(parent).is_err() {
        return false;
    }
    let Ok(Some(file)) = private::open_checked_private(path) else {
        return false;
    };
    if !file.metadata().is_ok_and(|meta| meta.len() == size) {
        return false;
    }
    let mut reader = file.take(size);
    let mut hash = Context::new(&SHA256);
    let mut buf = vec![0; 64 * 1024];
    while reader.limit() != 0 {
        match reader.read(&mut buf) {
            Ok(0) | Err(_) => return false,
            Ok(n) => hash.update(buf.get(..n).unwrap_or_default()),
        }
    }
    sys::hex(hash.finish().as_ref()) == digest
}

#[derive(Default)]
struct Progress {
    written: usize,
    reported: u128,
}

impl Progress {
    // The HTTP sink is capped at `size`. Reserve 100 for a successful end of stream.
    fn advance(&mut self, count: usize, size: usize) -> Option<u128> {
        self.written += count;
        if self.written >= size {
            return None;
        }
        let percent = self.written as u128 * 100 / size as u128;
        if percent == self.reported {
            return None;
        }
        self.reported = percent;
        Some(percent)
    }
}

fn progress(text: &str) -> Result<(), String> {
    super::out::wizard_frame('G', text)
        .map_err(|err| format!("The setup window was disconnected: {err}"))
}

/// Download one fixed GitHub release asset, verifying it before publishing under a new name.
pub(super) async fn install(
    url: &str,
    digest: &str,
    size: u64,
    destination: &Path,
) -> Result<(), String> {
    if !url.starts_with("https://github.com/")
        || !url.contains("/releases/download/")
        || !Path::new(url)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("exe"))
    {
        return Err("expected a GitHub release executable".into());
    }
    let cap = usize::try_from(size).map_err(|_| "the release asset is too large")?;
    let mut stage = Stage::create(destination)?;
    let show = super::out::wizard_active() && std::env::var_os("CATALY_SETUP_PROGRESS").is_some();
    let mut transfer = Progress::default();
    if show {
        progress("omp-download 0")?;
    }
    tokio::time::timeout(
        Duration::from_secs(600),
        http::download_into(url, cap, &github, &mut |chunk| {
            stage.write(chunk)?;
            if show && let Some(percent) = transfer.advance(chunk.len(), cap) {
                progress(&format!("omp-download {percent}"))?;
            }
            Ok(())
        }),
    )
    .await
    .map_err(|_| "the download did not finish within 10 minutes")??;
    if show && transfer.written == cap {
        progress("omp-download 100")?;
        progress("omp-verify")?;
    }
    stage.publish(digest, size)
}

struct Partial {
    path: PathBuf,
    published: bool,
}

impl Drop for Partial {
    fn drop(&mut self) {
        if !self.published {
            let _ = fs::remove_file(&self.path);
        }
    }
}

// Drop order matters on cancellation: close the file before removing it, keeping every
// directory pinned against renames until after cleanup.
struct Stage {
    file: File,
    partial: Partial,
    _parents: Vec<File>,
    destination: PathBuf,
    hash: Context,
    head: Vec<u8>,
}

impl Stage {
    fn create(destination: &Path) -> Result<Self, String> {
        if !destination.is_absolute() || destination.extension().is_none_or(|ext| ext != "exe") {
            return Err("expected an absolute path to an .exe file".into());
        }
        let path = private::windows_local_path(destination).map_err(|e| e.to_string())?;
        let parent = path.parent().ok_or("missing tool directory")?;
        private::ensure_private_dir(parent).map_err(|e| e.to_string())?;
        let (_, parents) = private::windows_transcript_path(&path).map_err(|e| e.to_string())?;
        let parent = private::canonical_private_directory(parent).map_err(|e| e.to_string())?;
        let destination = parent.join(path.file_name().ok_or("missing tool name")?);
        match fs::symlink_metadata(&destination) {
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(format!("cannot inspect the tool destination: {e}")),
            Ok(_) => return Err("a file already exists at the tool destination".into()),
        }
        let path = parent.join(format!(".cataly-{}.part", sys::unique_stem()));
        Ok(Self {
            file: private::create_private(&path).map_err(|e| e.to_string())?,
            partial: Partial {
                path,
                published: false,
            },
            _parents: parents,
            destination,
            hash: Context::new(&SHA256),
            head: Vec::new(),
        })
    }

    fn write(&mut self, chunk: &[u8]) -> Result<(), String> {
        self.file
            .write_all(chunk)
            .map_err(|e| format!("cannot save the download: {e}"))?;
        self.hash.update(chunk);
        let remaining = release::FORMAT_HEAD_MAX - self.head.len();
        self.head.extend(chunk.iter().take(remaining));
        Ok(())
    }

    fn publish(mut self, digest: &str, size: u64) -> Result<(), String> {
        if self.file.metadata().map_err(|e| e.to_string())?.len() != size {
            return Err("the download does not match the expected size".into());
        }
        if sys::hex(self.hash.finish().as_ref()) != digest {
            return Err("the download does not match the pinned SHA-256".into());
        }
        release::check_format(&self.head)?;
        self.file
            .sync_all()
            .map_err(|e| format!("cannot flush the download: {e}"))?;
        drop(self.file);
        atomicwrites::move_atomic(&self.partial.path, &self.destination)
            .map_err(|e| format!("cannot install without replacing an existing file: {e}"))?;
        self.partial.published = true;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sys::fs::tests::{grant_world_read, scratch};
    use std::io::Read;

    #[test]
    fn progress_counts_saved_bytes_once_per_percent_and_waits_for_eof() {
        let mut transfer = Progress::default();
        assert_eq!(transfer.advance(9, 1000), None);
        assert_eq!(transfer.advance(1, 1000), Some(1));
        assert_eq!(transfer.advance(9, 1000), None);
        assert_eq!(transfer.advance(980, 1000), Some(99));
        assert_eq!(transfer.advance(1, 1000), None);
        assert_eq!(transfer.written, 1000);
    }

    #[test]
    fn progress_does_not_round_up_or_overflow_on_the_last_chunk() {
        let mut transfer = Progress::default();
        assert_eq!(transfer.advance(usize::MAX - 1, usize::MAX), Some(99));
        assert_eq!(transfer.advance(1, usize::MAX), None);
    }

    fn executable_head() -> Vec<u8> {
        let mut bytes = Vec::new();
        File::open(std::env::current_exe().unwrap())
            .unwrap()
            .take(release::FORMAT_HEAD_MAX as u64)
            .read_to_end(&mut bytes)
            .unwrap();
        bytes
    }

    #[test]
    fn only_the_exact_pinned_windows_executable_is_published() {
        let root = scratch("tool-hash");
        let destination = root.join("bin/tool.exe");
        let bytes = executable_head();
        let digest = release::sha256(&bytes);
        let size = bytes.len() as u64;
        let mut corrupted = bytes.clone();
        *corrupted.last_mut().unwrap() ^= 1;
        for (body, expected, length, reason) in [
            (corrupted.as_slice(), digest.clone(), size, "SHA-256"),
            (bytes.as_slice(), digest.clone(), size + 1, "size"),
            (
                b"fake".as_slice(),
                release::sha256(b"fake"),
                4,
                "executable",
            ),
        ] {
            let mut stage = Stage::create(&destination).unwrap();
            stage.write(body).unwrap();
            let error = stage.publish(&expected, length).unwrap_err();
            assert!(error.contains(reason), "{error}");
            assert_eq!(fs::read_dir(root.join("bin")).unwrap().count(), 0);
        }
        let mut stage = Stage::create(&destination).unwrap();
        for chunk in bytes.chunks(29) {
            stage.write(chunk).unwrap();
        }
        assert!(!destination.exists());
        stage.publish(&digest, size).unwrap();
        assert_eq!(
            private::read_private(&destination, size).unwrap(),
            Some(bytes)
        );
        assert_eq!(fs::read_dir(root.join("bin")).unwrap().count(), 1);
    }

    #[test]
    fn reuse_requires_a_private_copy_with_the_pinned_contents() {
        let root = scratch("tool-reuse");
        let bin = root.join("bin");
        let destination = bin.join("omp.exe");
        let bytes = executable_head();
        let size = bytes.len() as u64;
        let digest = release::sha256(&bytes);
        assert!(!matches_pin(&destination, &digest, size));
        let mut stage = Stage::create(&destination).unwrap();
        stage.write(&bytes).unwrap();
        stage.publish(&digest, size).unwrap();
        assert!(matches_pin(&destination, &digest, size));
        assert!(!matches_pin(&destination, &digest, size + 1));
        assert!(!matches_pin(&destination, &release::sha256(b"bad"), size));
        grant_world_read(&bin);
        assert!(!matches_pin(&destination, &digest, size));
    }

    #[test]
    fn an_existing_tool_wins_even_if_it_arrives_during_the_download() {
        let root = scratch("tool-race");
        let destination = root.join("tool.exe");
        let bytes = executable_head();
        let mut stage = Stage::create(&destination).unwrap();
        stage.write(&bytes).unwrap();
        private::create_atomic(&destination, b"existing").unwrap();
        assert!(
            stage
                .publish(&release::sha256(&bytes), bytes.len() as u64)
                .is_err()
        );
        assert!(Stage::create(&destination).is_err());
        assert_eq!(fs::read(&destination).unwrap(), b"existing");
        assert_eq!(fs::read_dir(&root).unwrap().count(), 1);
    }

    #[test]
    fn cancellation_removes_the_partial_and_keeps_the_directory_private() {
        let root = scratch("tool-cancel");
        let bin = root.join("bin");
        let destination = bin.join("tool.exe");
        let mut stage = Stage::create(&destination).unwrap();
        stage.write(b"incomplete").unwrap();
        assert!(fs::rename(&bin, root.join("moved")).is_err());
        assert!(!destination.exists());
        drop(stage);
        assert_eq!(fs::read_dir(&bin).unwrap().count(), 0);
        grant_world_read(&bin);
        assert!(Stage::create(&destination).is_err());
        assert!(private::check_private_dir(&bin).is_err());
    }

    #[test]
    fn redirects_require_a_github_release_host_on_standard_https() {
        for base in [
            "https://github.com",
            "https://release-assets.githubusercontent.com",
        ] {
            assert!(github(&http::Base::parse(base).unwrap()));
        }
        for base in [
            "http://127.0.0.1",
            "https://github.com:8443",
            "https://github.com.example.org",
            "https://raw.githubusercontent.com",
        ] {
            assert!(!github(&http::Base::parse(base).unwrap()));
        }
    }
}
