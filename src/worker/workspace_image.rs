//! The macOS worker's private, on-demand copy of its serving executable.

use std::fs::{File, Permissions};
use std::io::{self, Read as _, Seek as _, Write as _};
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::sync::Arc;

use tokio::sync::Mutex;

use super::random_token;
use crate::sys::fs as private;

pub(in crate::worker) struct Image(Result<Arc<Mutex<Captured>>, String>);

struct Captured {
    source: File,
    pinned: Option<Pinned>,
}

impl Image {
    /// Hold the image open before serving any requests. Package switches can retarget or
    /// remove its pathname, but the descriptor keeps the original bytes readable.
    pub(in crate::worker) fn capture() -> Self {
        Self(
            std::env::current_exe()
                .and_then(|path| Self::open(&path))
                .map_err(|e| format!("opening the serving worker executable: {e}")),
        )
    }

    fn open(path: &Path) -> io::Result<Arc<Mutex<Captured>>> {
        let source = File::open(path)?;
        Ok(Arc::new(Mutex::new(Captured {
            source,
            pinned: None,
        })))
    }

    pub(in crate::worker) fn capture_error(&self) -> Option<&str> {
        self.0.as_ref().err().map(String::as_str)
    }

    pub(in crate::worker) async fn program(&self, root: &Path) -> Result<String, String> {
        let source = self.0.as_ref().map_err(Clone::clone)?;
        let mut captured = Arc::clone(source).lock_owned().await;
        if let Some(pinned) = &captured.pinned {
            if std::fs::symlink_metadata(&pinned.path).is_ok_and(|m| m.is_file()) {
                return Ok(pinned.path.clone());
            }
            captured.pinned = None;
        }
        // The hub can write under its worker root. Keep the verifier in the private parent,
        // alongside the hub roots, with a distinct name for each serving process.
        let parent = root
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .ok_or("worker root has no parent")?
            .to_owned();
        tokio::task::spawn_blocking(move || {
            let pinned = Pinned::create(&parent, &mut captured.source)
                .map_err(|e| format!("pinning the serving worker executable: {e}"))?;
            let path = pinned.path.clone();
            captured.pinned = Some(pinned);
            Ok(path)
        })
        .await
        .map_err(|e| format!("pinning the serving worker executable: {e}"))?
    }
}

struct Pinned {
    path: String,
}

impl Pinned {
    fn create(parent: &Path, source: &mut File) -> io::Result<Self> {
        private::check_private_dir(parent).map_err(io::Error::other)?;
        let token = random_token().map_err(|_| io::Error::other("generating verifier name"))?;
        let path = parent
            .join(format!(".workspace-verifier-{token}"))
            .into_os_string()
            .into_string()
            .map_err(|_| io::Error::other("worker executable path is not UTF-8"))?;
        let mut destination =
            private::create_private(Path::new(&path)).map_err(io::Error::other)?;
        let pinned = Self { path };
        // macOS does not execute a regular file through /dev/fd. Copy from the held descriptor,
        // including the embedded code signature, and make the private file executable.
        let len = source.metadata()?.len();
        source.rewind()?;
        if io::copy(&mut source.take(len), &mut destination)? != len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "worker executable shrank",
            ));
        }
        destination.flush()?;
        destination.set_permissions(Permissions::from_mode(0o500))?;
        Ok(pinned)
    }
}

impl Drop for Pinned {
    fn drop(&mut self) {
        if let Err(e) = std::fs::remove_file(&self.path)
            && e.kind() != io::ErrorKind::NotFound
        {
            crate::log::warn("worker workspace executable not removed", &[("error", &e)]);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn workspace_launch_uses_the_captured_image_after_switch_and_unlink() {
        let parent = private::tests::scratch("workspace-verifier-image");
        let root = parent.join("123456");
        private::ensure_private_dir(&root).unwrap();
        let original = parent.join("original");
        std::fs::write(&original, "#!/bin/sh\nprintf 'original image\\n'\n").unwrap();
        private::tests::make_executable(&original);
        let replacement = parent.join("replacement");
        std::fs::write(&replacement, "#!/bin/sh\nprintf 'replacement image\\n'\n").unwrap();
        private::tests::make_executable(&replacement);
        let command = parent.join("cataly");
        std::os::unix::fs::symlink(&original, &command).unwrap();
        let image = Image(Ok(Image::open(&command).unwrap()));

        let switched = parent.join("switched");
        std::os::unix::fs::symlink(&replacement, &switched).unwrap();
        std::fs::rename(switched, command).unwrap();
        std::fs::remove_file(original).unwrap();
        let program = image.program(&root).await.unwrap();
        let ran = std::process::Command::new(program).output().unwrap();

        assert!(ran.status.success());
        assert_eq!(ran.stdout, b"original image\n");
    }

    #[tokio::test]
    async fn workspace_launch_repins_missing_executable_and_guards_empty_parent() {
        let parent = private::tests::scratch("workspace-verifier-repin");
        let root = parent.join("123456");
        private::ensure_private_dir(&root).unwrap();
        let original = parent.join("original");
        std::fs::write(&original, "#!/bin/sh\nprintf 'pinned image\\n'\n").unwrap();
        private::tests::make_executable(&original);
        let image = Image(Ok(Image::open(&original).unwrap()));
        std::fs::remove_file(&original).unwrap();

        let err = image.program(Path::new("bare-relative")).await.unwrap_err();
        assert_eq!(err, "worker root has no parent");

        let first = image.program(&root).await.unwrap();
        std::fs::remove_file(&first).unwrap();

        let second = image.program(&root).await.unwrap();
        let ran = std::process::Command::new(&second).output().unwrap();
        assert!(ran.status.success());
        assert_eq!(ran.stdout, b"pinned image\n");
    }
}
