//! Where Cataly keeps its files (DESIGN 11.2 and 8).

use std::ffi::OsString;
use std::fmt;
use std::path::{Path, PathBuf};

/// Longest socket path the platform accepts, in bytes without the terminating NUL.
#[cfg(target_os = "macos")]
const SOCKET_PATH_MAX: usize = 103;
#[cfg(all(unix, not(target_os = "macos")))]
const SOCKET_PATH_MAX: usize = 107;

/// Every path the hub and the command line use.
#[derive(Debug, Clone)]
pub(crate) struct Paths {
    /// `$XDG_CONFIG_HOME/cataly/config.toml`, with a platform-local default.
    pub(crate) config_file: PathBuf,
    /// `$XDG_STATE_HOME/cataly`, with a platform-local default.
    pub(crate) state_dir: PathBuf,
    /// `<state>/logs`: the hub log and the event log.
    pub(crate) logs_dir: PathBuf,
    /// `<state>/files`: job run output and spilled bodies.
    pub(crate) files_dir: PathBuf,
    /// `<state>/backup`: store copies taken before a migration.
    pub(crate) backup_dir: PathBuf,
    /// The directory holding the control socket.
    pub(crate) runtime_dir: PathBuf,
    /// `<runtime>/hub.sock` (the address marker used to derive the Windows pipe name).
    pub(crate) socket: PathBuf,
}

/// The environment does not allow a usable layout.
#[derive(Debug)]
pub(crate) enum PathError {
    InvalidSocket,
    #[cfg(unix)]
    NoHome,
    #[cfg(windows)]
    NoLocalAppData,
}

impl fmt::Display for PathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidSocket => f.write_str("CATALY_SOCKET is not a usable socket path"),
            #[cfg(unix)]
            Self::NoHome => f.write_str("HOME is not set to an absolute path"),
            #[cfg(windows)]
            Self::NoLocalAppData => f.write_str("LOCALAPPDATA is not set to an absolute path"),
        }
    }
}

impl Paths {
    /// Resolves the layout from the process environment.
    pub(crate) fn from_env() -> Result<Self, PathError> {
        #[cfg(unix)]
        let uid = super::own_uid();
        #[cfg(windows)]
        let uid = 0;
        Self::resolve(|key| std::env::var_os(key), uid)
    }

    /// Resolves the layout from an environment lookup; XDG values that are not absolute are ignored,
    /// as the XDG base directory rules require.
    pub(crate) fn resolve(
        get: impl Fn(&str) -> Option<OsString>,
        #[cfg(unix)] uid: u32,
        #[cfg(windows)] _uid: u32,
    ) -> Result<Self, PathError> {
        let absolute = |key: &str| get(key).map(PathBuf::from).filter(|p| p.is_absolute());
        let socket_override = absolute("CATALY_SOCKET");
        if let Some(socket) = &socket_override {
            check_socket_override(socket)?;
        }
        #[cfg(unix)]
        let (config_file, state_dir, runtime_dir) = {
            let home = absolute("HOME").ok_or(PathError::NoHome)?;
            let config_file = absolute("XDG_CONFIG_HOME")
                .unwrap_or_else(|| home.join(".config"))
                .join("cataly")
                .join("config.toml");
            let state_dir = absolute("XDG_STATE_HOME")
                .unwrap_or_else(|| home.join(".local").join("state"))
                .join("cataly");
            let runtime_dir = absolute("XDG_RUNTIME_DIR")
                .map(|dir| dir.join("cataly"))
                .filter(|dir| socket_fits(dir))
                .unwrap_or_else(|| PathBuf::from(format!("/tmp/cataly-{uid}")));
            (config_file, state_dir, runtime_dir)
        };
        #[cfg(windows)]
        let (config_file, state_dir, runtime_dir) = {
            // The installer's `%LOCALAPPDATA%\Cataly` is disposable program storage.
            let default = || {
                absolute("LOCALAPPDATA")
                    .map(|base| base.join("CatalyData"))
                    .ok_or(PathError::NoLocalAppData)
            };
            let config_dir = match absolute("XDG_CONFIG_HOME") {
                Some(base) => base.join("cataly"),
                None => default()?,
            };
            let state_dir = match absolute("XDG_STATE_HOME") {
                Some(base) => base.join("cataly"),
                None => default()?.join("state"),
            };
            let runtime_dir = match absolute("XDG_RUNTIME_DIR") {
                Some(base) => base.join("cataly"),
                None => match socket_override.as_deref().and_then(Path::parent) {
                    Some(dir) => dir.to_path_buf(),
                    None => default()?.join("runtime"),
                },
            };
            (config_dir.join("config.toml"), state_dir, runtime_dir)
        };
        let mut paths = Self::layout(config_file, state_dir, runtime_dir);
        // A process inside a session the hub started uses the hub's exact socket (DESIGN 8): the
        // hub's own runtime variables are not passed on to its children.
        if let Some(socket) = socket_override
            && let Some(dir) = socket.parent()
        {
            paths.runtime_dir = dir.to_path_buf();
            paths.socket = socket;
        }
        Ok(paths)
    }

    /// The same layout with the state directory at its real location (symlinks resolved; it must
    /// exist). The hub works from this, so every state path it records or hands to OMP is the one
    /// `canonicalize` reports: the resume check refuses a recorded transcript path that differs
    /// from its real location, and on macOS the temporary directories (`/tmp`, `/var/folders`) sit
    /// behind a symlink into `/private`.
    pub(crate) fn real_state(&self) -> std::io::Result<Self> {
        #[cfg(unix)]
        let state_dir = std::fs::canonicalize(&self.state_dir)?;
        #[cfg(windows)]
        let state_dir = super::fs::canonical_private_directory(&self.state_dir)?;
        let mut real = Self::layout(
            self.config_file.clone(),
            state_dir,
            self.runtime_dir.clone(),
        );
        real.socket.clone_from(&self.socket);
        Ok(real)
    }

    fn layout(config_file: PathBuf, state_dir: PathBuf, runtime_dir: PathBuf) -> Self {
        Self {
            config_file,
            logs_dir: state_dir.join("logs"),
            files_dir: state_dir.join("files"),
            backup_dir: state_dir.join("backup"),
            socket: runtime_dir.join("hub.sock"),
            runtime_dir,
            state_dir,
        }
    }

    /// `<state>/hub.lock`, the single-instance guard.
    pub(crate) fn lock_file(&self) -> PathBuf {
        self.state_dir.join("hub.lock")
    }

    /// `<state>/cataly.db`, the store.
    pub(crate) fn db_file(&self) -> PathBuf {
        self.state_dir.join("cataly.db")
    }

    /// `<state>/stall-exit`, written by the stall detector before it ends the process.
    pub(crate) fn stall_marker(&self) -> PathBuf {
        self.state_dir.join("stall-exit")
    }

    /// `<logs>/hub.log`.
    pub(crate) fn hub_log(&self) -> PathBuf {
        self.logs_dir.join("hub.log")
    }
}

#[cfg(unix)]
fn socket_fits(dir: &Path) -> bool {
    dir.join("hub.sock").as_os_str().len() <= SOCKET_PATH_MAX
}

/// An unusable explicit address must never redirect a session to another hub.
fn check_socket_override(path: &Path) -> Result<(), PathError> {
    // Path::file_name normalises away trailing separators and `/.`.
    let bytes = path.as_os_str().as_encoded_bytes();
    let last = bytes
        .rsplit(|b| *b == b'/' || (cfg!(windows) && *b == b'\\'))
        .next();
    if path.file_name().is_none() || matches!(last, Some(b"" | b".")) {
        return Err(PathError::InvalidSocket);
    }
    #[cfg(unix)]
    if bytes.len() > SOCKET_PATH_MAX || path.is_dir() {
        return Err(PathError::InvalidSocket);
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn env<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<OsString> + 'a {
        move |key| {
            pairs
                .iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| OsString::from(v))
        }
    }

    #[test]
    fn defaults_follow_home() {
        let p = Paths::resolve(env(&[("HOME", "/home/o")]), 1000).unwrap();
        assert_eq!(
            p.config_file,
            PathBuf::from("/home/o/.config/cataly/config.toml")
        );
        assert_eq!(p.state_dir, PathBuf::from("/home/o/.local/state/cataly"));
        assert_eq!(p.socket, PathBuf::from("/tmp/cataly-1000/hub.sock"));
        assert_eq!(
            p.db_file(),
            PathBuf::from("/home/o/.local/state/cataly/cataly.db")
        );
    }

    #[test]
    fn xdg_overrides_and_relative_values_ignored() {
        let p = Paths::resolve(
            env(&[
                ("HOME", "/home/o"),
                ("XDG_CONFIG_HOME", "/c"),
                ("XDG_STATE_HOME", "relative"),
                ("XDG_RUNTIME_DIR", "/run/user/1000"),
            ]),
            1000,
        )
        .unwrap();
        assert_eq!(p.config_file, PathBuf::from("/c/cataly/config.toml"));
        assert_eq!(p.state_dir, PathBuf::from("/home/o/.local/state/cataly"));
        assert_eq!(p.socket, PathBuf::from("/run/user/1000/cataly/hub.sock"));
    }

    #[test]
    fn long_runtime_dir_falls_back_to_tmp() {
        let long = format!("/{}", "x".repeat(120));
        let p = Paths::resolve(env(&[("HOME", "/h"), ("XDG_RUNTIME_DIR", &long)]), 7).unwrap();
        assert_eq!(p.runtime_dir, PathBuf::from("/tmp/cataly-7"));
    }

    #[test]
    fn a_session_uses_the_hubs_exact_socket() {
        let p = Paths::resolve(
            env(&[
                ("HOME", "/h"),
                ("XDG_RUNTIME_DIR", "/run/user/7"),
                ("CATALY_SOCKET", "/run/hub/x.sock"),
            ]),
            7,
        )
        .unwrap();
        assert_eq!(p.socket, PathBuf::from("/run/hub/x.sock"));
        assert_eq!(p.runtime_dir, PathBuf::from("/run/hub"));
        let relative =
            Paths::resolve(env(&[("HOME", "/h"), ("CATALY_SOCKET", "x.sock")]), 7).unwrap();
        assert_eq!(relative.socket, PathBuf::from("/tmp/cataly-7/hub.sock"));
        let long_sock = format!("/{}/hub.sock", "x".repeat(120));
        for invalid in ["/", "/tmp/.", "/tmp/..", "/run/hub/", long_sock.as_str()] {
            let result = Paths::resolve(
                env(&[
                    ("HOME", "/h"),
                    ("XDG_RUNTIME_DIR", "/run/user/7"),
                    ("CATALY_SOCKET", invalid),
                ]),
                7,
            );
            assert!(matches!(result, Err(PathError::InvalidSocket)), "{invalid}");
        }
    }

    #[test]
    fn missing_home_is_refused() {
        assert!(Paths::resolve(env(&[]), 1).is_err());
    }

    #[test]
    fn real_state_resolves_a_symlinked_state_directory() {
        let scratch = crate::sys::fs::tests::scratch("paths");
        let real = std::fs::canonicalize(&*scratch).unwrap().join("real");
        std::fs::create_dir(&real).unwrap();
        std::os::unix::fs::symlink(&real, scratch.join("link")).unwrap();
        let home = scratch.join("home");
        let state = scratch.join("link");
        let p = Paths::resolve(
            env(&[
                ("HOME", home.to_str().unwrap()),
                ("XDG_STATE_HOME", state.to_str().unwrap()),
            ]),
            1,
        )
        .unwrap();
        std::fs::create_dir(&p.state_dir).unwrap();
        let r = p.real_state().unwrap();
        assert_eq!(r.state_dir, real.join("cataly"));
        assert_eq!(r.logs_dir, real.join("cataly/logs"));
        assert_eq!(r.db_file(), real.join("cataly/cataly.db"));
        assert_eq!((r.config_file, r.socket), (p.config_file, p.socket));
    }
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;

    #[test]
    fn windows_defaults_keep_program_and_owner_data_separate() {
        let paths = Paths::resolve(
            |name| (name == "LOCALAPPDATA").then(|| OsString::from(r"C:\Users\o\AppData\Local")),
            0,
        )
        .unwrap();
        assert_eq!(
            paths.config_file,
            Path::new(r"C:\Users\o\AppData\Local\CatalyData\config.toml")
        );
        assert_eq!(
            paths.db_file(),
            Path::new(r"C:\Users\o\AppData\Local\CatalyData\state\cataly.db")
        );
        assert_eq!(
            paths.socket,
            Path::new(r"C:\Users\o\AppData\Local\CatalyData\runtime\hub.sock")
        );
    }

    #[test]
    fn windows_honors_absolute_xdg_and_exact_session_address_marker() {
        let paths = Paths::resolve(
            |name| match name {
                "XDG_CONFIG_HOME" => Some(r"D:\config".into()),
                "XDG_STATE_HOME" => Some("relative".into()),
                "XDG_RUNTIME_DIR" => Some(r"D:\runtime".into()),
                "LOCALAPPDATA" => Some(r"C:\local".into()),
                "CATALY_SOCKET" => Some(r"D:\session\hub.sock".into()),
                _ => None,
            },
            0,
        )
        .unwrap();
        assert_eq!(
            paths.config_file,
            Path::new(r"D:\config\cataly\config.toml")
        );
        assert_eq!(paths.state_dir, Path::new(r"C:\local\CatalyData\state"));
        assert_eq!(paths.runtime_dir, Path::new(r"D:\session"));
        assert_eq!(paths.socket, Path::new(r"D:\session\hub.sock"));
    }
}
