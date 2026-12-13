//! Launch only a native CLI from a known user installation, never a PATH or npm shim.

use std::fs::File;
use std::io::{self, Read as _};
use std::os::windows::fs::{MetadataExt as _, OpenOptionsExt as _};

use super::{Command, OsString, Path, PathBuf, PrivateCwd, cli, codex_signed_in, env};
use crate::sys::{fs, release};

fn executable(path: &Path) -> io::Result<(PathBuf, Vec<File>)> {
    const FILE_SHARE_READ: u32 = 1;
    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;

    // Hold the real parent directories and the checked image against replacement through spawn.
    let (path, mut pins) = fs::windows_transcript_path(path)?;
    let file = File::options()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(&path)?;
    let meta = file.metadata()?;
    if !meta.is_file() || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    fs::check_transcript_handle(&file)?;
    let mut head = Vec::new();
    (&file)
        .take(release::FORMAT_HEAD_MAX as u64)
        .read_to_end(&mut head)?;
    release::check_format(&head).map_err(|_| io::ErrorKind::InvalidData)?;
    pins.push(file);
    Ok((path, pins))
}

/// The PowerShell installer exposes a junction to `current`, itself a junction.
/// Read its selection but launch only a pinned real path inside our releases directory.
fn standalone(home: &Path) -> io::Result<PathBuf> {
    let root = home.join(r"packages\standalone");
    let (current, _pins) = fs::windows_transcript_path(&root.join("current"))?;
    let target = std::fs::read_link(current)?;
    let name = target
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .filter(|name| name.ends_with("-x86_64-pc-windows-msvc"))
        .ok_or(io::ErrorKind::InvalidData)?;
    let releases = root.join("releases");
    let parent = target.parent().ok_or(io::ErrorKind::InvalidData)?;
    if parent != releases && parent != root.canonicalize()?.join("releases") {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(releases.join(name))
}

pub(super) struct Installation {
    codex: PathBuf,
    pins: Vec<File>,
    profile: PathBuf,
    local: PathBuf,
    system: PathBuf,
    roaming: Option<PathBuf>,
    codex_home: Option<PathBuf>,
}

pub(super) fn discover(
    mut env_value: impl FnMut(&str) -> Option<OsString>,
) -> Result<Option<Installation>, &'static str> {
    let mut absolute = |key| {
        env_value(key)
            .map(|value| {
                let path = Path::new(&value);
                if !path.is_absolute() {
                    return Err("Codex managed-login paths must be absolute");
                }
                fs::windows_local_path(path).map_err(|_| "Invalid local Codex managed-login path")
            })
            .transpose()
    };
    let profile = absolute("USERPROFILE")?.ok_or("Codex voice requires USERPROFILE")?;
    let local = absolute("LOCALAPPDATA")?.ok_or("Codex voice requires LOCALAPPDATA")?;
    let roaming = absolute("APPDATA")?;
    let system = absolute("SystemRoot")?.ok_or("Codex voice requires SystemRoot")?;
    let codex_home = absolute("CODEX_HOME")?;

    let mut candidates = vec![
        profile.join(r".local\bin\codex.exe"),
        profile.join(r".codex\bin\codex.exe"),
        local.join(r"Programs\OpenAI\Codex\bin\codex.exe"),
        local.join(r"Codex\bin\codex.exe"),
        local.join(r"Programs\Codex\bin\codex.exe"),
        local.join(r"Programs\Codex\codex.exe"),
    ];
    let home = codex_home.clone().unwrap_or_else(|| profile.join(".codex"));
    // An existing selection without a usable image is a broken install, not permission
    // to install another CLI. Keep looking for a trusted candidate in the usual order.
    let mut blocked = match standalone(&home) {
        Ok(release) => {
            candidates.push(release.join(r"bin\codex.exe"));
            candidates.push(release.join("codex.exe"));
            true
        }
        Err(error) => error.kind() != io::ErrorKind::NotFound,
    };
    let npm = absolute("NPM_CONFIG_PREFIX")?;
    let bun = absolute("BUN_INSTALL")?.unwrap_or_else(|| profile.join(".bun"));
    for prefix in [
        npm,
        roaming.as_ref().map(|dir| dir.join("npm")),
        Some(bun.join(r"install\global")),
    ]
    .into_iter()
    .flatten()
    {
        let scope = prefix.join(r"node_modules\@openai");
        // npm can nest or hoist the platform alias. New CLI bundles put the
        // executable in bin, while earlier releases used a codex subdirectory.
        for package in [
            scope.join(r"codex\node_modules\@openai\codex-win32-x64"),
            scope.join("codex-win32-x64"),
        ] {
            let vendor = package.join(r"vendor\x86_64-pc-windows-msvc");
            candidates.push(vendor.join(r"bin\codex.exe"));
            candidates.push(vendor.join(r"codex\codex.exe"));
        }
    }
    for path in candidates {
        match executable(&path) {
            Ok((codex, pins)) => {
                return Ok(Some(Installation {
                    codex,
                    pins,
                    profile,
                    local,
                    system,
                    roaming,
                    codex_home,
                }));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => blocked = true,
        }
    }
    if blocked {
        return Err(
            "The existing Codex installation is unusable or cannot be trusted. Repair it before continuing.",
        );
    }
    Ok(None)
}

/// Only a missing native installation permits Setup to install Codex.
pub(crate) fn codex_installed() -> Result<bool, String> {
    Ok(discover(|key| env::var_os(key))?.is_some())
}

pub(super) fn command(
    env_value: impl FnMut(&str) -> Option<OsString>,
    build: fn(&Path) -> Command,
) -> Result<(Command, PrivateCwd, Vec<File>), &'static str> {
    let install = discover(env_value)?.ok_or("No trusted native Codex CLI installation found")?;
    let cwd = PrivateCwd::create(&install.local)?;
    let mut command = build(&install.codex);
    command
        .env("USERPROFILE", &install.profile)
        .env("HOME", install.profile)
        .env("LOCALAPPDATA", install.local)
        .env("SystemRoot", install.system)
        .env("TEMP", &cwd.0)
        .env("TMP", &cwd.0);
    if let Some(roaming) = install.roaming {
        command.env("APPDATA", roaming);
    }
    if let Some(home) = install.codex_home {
        command.env("CODEX_HOME", home);
    }
    Ok((command, cwd, install.pins))
}

pub(super) fn login_command(
    env_value: impl FnMut(&str) -> Option<OsString>,
) -> Result<(Command, PrivateCwd, Vec<File>), &'static str> {
    let (mut command, cwd, pins) = command(env_value, cli)?;
    // With no flags, Codex opens the ChatGPT OAuth flow in the default browser.
    command.arg("login").current_dir(&cwd.0);
    Ok((command, cwd, pins))
}

/// Let the native CLI own browser authentication, then confirm the resulting voice login.
pub(crate) async fn codex_sign_in() -> Result<(), String> {
    let (command, _cwd, _pins) = login_command(|key| env::var_os(key))?;
    crate::sys::command::browser_login(command).await?;
    if !codex_signed_in().await? {
        return Err("Codex did not finish signing in to ChatGPT".into());
    }
    Ok(())
}
