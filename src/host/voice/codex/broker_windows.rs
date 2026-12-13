//! Launch only a native CLI from a known user installation, never a PATH or npm shim.

use std::fs::File;
use std::os::windows::fs::{MetadataExt as _, OpenOptionsExt as _};

use super::{Command, OsString, Path, PathBuf, PrivateCwd, app_server};
use crate::sys::fs;

fn executable(path: &Path) -> Option<(PathBuf, Vec<File>)> {
    const FILE_SHARE_READ: u32 = 1;
    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;

    // Hold the real parent directories and the checked image against replacement through spawn.
    let (path, mut pins) = fs::windows_transcript_path(path).ok()?;
    let file = File::options()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(&path)
        .ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return None;
    }
    fs::check_transcript_handle(&file).ok()?;
    pins.push(file);
    Some((path, pins))
}

/// The PowerShell installer exposes a junction to `current`, itself a junction.
/// Read its selection but launch only a pinned real path inside our releases directory.
fn standalone(home: &Path) -> Option<PathBuf> {
    let root = home.join(r"packages\standalone");
    let (current, _pins) = fs::windows_transcript_path(&root.join("current")).ok()?;
    let target = std::fs::read_link(current).ok()?;
    let name = target.file_name()?;
    if !name.to_str()?.ends_with("-x86_64-pc-windows-msvc") {
        return None;
    }
    let releases = root.join("releases");
    let parent = target.parent()?;
    if parent != releases && parent != root.canonicalize().ok()?.join("releases") {
        return None;
    }
    Some(releases.join(name))
}

pub(super) fn broker_command(
    mut env_value: impl FnMut(&str) -> Option<OsString>,
) -> Result<(Command, PrivateCwd, Vec<File>), &'static str> {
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
    if let Some(release) = standalone(&home) {
        candidates.push(release.join(r"bin\codex.exe"));
        candidates.push(release.join("codex.exe"));
    }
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
    let (codex, pins) = candidates.iter().find_map(|path| executable(path)).ok_or(
        "No trusted native Codex CLI installation found. Install @openai/codex globally \
             for the Windows user running Cataly, then run codex login.",
    )?;
    let cwd = PrivateCwd::create(&local)?;
    let mut command = app_server(&codex);
    command
        .env("USERPROFILE", &profile)
        .env("HOME", profile)
        .env("LOCALAPPDATA", local)
        .env("SystemRoot", system)
        .env("TEMP", &cwd.0)
        .env("TMP", &cwd.0);
    if let Some(roaming) = roaming {
        command.env("APPDATA", roaming);
    }
    if let Some(home) = codex_home {
        command.env("CODEX_HOME", home);
    }
    Ok((command, cwd, pins))
}
