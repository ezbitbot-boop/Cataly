//! Windows uses a stable command facade and one atomically published version pointer. An
//! executing PE image is never replaced, and a standard user needs no symlink privilege.

use std::ffi::OsStr;
use std::fs;
use std::io::{ErrorKind, Read};
use std::os::windows::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};

use serde::{Deserialize, Serialize};

use super::windows_path;
use super::{
    BINARY, Behind, EXTENSION, Layout, RUNTIME_SYNCED, Record, Staged, copy_hashed, ensure_dir,
    fresh_staging, running_exe, verify_files,
};
use crate::sys::fs::{
    canonical_private_directory, check_private_dir, create_atomic, create_private,
    open_checked_private, pin_workspace_dir, read_private, write_atomic,
};
use crate::sys::lock::{self, LockOutcome};
use crate::sys::release::{self, BINARY_MAX, EXTENSION_MAX, TARGET};
use crate::sys::tree::make_writable_and_remove;

const ENTRIES: &str = "entrypoints.json";
const NATIVE_ROOT: &str = "cataly-install";
const NATIVE_MAGIC: &[u8] = b"Cataly Windows program folder v1\n";
const RETIRING: &str = "uninstalling";
const ENTRY_MAX: u64 = 64 * 1024;
const PROGRAM_ENTRIES: [&str; 12] = [
    "bin",
    "versions",
    "records",
    "staging",
    "current",
    "lock",
    "service",
    "silenced",
    ENTRIES,
    NATIVE_ROOT,
    RETIRING,
    windows_path::RECEIPT,
];

#[derive(Deserialize, Serialize)]
struct Entries {
    // A facade is never upgraded in place. Each invocation goes to the active release instead.
    launcher_version: String,
    launcher_sha256: String,
    extension: PathBuf,
}

pub(crate) fn layout(prefix: Option<&Path>) -> Result<Layout, String> {
    let root = match prefix {
        Some(path) if path.is_absolute() && path.parent().is_some() => path.to_path_buf(),
        Some(path) => {
            return Err(format!(
                "{} is not an absolute program folder",
                path.display()
            ));
        }
        None => std::env::var_os("LOCALAPPDATA")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .ok_or("LOCALAPPDATA is not set to an absolute path")?
            .join("Cataly"),
    };
    let extension = crate::omp::extension::link()?;
    Ok(Layout {
        command: root.join("bin").join(BINARY),
        root,
        extension,
        package: None,
    })
}

/// The installed binary's own root, even when it is not the current version.
pub(super) fn running_root() -> Option<PathBuf> {
    let exe = running_exe().ok()?;
    let exe = fs::canonicalize(&exe).unwrap_or(exe);
    let version = exe.parent()?;
    let versions = version.parent()?;
    let root = versions.parent()?;
    if exe.file_name()? != BINARY
        || versions.file_name()? != "versions"
        || release::Version::parse(version.file_name()?.to_str()?).is_none()
        || (exe.exists() && !root.join(ENTRIES).exists())
    {
        return None;
    }
    Some(root.to_path_buf())
}

fn entries(layout: &Layout) -> Result<Option<Entries>, String> {
    let path = layout.root.join(ENTRIES);
    read_private(&path, ENTRY_MAX)
        .map_err(|e| e.to_string())?
        .map(|bytes| {
            let receipt: Entries =
                serde_json::from_slice(&bytes).map_err(|e| format!("{}: {e}", path.display()))?;
            if !receipt.extension.is_absolute()
                || receipt.extension.file_name() != Some(OsStr::new(EXTENSION))
                || release::Version::parse(&receipt.launcher_version).is_none()
            {
                return Err(format!("{} is not an entrypoint receipt", path.display()));
            }
            Ok(receipt)
        })
        .transpose()
}

fn pointer_conflict(layout: &Layout, why: impl std::fmt::Display) -> String {
    format!(
        "{why}; {} must be a private version file. Run Cataly Setup. If still blocked, inspect and move only `current` outside the program folder, then rerun Setup. Keep CatalyData.",
        layout.current().display()
    )
}

pub(super) fn current(layout: &Layout) -> Result<Option<String>, String> {
    read_private(&layout.current(), 1024)
        .map_err(|e| pointer_conflict(layout, e))?
        .map(|bytes| {
            let version = String::from_utf8(bytes).map_err(|e| e.to_string())?;
            if release::Version::parse(&version).is_none() {
                return Err(format!(
                    "{} does not name a release",
                    layout.current().display()
                ));
            }
            Ok(version)
        })
        .transpose()
}

pub(super) fn ensure_active_layout(layout: &Layout) -> Result<(), String> {
    ensure_not_retiring(layout)?;
    current(layout).map(drop)
}

fn ensure_not_retiring(layout: &Layout) -> Result<(), String> {
    if read_private(&layout.root.join(RETIRING), 256)
        .map_err(|e| e.to_string())?
        .is_some()
    {
        return Err(format!(
            "uninstall has been scheduled for {}; finish it with `cataly uninstall`",
            layout.root.display()
        ));
    }
    Ok(())
}

/// The only extra entry a fresh install may encounter is a checked empty `current` directory.
/// Write the receipt before staging so an interrupted install is still identifiable.
fn native_root(layout: &Layout, empty_current: bool) -> Result<bool, String> {
    let path = layout.root.join(NATIVE_ROOT);
    match read_private(&path, 256).map_err(|e| e.to_string())? {
        Some(bytes) if bytes == NATIVE_MAGIC => return Ok(true),
        Some(_) => {
            return Err(format!(
                "{} is not a Windows program receipt",
                path.display()
            ));
        }
        None => {}
    }
    let dir = match fs::read_dir(&layout.root) {
        Ok(dir) => dir,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(format!("{}: {e}", layout.root.display())),
    };
    for entry in dir {
        let entry = entry.map_err(|e| e.to_string())?;
        let name = entry.file_name();
        if name != "lock"
            && !(empty_current && name == "current")
            && !name
                .to_str()
                .is_some_and(|name| atomic_temp(NATIVE_ROOT, name))
        {
            return Err(format!(
                "{} is not an empty Cataly program folder; choose another --prefix",
                layout.root.display()
            ));
        }
    }
    Ok(false)
}

fn atomic_temp(target: &str, name: &str) -> bool {
    let stem = name
        .strip_prefix(&format!(".{target}."))
        .and_then(|name| name.strip_suffix(".tmp"));
    stem.and_then(|stem| stem.split_once('.'))
        .is_some_and(|(pid, counter)| {
            !pid.is_empty()
                && !counter.is_empty()
                && pid
                    .bytes()
                    .chain(counter.bytes())
                    .all(|n| n.is_ascii_digit())
        })
}

/// Pin the actual directory while listing it. A link, junction, shared directory or file
/// cannot qualify. A nonempty copy must also match a release before it can be moved.
fn release_folder(path: &Path) -> Result<(fs::File, bool), String> {
    let path = canonical_private_directory(path).map_err(|e| e.to_string())?;
    let pin = pin_workspace_dir(&path, false).map_err(|e| e.to_string())?;
    let mut empty = true;
    for entry in fs::read_dir(path).map_err(|e| e.to_string())? {
        let name = entry.map_err(|e| e.to_string())?.file_name();
        if name != BINARY && name != EXTENSION {
            return Err("the folder contains unrelated files".into());
        }
        empty = false;
    }
    Ok((pin, empty))
}

fn install_root(layout: &Layout) -> Result<bool, String> {
    ensure_not_retiring(layout)?;
    if let Err(problem) = current(layout) {
        let (_pin, empty) =
            release_folder(&layout.current()).map_err(|reason| format!("{problem} ({reason})"))?;
        return native_root(layout, empty).map_err(|reason| pointer_conflict(layout, reason));
    }
    native_root(layout, false)
}

pub(super) fn claim_native_root(layout: &Layout) -> Result<(), String> {
    if !install_root(layout)? {
        create_atomic(&layout.root.join(NATIVE_ROOT), NATIVE_MAGIC).map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn check_file(path: &Path) -> Result<(), String> {
    open_checked_private(path)
        .map_err(|e| e.to_string())?
        .map(drop)
        .ok_or_else(|| format!("{} is missing", path.display()))
}

pub(super) fn hash_if_present(path: &Path, cap: u64) -> Result<Option<String>, String> {
    open_checked_private(path)
        .map_err(|e| e.to_string())?
        .map(|file| hash_file(path, file, cap))
        .transpose()
}

fn hash_file(path: &Path, file: fs::File, cap: u64) -> Result<String, String> {
    let mut reader = file.take(cap + 1);
    let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
    let mut buf = vec![0; 64 * 1024];
    loop {
        let n = reader
            .read(&mut buf)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        if n == 0 {
            break;
        }
        hash.update(buf.get(..n).unwrap_or_default());
    }
    if reader.limit() == 0 {
        return Err(format!("{} exceeds {cap} bytes", path.display()));
    }
    Ok(crate::sys::hex(hash.finish().as_ref()))
}

fn foreign(path: &Path) -> String {
    format!(
        "{} exists and is not Cataly's entrypoint; move it away first",
        path.display()
    )
}

fn absent(path: &Path) -> Result<(), String> {
    match fs::symlink_metadata(path) {
        Ok(_) => Err(foreign(path)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("{}: {e}", path.display())),
    }
}

fn owns_extension(layout: &Layout, hash: &str) -> bool {
    layout
        .read_records()
        .iter()
        .any(|r| r.extension_sha256 == hash)
}

/// Only the signed installer can repair an obstructed pointer. Hub, service and rollback
/// callers still require the ordinary pointer checks.
pub(crate) fn check_install_links(layout: &Layout) -> Result<(), String> {
    install_root(layout)?;
    check_entrypoints(layout)
}

pub(crate) fn check_links(layout: &Layout) -> Result<(), String> {
    ensure_active_layout(layout)?;
    native_root(layout, false)?;
    check_entrypoints(layout)
}

fn check_entrypoints(layout: &Layout) -> Result<(), String> {
    match entries(layout)? {
        None => {
            absent(&layout.command)?;
            absent(&layout.extension)
        }
        Some(e) => {
            if hash_if_present(&layout.command, BINARY_MAX)?
                .is_some_and(|hash| hash != e.launcher_sha256)
            {
                return Err(foreign(&layout.command));
            }
            if hash_if_present(&e.extension, EXTENSION_MAX)?
                .is_some_and(|hash| !owns_extension(layout, &hash))
            {
                return Err(foreign(&e.extension));
            }
            Ok(())
        }
    }
}

/// A signed candidate can restore only the two private leaves owned by this exact receipt.
/// Validate both before publishing either. Never move the folder or replace a healthy image:
/// an installed invocation can be running from it even when the extension is damaged.
fn repair_version(layout: &Layout, old: &Record, staged: &Staged) -> Result<(), String> {
    let candidate = &staged.record;
    if old.version != candidate.version
        || old.target != TARGET
        || old.commit != candidate.commit
        || old.binary_sha256 != candidate.binary_sha256
        || old.extension_sha256 != candidate.extension_sha256
    {
        return Err(format!(
            "version {} does not match the signed release; nothing changed",
            old.version
        ));
    }
    check_private_dir(&layout.records()).map_err(|e| e.to_string())?;
    ensure_dir(&layout.versions(), 0o700)?;
    let versions = canonical_private_directory(&layout.versions()).map_err(|e| e.to_string())?;
    let _parent = pin_workspace_dir(&versions, true).map_err(|e| e.to_string())?;
    let dir = versions.join(&old.version);
    ensure_dir(&dir, 0o700)?;
    let _pin = pin_workspace_dir(&dir, true).map_err(|e| e.to_string())?;

    let mut repairs = Vec::new();
    for (name, want, cap) in old.files().into_iter().rev() {
        let dest = dir.join(name);
        let existing = open_checked_private(&dest).map_err(|e| e.to_string())?;
        let replace = existing.is_some();
        if let Some(file) = existing
            && file.metadata().map_err(|e| e.to_string())?.len() <= cap
            && hash_file(&dest, file, cap)? == want
        {
            continue;
        }
        let source = staged.dir.join(name);
        if hash_if_present(&source, cap)?.as_deref() != Some(want) {
            return Err(format!("{} does not match its record", source.display()));
        }
        repairs.push((source, dest, replace));
    }
    if repairs.is_empty() {
        return Ok(());
    }
    // Publish the executable last. A failed or interrupted repair never removes a working
    // file or points at staging; each completed rename installs the original signed bytes.
    for (source, dest, replace) in repairs {
        if replace {
            atomicwrites::replace_atomic(&source, &dest)
        } else {
            atomicwrites::move_atomic(&source, &dest)
        }
        .map_err(|e| format!("{}: {e}", dest.display()))?;
    }
    verify_files(layout, old)
}

/// Reuse a receipt without changing its role or provenance. An interruption after a fresh
/// rename but before its receipt can leave an unclaimed folder: adopt only an exact copy.
pub(crate) fn place(layout: &Layout, staged: Staged) -> Result<Record, String> {
    let version = &staged.record.version;
    if let Some(old) = layout.record(version) {
        let result = repair_version(layout, &old, &staged);
        staged.discard();
        return result.map(|()| old);
    }
    if current(layout)?.as_deref() == Some(version.as_str())
        || open_checked_private(&layout.record_file(version))
            .map_err(|e| e.to_string())?
            .is_some()
    {
        return Err(format!("version {version} has no trusted record"));
    }
    ensure_dir(&layout.versions(), 0o700)?;
    let dest = layout.version_dir(version);
    match fs::symlink_metadata(&dest) {
        Ok(_) => {
            let (_pin, _) = release_folder(&dest)?;
            verify_files(layout, &staged.record)?;
            make_writable_and_remove(&staged.dir)?;
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {
            atomicwrites::move_atomic(&staged.dir, &dest)
                .map_err(|e| format!("{}: {e}", dest.display()))?;
        }
        Err(e) => return Err(format!("{}: {e}", dest.display())),
    }
    layout.write_record(&staged.record)?;
    Ok(staged.record)
}

/// Under the install lock, after signature and payload checks. Never let a lost pointer turn
/// an update into a first install, bypassing version, OMP and store compatibility checks.
pub(crate) fn repair_current(layout: &Layout, staged: &Staged) -> Result<Option<PathBuf>, String> {
    let candidate = &staged.record;
    let folder = match current(layout) {
        Ok(Some(_)) => return Ok(None),
        // A crash after the backup rename can leave a missing pointer in an installed
        // tree. Require the same receipts and downgrade checks as a blocked pointer.
        Ok(None) if entries(layout)?.is_none() => return Ok(None),
        Ok(None) => None,
        Err(problem) => Some(release_folder(&layout.current()).map_err(|_| problem)?),
    };
    let records = layout.read_records();
    let mut selected = records.iter().filter(|r| r.role == "current");
    let old = match (
        selected.next(),
        selected.next(),
        entries(layout)?,
        records.as_slice(),
    ) {
        (Some(active), None, Some(_), _) => Some(active),
        (None, None, None, _) => None,
        // A crash after publishing the facade but before settling the first install leaves
        // one kept record. Reinstalling that exact signed release can finish activation.
        (None, None, Some(_), [r]) if r.role == "kept" && r.version == candidate.version => Some(r),
        _ => return Err(pointer_conflict(layout, "no unambiguous active release")),
    };
    let path = layout.current();
    if matches!(folder, Some((_, false))) {
        let binary = hash_if_present(&path.join(BINARY), BINARY_MAX)
            .map_err(|e| pointer_conflict(layout, e))?;
        let bridge = hash_if_present(&path.join(EXTENSION), EXTENSION_MAX)
            .map_err(|e| pointer_conflict(layout, e))?;
        if !records.iter().chain([candidate]).any(|r| {
            r.target == TARGET
                && binary.as_ref() == Some(&r.binary_sha256)
                && bridge.as_ref() == Some(&r.extension_sha256)
        }) {
            return Err(pointer_conflict(
                layout,
                "the folder is not a known Cataly release",
            ));
        }
    }
    if let Some(old) = old {
        if old.target != TARGET
            || release::Version::parse(&candidate.version) < release::Version::parse(&old.version)
        {
            return Err(pointer_conflict(
                layout,
                "the release does not match this installation",
            ));
        }
        if old.version == candidate.version {
            repair_version(layout, old, staged)?;
        } else {
            verify_files(layout, old)?;
        }
    }
    let Some((pin, _)) = folder else {
        let active = old.ok_or_else(|| pointer_conflict(layout, "missing active release"))?;
        create_atomic(&path, active.version.as_bytes()).map_err(|e| pointer_conflict(layout, e))?;
        return Ok(None);
    };
    // Keep the original outside the tree that a later uninstall retires. Neither rename can
    // replace another entry, and publishing a missing pointer must not overwrite a new file.
    let backup = layout.root.with_file_name(format!(
        "Cataly-current-backup-{}",
        crate::sys::unique_stem()
    ));
    drop(pin);
    atomicwrites::move_atomic(&path, &backup).map_err(|e| pointer_conflict(layout, e))?;
    #[cfg(debug_assertions)]
    crate::sys::fault::point("install-windows-current-backed-up");
    if let Some(old) = old
        && let Err(error) = create_atomic(&path, old.version.as_bytes())
    {
        atomicwrites::move_atomic(&backup, &path).map_err(|e| {
            format!(
                "{error}; original folder saved at {}: {e}",
                backup.display()
            )
        })?;
        return Err(error.to_string());
    }
    Ok(Some(backup))
}

/// Confirm the bridge parent can host an owner-only sibling before asking a live hub to stop.
pub(crate) fn preflight_extension(layout: &Layout) -> Result<(), String> {
    check_links(layout)?;
    let extension = entries(layout)?.map_or_else(|| layout.extension.clone(), |e| e.extension);
    let dir = crate::omp::extension::prepare_windows_parent(&extension)?;
    let probe = dir.join(format!(".cataly-{}.probe", crate::sys::unique_stem()));
    drop(create_private(&probe).map_err(|e| e.to_string())?);
    fs::remove_file(&probe).map_err(|e| format!("{}: {e}", probe.display()))
}

fn ensure_launcher(layout: &Layout, e: &Entries, current: &Record) -> Result<bool, String> {
    if let Some(hash) = hash_if_present(&layout.command, BINARY_MAX)? {
        return if hash == e.launcher_sha256 {
            Ok(false)
        } else {
            Err(foreign(&layout.command))
        };
    }
    let bin = layout
        .command
        .parent()
        .ok_or("the command has no program folder")?;
    ensure_dir(bin, 0o700)?;
    let source = layout.binary_of(&e.launcher_version);
    // If the original payload was pruned and the facade was later deleted, its replacement
    // comes from the verified active version. Remember the new hash before publishing it.
    let (source, want) = if source.is_file() {
        (source, &e.launcher_sha256)
    } else {
        let e = Entries {
            launcher_version: current.version.clone(),
            launcher_sha256: current.binary_sha256.clone(),
            extension: e.extension.clone(),
        };
        write_entries(layout, &e)?;
        (layout.binary_of(&current.version), &current.binary_sha256)
    };
    let folder = fresh_staging(layout, "launcher")?;
    let temp = folder.join(BINARY);
    let result = copy_hashed(&source, &temp, BINARY_MAX).and_then(|got| {
        if &got != want {
            return Err(format!("{} does not match its record", source.display()));
        }
        atomicwrites::move_atomic(&temp, &layout.command)
            .map_err(|e| format!("{}: {e}", layout.command.display()))
    });
    let _ = make_writable_and_remove(&folder);
    result.map(|()| true)
}

fn write_entries(layout: &Layout, e: &Entries) -> Result<(), String> {
    let bytes = serde_json::to_vec(e).map_err(|e| e.to_string())?;
    write_atomic(&layout.root.join(ENTRIES), &bytes).map_err(|e| e.to_string())
}

fn deploy_extension(layout: &Layout, e: &Entries, record: &Record) -> Result<bool, String> {
    let existing = hash_if_present(&e.extension, EXTENSION_MAX)?;
    if existing.as_deref() == Some(record.extension_sha256.as_str()) {
        return Ok(false);
    }
    if existing
        .as_ref()
        .is_some_and(|hash| !owns_extension(layout, hash))
    {
        return Err(foreign(&e.extension));
    }
    let source = layout.version_dir(&record.version).join(EXTENSION);
    let bytes = read_private(&source, EXTENSION_MAX)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("{} is missing", source.display()))?;
    if crate::sys::hex(ring::digest::digest(&ring::digest::SHA256, &bytes).as_ref())
        != record.extension_sha256
    {
        return Err(format!("{} does not match its record", source.display()));
    }
    crate::omp::extension::prepare_windows_parent(&e.extension)?;
    if existing.is_some() {
        write_atomic(&e.extension, &bytes)
    } else {
        create_atomic(&e.extension, &bytes)
    }
    .map_err(|e| e.to_string())?;
    Ok(true)
}

/// The facade and its receipt are ready before `current` is published. After publication a hub
/// start or `status --install` can finish copying the extension from that verified version.
pub(crate) fn switch(layout: &Layout, version: &str) -> Result<(), String> {
    check_links(layout)?;
    let previous = current(layout)?;
    let record = record(layout, version)?;
    verify_files(layout, &record)?;
    let e = if let Some(e) = entries(layout)? {
        e
    } else {
        let e = Entries {
            launcher_version: version.into(),
            launcher_sha256: record.binary_sha256.clone(),
            extension: std::path::absolute(&layout.extension).map_err(|e| e.to_string())?,
        };
        write_entries(layout, &e)?;
        e
    };
    ensure_launcher(layout, &e, &record)?;
    write_atomic(&layout.current(), version.as_bytes()).map_err(|e| e.to_string())?;
    #[cfg(debug_assertions)]
    crate::sys::fault::point("install-windows-current");
    if let Err(error) = deploy_extension(layout, &e, &record) {
        // A reported failure is not a crash. Keep the old verified selection so the caller can
        // bring back the old hub; a crash instead leaves the new selection for normal recovery.
        let restored = match previous {
            Some(previous) => {
                write_atomic(&layout.current(), previous.as_bytes()).map_err(|e| e.to_string())
            }
            None => fs::remove_file(layout.current()).map_err(|e| e.to_string()),
        };
        restored.map_err(|restore| format!("{error}; could not restore activation: {restore}"))?;
        return Err(error);
    }
    Ok(())
}

pub(crate) fn create_links(layout: &Layout) -> Result<(), String> {
    sync_runtime(layout).map(drop)
}

pub(crate) fn sync_runtime(layout: &Layout) -> Result<bool, String> {
    if layout.package.is_some() {
        return Ok(false);
    }
    ensure_active_layout(layout)?;
    let version = current(layout)?.ok_or("no version is active")?;
    let record = record(layout, &version)?;
    let e = entries(layout)?.ok_or("the installation has no entrypoint receipt")?;
    let launcher = ensure_launcher(layout, &e, &record)?;
    deploy_extension(layout, &e, &record).map(|extension| launcher || extension)
}

/// Try the binary first: a still-running image cannot be deleted. Leave its extension and
/// record intact so a future switch can retry removal without creating a partial version.
pub(super) fn remove_kept(dir: &Path) -> Result<bool, String> {
    let binary = dir.join(BINARY);
    match fs::remove_file(&binary) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        // Access denied, sharing violation, or a user-mapped section.
        Err(e) if matches!(e.raw_os_error(), Some(5 | 32 | 1224)) => return Ok(false),
        Err(e) => return Err(format!("{}: {e}", binary.display())),
    }
    make_writable_and_remove(dir).map(|()| true)
}

fn record(layout: &Layout, version: &str) -> Result<Record, String> {
    let record = layout
        .record(version)
        .ok_or_else(|| format!("version {version} has no record"))?;
    if record.target != TARGET {
        return Err(format!("version {version} is not an install for {TARGET}"));
    }
    Ok(record)
}

pub(crate) fn restart_exe() -> Result<PathBuf, String> {
    let Some(root) = running_root() else {
        return running_exe();
    };
    let layout = layout(Some(&root))?;
    ensure_active_layout(&layout)?;
    let active = current(&layout)?.ok_or("no version is active")?;
    verify_files(&layout, &record(&layout, &active)?)?;
    Ok(layout.binary_of(&active))
}

/// Recheck after the hub takes its start/stop lock. An uninstall may have acquired the same
/// lock after this image first prepared its runtime and before it tried to bind the endpoint.
pub(crate) fn ensure_windows_runtime_active() -> Result<(), String> {
    let Some(root) = running_root() else {
        return Ok(());
    };
    let layout = layout(Some(&root))?;
    ensure_active_layout(&layout)?;
    current(&layout)?
        .map(drop)
        .ok_or("no version is active".into())
}

pub(crate) fn runtime_behind() -> Result<Option<Behind>, String> {
    let Some(root) = running_root() else {
        return Ok(None);
    };
    let layout = layout(Some(&root))?;
    ensure_active_layout(&layout)?;
    let version = current(&layout)?.ok_or("no version is active")?;
    let e = entries(&layout)?.ok_or("the installation has no entrypoint receipt")?;
    let active = record(&layout, &version)?;
    if hash_if_present(&e.extension, EXTENSION_MAX)?.as_deref()
        != Some(active.extension_sha256.as_str())
    {
        let LockOutcome::Acquired(_lock) =
            lock::acquire(&layout.lock()).map_err(|e| e.to_string())?
        else {
            return Err("an install or update is switching the extension".into());
        };
        sync_runtime(&layout)?;
    }
    // The pointer is authoritative; a misplaced image must not cause a recursive handover.
    let version = current(&layout)?.ok_or("no version is active")?;
    if release::VERSION == version {
        return Ok(None);
    }
    if std::env::var_os(RUNTIME_SYNCED).as_deref() == Some(OsStr::new(&version)) {
        return Err(format!(
            "the installed hub was brought to {version} but still reports {}",
            release::VERSION
        ));
    }
    verify_files(&layout, &record(&layout, &version)?)?;
    Ok(Some(Behind {
        run: layout.binary_of(&version),
        version,
    }))
}

/// Runs before CLI parsing, only in the canonical `<root>/bin/cataly.exe` installed facade.
pub(crate) fn dispatch_windows_entrypoint() -> Option<ExitCode> {
    let exe = fs::canonicalize(running_exe().ok()?).ok()?;
    let bin = exe.parent()?;
    let root = bin.parent()?;
    if exe.file_name()? != BINARY || bin.file_name()? != "bin" || !root.join(ENTRIES).exists() {
        return None;
    }
    let run = || {
        let layout = layout(Some(root))?;
        check_private_dir(root).map_err(|e| e.to_string())?;
        entries(&layout)?.ok_or("the installation has no entrypoint receipt")?;
        let args: Vec<_> = std::env::args_os().skip(1).collect();
        // A failed cleanup can be retried via the facade until the image is removed.
        if args.first().is_none_or(|arg| arg != "uninstall") {
            ensure_active_layout(&layout)?;
        }
        if matches!(args.as_slice(), [arg] if arg == crate::sys::service::STARTUP_ARG) {
            crate::sys::service::start_registered(&layout)?;
            return Ok(ExitCode::SUCCESS);
        }
        let version = current(&layout)?.ok_or("no version is active; rerun install.ps1")?;
        let binary = layout.binary_of(&version);
        check_file(&binary)?;
        let status = Command::new(binary)
            .args(args)
            .status()
            .map_err(|e| e.to_string())?;
        Ok(ExitCode::from(
            status
                .code()
                .and_then(|code| u8::try_from(code).ok())
                .unwrap_or(1),
        ))
    };
    Some(run().unwrap_or_else(|e: String| {
        eprintln!("cataly: {e}");
        ExitCode::FAILURE
    }))
}

/// Windows cannot remove an executable while it is mapped into an installed invocation (or
/// its facade). Commit a durable tombstone under the install lock, then let a Windows inbox
/// process retire the folder as soon as those images exit. It is safe to retry; a new install
/// cannot proceed while the tombstone exists, and deletion targets a unique retired folder.
pub(crate) fn remove_all(layout: &Layout) -> Result<(), String> {
    if !native_root(layout, false)? {
        return Err("no native installation was found".into());
    }
    current(layout)?;
    let e = entries(layout)?.ok_or("no native installation was found")?;
    // A user-supplied prefix never authorizes recursive deletion of a folder holding
    // unrelated files. The receipt owns only these program entries and our atomic temporaries.
    for entry in fs::read_dir(&layout.root).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or("the program folder has an unrelated entry")?;
        if !PROGRAM_ENTRIES.contains(&name)
            && !PROGRAM_ENTRIES
                .iter()
                .any(|prefix| atomic_temp(prefix, name))
        {
            return Err(format!(
                "{} is not part of this installation; move it away before uninstalling",
                entry.path().display()
            ));
        }
    }
    if hash_if_present(&layout.command, BINARY_MAX)?.is_some_and(|hash| hash != e.launcher_sha256) {
        return Err(foreign(&layout.command));
    }
    windows_path::remove_user_path(layout)?;
    if hash_if_present(&e.extension, EXTENSION_MAX)
        .ok()
        .flatten()
        .is_some_and(|hash| owns_extension(layout, &hash))
    {
        fs::remove_file(&e.extension)
            .map_err(|error| format!("{}: {error}", e.extension.display()))?;
    }
    let parent = layout
        .root
        .parent()
        .ok_or("the install has no parent folder")?;
    let marker = layout.root.join(RETIRING);
    let token = match read_private(&marker, 256).map_err(|e| e.to_string())? {
        Some(bytes) => String::from_utf8(bytes).map_err(|e| e.to_string())?,
        None => format!("{}-{}", std::process::id(), crate::sys::unique_stem()),
    };
    if token.is_empty() || !token.bytes().all(|b| b.is_ascii_digit() || b == b'-') {
        return Err(format!("{} is not an uninstall receipt", marker.display()));
    }
    let retired = parent.join(format!(".cataly-retired-{token}"));
    let system = PathBuf::from(winsafe::GetSystemDirectory().map_err(|e| e.to_string())?);
    let powershell = system.join(r"WindowsPowerShell\v1.0\powershell.exe");
    write_atomic(&marker, token.as_bytes()).map_err(|e| e.to_string())?;
    Command::new(&powershell)
        .args([
            "-NoLogo",
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            RETIRE_SCRIPT,
        ])
        .env_clear()
        .env(
            "SystemRoot",
            system
                .parent()
                .ok_or("Windows system directory has no parent")?,
        )
        .env("CATALY_RETIRE_ROOT", &layout.root)
        .env("CATALY_RETIRE_DEST", retired)
        .env("CATALY_RETIRE_TOKEN", token)
        .current_dir(parent)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .creation_flags(0x0800_0000) // CREATE_NO_WINDOW
        .spawn()
        .map(drop)
        .map_err(|e| format!("could not start Windows cleanup: {e}; retry `cataly uninstall`"))
}

const RETIRE_SCRIPT: &str = r"
$root = $env:CATALY_RETIRE_ROOT
$dest = $env:CATALY_RETIRE_DEST
$marker = [IO.Path]::Combine($root, 'uninstalling')
$moved = $false
for ($i = 0; $i -lt 80; $i++) {
    try {
        if (-not $moved) {
            if ([IO.File]::ReadAllText($marker) -cne $env:CATALY_RETIRE_TOKEN) { exit 0 }
            [IO.Directory]::Move($root, $dest)
            $moved = $true
        }
        [IO.Directory]::Delete($dest, $true)
        exit 0
    } catch [IO.IOException] {
        [Threading.Thread]::Sleep(250)
    } catch [UnauthorizedAccessException] {
        [Threading.Thread]::Sleep(250)
    }
}
exit 1
";

#[cfg(test)]
mod tests {
    use std::os::windows::fs::OpenOptionsExt as _;

    use super::{
        BINARY, EXTENSION, Layout, Record, TARGET, claim_native_root, current, fs, switch,
        sync_runtime, write_atomic,
    };
    use crate::sys::fs::ensure_private_dir;
    use crate::sys::fs::tests::scratch;
    use crate::sys::release::sha256;

    #[test]
    fn activation_and_rollback_keep_the_facade_and_repair_the_selected_extension() {
        let dir = scratch("windows-activation");
        let root = dir.join("program");
        let layout = Layout {
            command: root.join("bin").join(BINARY),
            root,
            extension: dir.join("omp/extensions").join(EXTENSION),
            package: None,
        };
        ensure_private_dir(&layout.root).unwrap();
        claim_native_root(&layout).unwrap();
        for version in ["1.0.0", "2.0.0"] {
            let dir = layout.version_dir(version);
            ensure_private_dir(&dir).unwrap();
            let bin = format!("binary {version}");
            let ext = format!("extension {version}");
            write_atomic(&dir.join(BINARY), bin.as_bytes()).unwrap();
            write_atomic(&dir.join(EXTENSION), ext.as_bytes()).unwrap();
            layout
                .write_record(&Record {
                    version: version.into(),
                    commit: "test".into(),
                    target: TARGET.into(),
                    binary_sha256: sha256(bin.as_bytes()),
                    extension_sha256: sha256(ext.as_bytes()),
                    source: "test".into(),
                    installed_ms: 0,
                    role: "kept".into(),
                })
                .unwrap();
        }
        switch(&layout, "1.0.0").unwrap();
        let facade = fs::read(&layout.command).unwrap();
        let bridge_in_use = fs::OpenOptions::new()
            .read(true)
            .share_mode(3) // Allow existing readers, but not replacement.
            .open(&layout.extension)
            .unwrap();
        assert!(switch(&layout, "2.0.0").is_err());
        assert_eq!(current(&layout).unwrap().as_deref(), Some("1.0.0"));
        assert_eq!(fs::read(&layout.extension).unwrap(), b"extension 1.0.0");
        drop(bridge_in_use);
        switch(&layout, "2.0.0").unwrap();
        assert_eq!(current(&layout).unwrap().as_deref(), Some("2.0.0"));
        assert_eq!(fs::read(layout.runtime()).unwrap(), b"binary 2.0.0");
        assert_eq!(fs::read(&layout.extension).unwrap(), b"extension 2.0.0");
        assert_eq!(fs::read(&layout.command).unwrap(), facade);

        // The durable pointer is newer than the extension when the process dies between writes.
        write_atomic(&layout.current(), b"1.0.0").unwrap();
        assert!(sync_runtime(&layout).unwrap());
        assert_eq!(fs::read(&layout.extension).unwrap(), b"extension 1.0.0");
        assert_eq!(fs::read(layout.runtime()).unwrap(), b"binary 1.0.0");
        assert_eq!(fs::read(&layout.command).unwrap(), facade);
    }
}
