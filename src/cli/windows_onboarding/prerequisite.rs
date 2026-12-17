//! OMP preparation before activation. Only the later setup wizard can change `[omp] path`.

use std::path::{Path, PathBuf};

use super::{
    Failure, OMP_DIGEST, OMP_SIZE, OmpSetup, frame, local_program, owner_only, select_omp,
};
use crate::cli::windows_download;
use crate::sys::{install::Layout, paths::Paths, release};
use crate::{config, omp};

pub(super) fn locations() -> Result<(PathBuf, PathBuf), Failure> {
    Ok((
        local_program(r"omp\omp.exe")?,
        local_program(r"CatalyTools\omp-19.6.0\omp.exe")?,
    ))
}

pub(super) async fn download(exe: &Path) -> Result<(), String> {
    windows_download::install(
        "https://github.com/can1357/oh-my-pi/releases/download/v19.6.0/omp-windows-x64.exe",
        OMP_DIGEST,
        OMP_SIZE,
        exe,
    )
    .await
}

// Include the repair directories created by interactive setup. A different spelling of the
// managed path in PATH or the config must not bypass the pin before `--version`.
fn under_tools(path: &Path, tools: &Path) -> bool {
    let mut parts = path.components();
    tools.components().all(|dir| {
        parts
            .next()
            .is_some_and(|part| part.as_os_str().eq_ignore_ascii_case(dir.as_os_str()))
    })
}

/// Admit ordinary OMP executables, but only the pinned release beneath `CatalyTools`.
pub(crate) fn trusted_omp(path: &Path) -> bool {
    let Ok(root) = local_program("CatalyTools") else {
        return false;
    };
    trusted(path, &root)
}

fn trusted(path: &Path, tools: &Path) -> bool {
    if !path.is_absolute() || path.to_str().is_none() {
        return false;
    }
    if !under_tools(path, tools) {
        let Ok(target) = path.canonicalize() else {
            return false;
        };
        match tools.canonicalize() {
            Ok(root) if under_tools(path, &root) || under_tools(&target, &root) => {}
            Ok(_) => return true,
            Err(err) => return err.kind() == std::io::ErrorKind::NotFound,
        }
    }
    windows_download::matches_pin(path, OMP_DIGEST, OMP_SIZE)
}

pub(super) fn prepare(prefix: Option<&Path>) -> Result<(), Failure> {
    let paths = Paths::from_env().map_err(|err| Failure::Refused(err.to_string()))?;
    owner_only(&paths)?;
    frame('G', "omp-check")?;
    let setting = config::load(&paths.config_file)
        .map_err(|_| {
            Failure::Refused(
                "Cannot read Cataly’s settings safely. Check the configuration before preparing OMP."
                    .into(),
            )
        })?
        .omp
        .path;
    let upgrade = Layout::from_env(prefix)
        .map_err(Failure::Refused)?
        .current_version()
        .is_some_and(|current| current != release::VERSION);
    let resolved = omp::resolve(&setting);
    select_omp(&OmpSetup::Prepare { upgrade }, &setting, resolved)?;
    frame('G', "omp-ready")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_tree_includes_case_variants_and_repairs_but_not_similarly_named_folders() {
        let tools = Path::new(r"C:\Local\CatalyTools");
        assert!(under_tools(
            Path::new(r"c:/LOCAL/catalytools/omp-repair/OMP.EXE"),
            tools
        ));
        assert!(!under_tools(
            Path::new(r"C:\Local\CatalyToolsBackup\omp\omp.exe"),
            tools
        ));
        assert!(!under_tools(Path::new(r"C:\Local\omp\omp.exe"), tools));
    }
}
