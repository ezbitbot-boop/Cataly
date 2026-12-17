//! Preparing a tool must not claim that an upgrade can activate a different one.

use super::{TestHub, support, text};

#[test]
fn prepare_omp_requires_owner_selection_before_an_upgrade() {
    let hub = TestHub::new("");
    let prefix = hub.root.join("other install");
    support::create_private_dir(&prefix);
    let pointer = hub.private_file("other install/current", "0.0.1");
    // Occupy the managed slot as well: even a regression must not attempt a download.
    support::create_private_dir(&hub.root.join("local/CatalyTools"));
    let folder = "local/CatalyTools/omp-19.6.0";
    support::create_private_dir(&hub.root.join(folder));
    let program = hub.private_file(&format!("{folder}/omp.exe"), "not the pinned OMP");
    hub.write_config(&format!("[omp]\npath = {}\n", support::toml_path(&program)));
    let before = std::fs::read(hub.config_path()).unwrap();
    let result = hub
        .command(&["--internal-windows-onboarding", "--prepare-omp", "--prefix"])
        .arg(&prefix)
        .env("PATH", "")
        .output()
        .unwrap();
    assert_eq!(result.status.code(), Some(6), "{}", text(&result));
    assert!(String::from_utf8_lossy(&result.stderr).contains("connection setup"));
    assert!(!String::from_utf8_lossy(&result.stdout).contains("omp-ready"));
    assert_eq!(std::fs::read(hub.config_path()).unwrap(), before);
    assert_eq!(std::fs::read_to_string(pointer).unwrap(), "0.0.1");
    assert_eq!(
        std::fs::read_to_string(program).unwrap(),
        "not the pinned OMP"
    );
}
