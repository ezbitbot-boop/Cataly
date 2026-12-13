use std::fs;

use super::*;
use crate::sys::fs::tests::scratch;

// Use a real executable header for path and sharing checks without copying the whole test binary.
fn write_image(path: &Path) {
    use std::io::Read as _;

    let mut header = [0; 4096];
    fs::File::open(env::current_exe().expect("test image path"))
        .expect("open test image")
        .read_exact(&mut header)
        .expect("read test image header");
    fs::write(path, header).expect("write fixture header");
}

fn fixture_env(root: &Path, key: &str) -> Option<OsString> {
    match key {
        "USERPROFILE" | "APPDATA" | "LOCALAPPDATA" | "SystemRoot" => Some(root.into()),
        "CODEX_HOME" => Some(root.join("managed login").into()),
        "NPM_CONFIG_PREFIX" => Some(root.join("custom npm").into()),
        "BUN_INSTALL" => Some(root.join("custom bun").into()),
        "PATH" | "HOME" => Some(root.join("untrusted").into()),
        "OPENAI_API_KEY" | "CODEX_API_KEY" | "RUST_LOG" => Some("fixture-secret".into()),
        _ => None,
    }
}

#[test]
fn finds_native_npm_and_local_installations_but_never_shims_or_path() {
    let root = scratch("codex-discovery");
    let install = |path: &str| {
        let path = root.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        write_image(&path);
        path
    };
    install(r"untrusted\codex.exe");
    install(r"npm\codex.cmd");
    install(r".local\bin\codex.cmd");
    install(r"managed login\bin\codex.exe");
    let prepare = || windows::command(|key| fixture_env(&root, key), app_server);
    let found = windows::discover(|key| fixture_env(&root, key)).unwrap();
    assert!(found.is_none());
    assert!(prepare().is_err());

    for relative in [
        r"npm\node_modules\@openai\codex\node_modules\@openai\codex-win32-x64\vendor\x86_64-pc-windows-msvc\bin\codex.exe",
        r"npm\node_modules\@openai\codex-win32-x64\vendor\x86_64-pc-windows-msvc\bin\codex.exe",
        r"custom npm\node_modules\@openai\codex-win32-x64\vendor\x86_64-pc-windows-msvc\bin\codex.exe",
        r"custom bun\install\global\node_modules\@openai\codex-win32-x64\vendor\x86_64-pc-windows-msvc\bin\codex.exe",
        r"npm\node_modules\@openai\codex\node_modules\@openai\codex-win32-x64\vendor\x86_64-pc-windows-msvc\codex\codex.exe",
        r"npm\node_modules\@openai\codex-win32-x64\vendor\x86_64-pc-windows-msvc\codex\codex.exe",
        r".local\bin\codex.exe",
        r".codex\bin\codex.exe",
        r"Programs\OpenAI\Codex\bin\codex.exe",
        r"Programs\Codex\codex.exe",
    ] {
        let image = install(relative);
        {
            let (command, _cwd, _pins) = prepare().unwrap();
            assert_eq!(command.as_std().get_program(), image.as_os_str());
            assert!(fs::remove_file(&image).is_err(), "image was not pinned");
        }
        fs::remove_file(image).unwrap();
    }
}

#[test]
fn never_treats_a_broken_or_locked_image_as_missing() {
    let root = scratch("codex-broken");
    let image = root.join(r"Programs\OpenAI\Codex\bin\codex.exe");
    fs::create_dir_all(image.parent().unwrap()).unwrap();
    let discover = || windows::discover(|key| fixture_env(&root, key));
    assert!(discover().unwrap().is_none());
    fs::write(&image, b"@echo off").unwrap();
    assert!(discover().is_err());
    write_image(&image);
    let writer = fs::File::options().write(true).open(&image).unwrap();
    assert!(discover().is_err());
    drop(writer);
    assert!(discover().unwrap().is_some());
}

#[test]
fn standalone_uses_the_selected_release_and_rejects_redirects_outside_it() {
    let root = scratch("codex-standalone");
    let home = root.join(r".codex\packages\standalone");
    let release = "0.177.4-x86_64-pc-windows-msvc";
    let env_value = |key: &str| match key {
        "CODEX_HOME" => None,
        _ => fixture_env(&root, key),
    };
    for dir in ["elsewhere", "releases"] {
        let target = home.join(dir).join(release);
        fs::create_dir_all(target.join("bin")).unwrap();
        let image = target.join(r"bin\codex.exe");
        let output = std::process::Command::new("cmd.exe")
            .args(["/D", "/C", "mklink", "/J", "current"])
            .arg(format!(r"{dir}\{release}"))
            .current_dir(&home)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(windows::discover(env_value).is_err());
        write_image(&image);
        if dir == "releases" {
            let (command, _cwd, _pins) = windows::command(env_value, app_server).unwrap();
            assert_eq!(command.as_std().get_program(), image.as_os_str());
            assert!(fs::remove_file(image).is_err());
        } else {
            assert!(windows::discover(env_value).is_err());
        }
        fs::remove_dir(home.join("current")).unwrap();
    }
}

fn assert_isolated(command: &Command, cwd: &PrivateCwd, root: &Path) {
    crate::sys::fs::check_private_dir(&cwd.0).expect("private CLI directory");
    let vars: std::collections::BTreeMap<_, _> = command
        .as_std()
        .get_envs()
        .map(|(key, value)| {
            (
                key.to_str().expect("environment name"),
                value.expect("set value"),
            )
        })
        .collect();
    assert_eq!(vars.get("USERPROFILE").copied(), Some(root.as_os_str()));
    assert_eq!(vars.get("HOME").copied(), Some(root.as_os_str()));
    assert_eq!(
        vars.get("CODEX_HOME").copied(),
        Some(root.join("managed login").as_os_str())
    );
    assert_eq!(vars.get("TEMP").copied(), Some(cwd.0.as_os_str()));
    assert_eq!(vars.get("TMP").copied(), Some(cwd.0.as_os_str()));
    assert_eq!(
        vars.get("RUST_LOG").copied(),
        Some(std::ffi::OsStr::new("off"))
    );
    for key in ["OPENAI_API_KEY", "CODEX_API_KEY", "PATH"] {
        assert!(!vars.contains_key(key));
    }
}

#[test]
fn isolates_profile_environment_and_private_working_directory() {
    let root = scratch("codex-isolation");
    let bin = root.join(r".local\bin");
    fs::create_dir_all(&bin).unwrap();
    write_image(&bin.join("codex.exe"));
    let env_value = |key: &str| fixture_env(&root, key);
    let (command, cwd, _pins) = windows::command(env_value, app_server).unwrap();
    assert_isolated(&command, &cwd, &root);
    let path = cwd.0.clone();
    drop(cwd);
    assert!(!path.exists());

    for (key, invalid) in [
        ("USERPROFILE", r"C:relative"),
        ("APPDATA", r"\\remote\share"),
        ("LOCALAPPDATA", r"\relative"),
        ("CODEX_HOME", r"..\login"),
        ("NPM_CONFIG_PREFIX", r".\project"),
        ("BUN_INSTALL", r"\\server\share"),
    ] {
        let result = windows::discover(|name| {
            if name == key {
                Some(invalid.into())
            } else {
                fixture_env(&root, name)
            }
        });
        assert!(result.is_err(), "accepted {key}");
    }
}

#[test]
fn starts_browser_login_with_only_the_pinned_native_cli_and_broker_profile() {
    let root = scratch("codex-login");
    let image = root.join(r"Programs\OpenAI\Codex\bin\codex.exe");
    fs::create_dir_all(image.parent().unwrap()).unwrap();
    write_image(&image);
    let (command, cwd, _pins) = windows::login_command(|key| fixture_env(&root, key)).unwrap();
    assert_isolated(&command, &cwd, &root);
    let command = command.as_std();
    assert_eq!(command.get_program(), image.as_os_str());
    assert_eq!(command.get_args().collect::<Vec<_>>(), ["login"]);
    assert_eq!(command.get_current_dir(), Some(cwd.0.as_path()));
    assert!(fs::remove_file(&image).is_err());
}

const MODE: &str = "CATALY_CODEX_BROKER_FIXTURE";
const FIXTURE: &str = "host::voice::codex::broker::windows_tests::child_fixture";

#[test]
fn child_fixture() {
    use std::io::Write as _;

    match env::var(MODE).as_deref() {
        Ok("launcher") => {
            std::process::Command::new(env::current_exe().unwrap())
                .args(["--exact", FIXTURE, "--nocapture"])
                .env(MODE, "leaf")
                .status()
                .unwrap();
        }
        Ok("leaf") => {
            let mut output = std::io::stdout().lock();
            writeln!(output, "leaf ready").unwrap();
            output.flush().unwrap();
            std::thread::sleep(Duration::from_secs(20));
        }
        _ => {}
    }
}

#[tokio::test]
async fn shutdown_and_cancellation_close_the_whole_broker_job() {
    let root = scratch("codex-broker-job");
    for cancel in [true, false] {
        let cwd = PrivateCwd::create(&root).unwrap();
        let mut command = Command::new(env::current_exe().unwrap());
        command
            .args(["--exact", FIXTURE, "--nocapture"])
            .env_clear()
            .env("SystemRoot", env::var_os("SystemRoot").unwrap())
            .env(MODE, "launcher")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut broker = Broker::spawn(command, &cwd.0).unwrap();
        let mut lines = BufReader::new(broker.0.stdout().take().unwrap()).lines();
        timeout(Duration::from_secs(5), async {
            loop {
                let line = lines.next_line().await.unwrap().unwrap();
                if line.ends_with("leaf ready") {
                    break;
                }
            }
        })
        .await
        .expect("grandchild did not inherit stdout");
        if !cancel {
            broker.finish().await.unwrap();
        }
        drop(broker);
        timeout(Duration::from_secs(2), async {
            while lines.next_line().await.unwrap().is_some() {}
        })
        .await
        .expect("broker or grandchild still held stdout");
    }
}
