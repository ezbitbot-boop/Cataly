//! Exercise the actual tag CI gate with the repository's local GitHub CLI fixture, and the macOS
//! signing step's choice between an unsigned and a signed release without any Apple tool.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]

mod support;

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Output};

use serde_json::{Value, json};
use support::TempRoot;

const ROOT: &str = env!("CARGO_MANIFEST_DIR");
const SHA: &str = "0123456789abcdef0123456789abcdef01234567";
const RUN: &str = "https://github.com/o/r/actions/runs/7";
const LIST: &str = "repos_o_r_actions_workflows_ci.yml_runs.json";
const JOBS: &str = "repos_o_r_actions_runs_7_jobs.json";

struct Gate(TempRoot);

impl Gate {
    fn new() -> Self {
        let root = TempRoot::new("release-ci");
        let gh = root.join("gh");
        fs::copy(format!("{ROOT}/tests/support/fake-gh"), &gh).unwrap();
        fs::set_permissions(&gh, fs::Permissions::from_mode(0o700)).unwrap();
        fs::create_dir(root.join("gh-data")).unwrap();
        Self(root)
    }

    fn write(&self, file: &str, body: &Value) {
        fs::write(self.0.join("gh-data").join(file), body.to_string()).unwrap();
    }

    fn run(&self) -> Output {
        Command::new("bash")
            .arg(format!("{ROOT}/scripts/release-ci.sh"))
            .env(
                "PATH",
                format!("{}:{}", self.0.display(), std::env::var("PATH").unwrap()),
            )
            .env("GITHUB_REPOSITORY", "o/r")
            .env("GITHUB_SHA", SHA)
            .env("GITHUB_REF_NAME", "v1.2.3")
            .env("GITHUB_STEP_SUMMARY", self.0.join("summary"))
            .output()
            .unwrap()
    }

    fn refuses(&self, text: &str) {
        let out = self.run();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(!out.status.success());
        assert!(stdout.contains(text), "{stdout}");
        assert!(!self.0.join("summary").exists(), "no reuse proof");
        let calls = fs::read_to_string(self.0.join("gh-data/calls.log")).unwrap();
        assert!(calls.lines().all(|l| l.starts_with("api ")), "{calls}");
    }
}

const EXE: &[u8] = b"compared build";
/// Placeholder values in the shape of the six Apple settings; none is a usable credential.
const APPLE: [(&str, &str); 6] = [
    ("CATALY_MACOS_TEAM_ID", "ABCDE12345"),
    ("CATALY_MACOS_CERTIFICATE", "bm90LWEtY2VydGlmaWNhdGU="),
    ("CATALY_MACOS_CERTIFICATE_PASSWORD", "not-a-password"),
    ("CATALY_MACOS_NOTARY_KEY", "bm90LWEta2V5"),
    ("CATALY_MACOS_NOTARY_KEY_ID", "NOTAKEY123"),
    (
        "CATALY_MACOS_NOTARY_ISSUER_ID",
        "00000000-0000-0000-0000-000000000000",
    ),
];

/// Runs the signing step with only the given environment and a `PATH` without any tool, so no
/// `uname`, `security`, `codesign` or `notarytool` lookup can succeed whatever the host is.
fn sign(git_ref: &str, apple: &[(&str, &str)]) -> (Output, Vec<u8>) {
    let root = TempRoot::new("macos-sign");
    let tools = root.join("no-tools");
    fs::create_dir(&tools).unwrap();
    let exe = root.join("cataly-1");
    fs::write(&exe, EXE).unwrap();
    let bash = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|dir| dir.join("bash"))
        .find(|bash| bash.is_file())
        .unwrap();
    let out = Command::new(bash)
        .arg(format!("{ROOT}/scripts/macos-code-sign.sh"))
        .arg(&exe)
        .env_clear()
        .env("PATH", &tools)
        .env("GITHUB_REF", git_ref)
        .envs(apple.iter().copied())
        .output()
        .unwrap();
    (out, fs::read(&exe).unwrap())
}

fn refuses_to_sign(git_ref: &str, apple: &[(&str, &str)], text: &str) {
    let (out, exe) = sign(git_ref, apple);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{apple:?}: {stdout}");
    assert!(!stdout.contains("::warning::"), "{apple:?}: {stdout}");
    assert!(
        stderr.contains(&format!("macOS release: {text}")),
        "{apple:?}: {stderr}"
    );
    assert_eq!(exe, EXE);
}

#[test]
fn a_release_without_any_apple_setting_ships_unsigned_macos_builds_and_says_so() {
    for tag in ["v0.2.26", "v0.2.27", "v1.0.0"] {
        let (out, exe) = sign(&format!("refs/tags/{tag}"), &[]);
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success(), "{tag}: {out:?}");
        assert!(
            stdout.starts_with(&format!(
                "::warning::Apple signing is not configured: both macOS builds of Cataly {tag} lack a Developer ID signature and Apple notarization."
            )),
            "{stdout}"
        );
        assert!(out.stderr.is_empty(), "{out:?}");
        assert_eq!(exe, EXE, "the compared build is kept byte for byte");
    }
    refuses_to_sign("refs/heads/main", &[], "configure the 10-character team ID");
}

#[test]
fn any_apple_setting_requires_complete_signing_and_notarization() {
    let tag = "refs/tags/v0.2.26";
    for one in APPLE {
        refuses_to_sign(tag, &[one], "configure");
    }
    refuses_to_sign(
        tag,
        &APPLE[..3],
        "configure the App Store Connect team API key",
    );
    refuses_to_sign(tag, &APPLE[3..], "configure the 10-character team ID");
    let mut short_team = APPLE;
    short_team[0].1 = "ABC";
    refuses_to_sign(tag, &short_team, "configure the 10-character team ID");
    // A complete configuration goes on to sign, which here stops before any Apple tool.
    refuses_to_sign(tag, &APPLE, "requires macOS");
}

fn main_run(status: &str, conclusion: Option<&str>) -> Value {
    json!({
        "id": 7, "html_url": RUN, "status": status, "conclusion": conclusion,
        "head_sha": SHA, "event": "push", "head_branch": "main"
    })
}

fn full_jobs() -> Vec<Value> {
    let passed = |name: &str| json!({"name": name, "conclusion": "success"});
    let mut jobs = vec![passed("targets"), passed("cargo deny")];
    for target in [
        "linux-x64",
        "linux-arm64",
        "darwin-arm64",
        "darwin-x64",
        "windows-x64",
    ] {
        for name in [
            "build",
            "build with voice",
            "release build",
            "contract against OMP",
            "contract against latest OMP",
            "release smoke",
        ] {
            if target == "darwin-arm64" && name == "release smoke" {
                continue;
            }
            let mut job = passed(&format!("{name} ({target})"));
            if target == "darwin-arm64" && name == "release build" {
                job["steps"] = json!([passed("release smoke (darwin-arm64)")]);
            }
            jobs.push(job);
        }
    }
    jobs
}

#[test]
fn queued_main_ci_blocks_the_tag_without_starting_another_ci() {
    let gate = Gate::new();
    gate.write(LIST, &json!({"workflow_runs": [main_run("queued", None)]}));
    gate.refuses("CI is already running");
    let calls = fs::read_to_string(gate.0.join("gh-data/calls.log")).unwrap();
    assert_eq!(calls.lines().count(), 1, "{calls}");
    assert!(!calls.contains("status=success"), "{calls}");
}

#[test]
fn only_completed_full_ci_on_the_exact_tagged_commit_passes() {
    let gate = Gate::new();
    let exact = main_run("completed", Some("success"));
    let mut other = exact.clone();
    other["head_sha"] = json!("different-commit");
    gate.write(JOBS, &json!({"jobs": full_jobs()}));
    gate.write(LIST, &json!({"workflow_runs": [other]}));
    gate.refuses("No green full CI");

    let mut dispatch = exact.clone();
    dispatch["event"] = json!("workflow_dispatch");
    dispatch["head_branch"] = json!("v1.2.3");
    gate.write(LIST, &json!({"workflow_runs": [dispatch]}));
    let mut partial = full_jobs();
    for job in &mut partial {
        if job["name"] == "release build (darwin-arm64)" {
            job["steps"] = json!([]);
        }
    }
    gate.write(JOBS, &json!({"jobs": partial}));
    gate.refuses("missing: release smoke (darwin-arm64)");

    gate.write(
        LIST,
        &json!({"workflow_runs": [main_run("completed", Some("failure"))]}),
    );
    gate.refuses("CI did not pass");

    gate.write(JOBS, &json!({"jobs": full_jobs()}));
    for ci in [exact, dispatch] {
        gate.write(LIST, &json!({"workflow_runs": [ci]}));
        let out = gate.run();
        assert!(out.status.success(), "{out:?}");
        let summary = fs::read_to_string(gate.0.join("summary")).unwrap();
        assert!(summary.contains(&format!("{RUN} on `{SHA}`")));
    }
}
