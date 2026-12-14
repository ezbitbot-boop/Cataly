//! Exercise the actual tag CI gate with the repository's local GitHub CLI fixture.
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
