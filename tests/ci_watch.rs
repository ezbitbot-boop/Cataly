//! The ci rerun watcher (`scripts/ci-watch.sh`) with `--dry-run` against the fake `gh`: a failed
//! pull request run and a failed main push run on their first or second attempt run their failed
//! jobs again, a third main failure opens the issue or updates the open one, a passing main run
//! closes it, and a main run still going or cancelled changes nothing. Nothing contacts GitHub.

// This target exercises the POSIX ci-watch.sh and its shell-based gh fixture.
#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::process::Command;

use serde_json::{Value, json};
use support::TempRoot;

const ROOT: &str = env!("CARGO_MANIFEST_DIR");
const TITLE: &str = "main CI fails after 3 attempts";
const SHA: &str = "0123456789abcdef0123456789abcdef01234567";
const RUN_URL: &str = "https://github.com/o/r/actions/runs/7";

/// The fake `gh` in a temporary folder, with its answers for the repository `o/r`.
struct Fake {
    root: TempRoot,
}

impl Fake {
    fn new() -> Self {
        let root = TempRoot::new("ciw");
        let gh = root.join("gh");
        std::os::unix::fs::symlink(format!("{ROOT}/tests/support/fake-gh"), &gh).unwrap();
        std::fs::create_dir(root.join("gh-data")).unwrap();
        std::fs::write(root.join("gh-data/calls.log"), "").unwrap();
        let fake = Self { root };
        fake.write("pr-list.json", &json!([]));
        fake.write("repos_o_r_issues.json", &json!([]));
        fake
    }

    fn write(&self, file: &str, body: &Value) {
        std::fs::write(self.root.join("gh-data").join(file), body.to_string()).unwrap();
    }

    /// The newest ci run 7, as both the pull request and the main lookup answer it (the fake
    /// drops the query).
    fn run(&self, event: &str, branch: &str, status: &str, conclusion: Option<&str>, attempt: u32) {
        self.write(
            "repos_o_r_actions_workflows_ci.yml_runs.json",
            &json!({ "total_count": 1, "workflow_runs": [{
                "id": 7, "event": event, "head_branch": branch, "status": status,
                "conclusion": conclusion, "run_attempt": attempt, "head_sha": SHA,
                "html_url": RUN_URL
            }]}),
        );
        self.write(
            &format!("repos_o_r_actions_runs_7_attempts_{attempt}_jobs.json"),
            &json!({ "total_count": 3, "jobs": [
                { "name": "test (linux-x64)", "conclusion": "failure" },
                { "name": "lint", "conclusion": "success" },
                { "name": "test (darwin-arm64)", "conclusion": "timed_out" }
            ]}),
        );
    }

    fn main_run(&self, status: &str, conclusion: Option<&str>, attempt: u32) {
        self.run("push", "main", status, conclusion, attempt);
    }

    /// The open issue 12 titled `title`, next to a pull request with the same title.
    fn open_issue(&self, title: &str) {
        self.write(
            "repos_o_r_issues.json",
            &json!([
                { "number": 11, "title": title, "pull_request": {} },
                { "number": 12, "title": title }
            ]),
        );
    }

    fn passed_jobs(&self, attempt: u32) {
        self.write(
            &format!("repos_o_r_actions_runs_7_attempts_{attempt}_jobs.json"),
            &json!({ "total_count": 2, "jobs": [
                { "name": "build", "conclusion": "success" },
                { "name": "lint", "conclusion": "success" }
            ]}),
        );
    }

    /// Runs the script with `--dry-run` and returns its stdout; it must succeed.
    fn script(&self) -> String {
        let path = format!("{}:{}", self.root.display(), std::env::var("PATH").unwrap());
        let out = Command::new("sh")
            .arg(format!("{ROOT}/scripts/ci-watch.sh"))
            .arg("--dry-run")
            .env("PATH", path)
            .env("GITHUB_REPOSITORY", "o/r")
            .output()
            .unwrap();
        let stdout = String::from_utf8(out.stdout).unwrap();
        assert!(
            out.status.success(),
            "{stdout}{}",
            String::from_utf8_lossy(&out.stderr)
        );
        stdout
    }

    /// The commands the script would run, in order.
    fn commands(&self) -> Vec<String> {
        self.script()
            .lines()
            .filter_map(|l| l.strip_prefix("dry run: "))
            .map(str::to_string)
            .collect()
    }

    /// The text printed between `--- issue body` and `---`.
    fn body(&self) -> String {
        let out = self.script();
        let (_, rest) = out.split_once("--- issue body\n").expect(&out);
        let (body, _) = rest.split_once("\n---\n").expect(&out);
        body.to_string()
    }
}

const RERUN: &str = "gh run rerun 7 -R o/r --failed";

#[test]
fn pull_request_failure_on_first_attempt_runs_again() {
    let fake = Fake::new();
    fake.write("pr-list.json", &json!([{ "number": 5, "headRefOid": SHA }]));
    fake.run("pull_request", "feature", "completed", Some("failure"), 1);
    assert_eq!(fake.commands(), [RERUN]);
}

#[test]
fn pull_request_failure_with_only_passing_jobs_does_not_retry_the_old_attempt() {
    let fake = Fake::new();
    fake.write("pr-list.json", &json!([{ "number": 5, "headRefOid": SHA }]));
    fake.run("pull_request", "feature", "completed", Some("failure"), 1);
    fake.run("pull_request", "feature", "completed", Some("failure"), 2);
    fake.passed_jobs(2);
    let out = fake.script();
    assert!(out.contains("#5: ci run 7 attempt 2 failure; no failed jobs to retry"));
    assert!(!out.contains("dry run:"), "{out}");
}

#[test]
fn a_shared_head_is_retried_once_and_dispatch_is_not_a_pr_run() {
    let fake = Fake::new();
    fake.write(
        "pr-list.json",
        &json!([{"number":5,"headRefOid":SHA},{"number":6,"headRefOid":SHA}]),
    );
    fake.run("pull_request", "feature", "completed", Some("failure"), 1);
    assert_eq!(fake.commands(), [RERUN]);
    fake.run(
        "workflow_dispatch",
        "feature",
        "completed",
        Some("failure"),
        1,
    );
    assert_eq!(fake.commands(), Vec::<String>::new());
}

#[test]
fn main_failure_on_first_and_second_attempt_runs_again() {
    for (attempt, conclusion) in [(1, "failure"), (2, "timed_out")] {
        let fake = Fake::new();
        fake.main_run("completed", Some(conclusion), attempt);
        assert_eq!(fake.commands(), [RERUN], "attempt {attempt}");
    }
}

#[test]
fn main_failure_with_only_passing_jobs_reports_the_run_without_retrying() {
    let fake = Fake::new();
    fake.main_run("completed", Some("failure"), 2);
    fake.passed_jobs(2);
    let out = fake.script();
    assert!(out.contains(&format!(
        "main: ci run 7 attempt 2 failure; no failed jobs to retry ({RUN_URL})"
    )));
    assert!(!out.contains("dry run:"), "{out}");
}

#[test]
fn main_run_not_from_a_push_is_ignored() {
    let fake = Fake::new();
    fake.run("schedule", "main", "completed", Some("failure"), 1);
    assert_eq!(fake.commands(), Vec::<String>::new());
}

#[test]
fn main_failure_on_third_attempt_opens_the_issue() {
    let fake = Fake::new();
    fake.main_run("completed", Some("failure"), 3);
    fake.open_issue("main CI fails after 2 attempts");
    let commands = fake.commands();
    assert_eq!(commands.len(), 1, "{commands:?}");
    assert!(
        commands[0].starts_with(&format!(
            "gh issue create -R o/r --title {TITLE} --body-file "
        )),
        "{commands:?}"
    );
    let body = fake.body();
    assert!(
        body.contains(&format!("[0123456](https://github.com/o/r/commit/{SHA})")),
        "{body}"
    );
    assert!(body.contains(RUN_URL), "{body}");
    assert!(body.contains("- Attempts: 3"), "{body}");
    assert!(
        body.contains("- test (linux-x64)\n- test (darwin-arm64)\n"),
        "{body}"
    );
    assert!(!body.contains("- lint"), "{body}");
}

#[test]
fn main_failure_on_third_attempt_updates_the_open_issue() {
    let fake = Fake::new();
    fake.main_run("completed", Some("timed_out"), 3);
    fake.open_issue(TITLE);
    let commands = fake.commands();
    assert_eq!(commands.len(), 1, "{commands:?}");
    assert!(
        commands[0].starts_with("gh issue edit 12 -R o/r --body-file "),
        "{commands:?}"
    );
}

#[test]
fn main_success_closes_the_open_issue() {
    let fake = Fake::new();
    fake.main_run("completed", Some("success"), 1);
    fake.open_issue(TITLE);
    assert_eq!(
        fake.commands(),
        [format!(
            "gh issue close 12 -R o/r --comment main passes again: ci run {RUN_URL} on [0123456](https://github.com/o/r/commit/{SHA})."
        )]
    );
}

#[test]
fn main_success_without_the_issue_changes_nothing() {
    let fake = Fake::new();
    fake.main_run("completed", Some("success"), 1);
    fake.open_issue("something else");
    assert_eq!(fake.commands(), Vec::<String>::new());
}

#[test]
fn main_cancelled_or_in_progress_changes_nothing() {
    for (status, conclusion) in [("completed", Some("cancelled")), ("in_progress", None)] {
        let fake = Fake::new();
        fake.main_run(status, conclusion, 1);
        fake.open_issue(TITLE);
        assert_eq!(fake.commands(), Vec::<String>::new(), "{status}");
    }
}

#[test]
fn parallel_invocations_use_symlinked_fake_gh() {
    let sample = Fake::new();
    assert!(
        std::fs::symlink_metadata(sample.root.join("gh"))
            .unwrap()
            .file_type()
            .is_symlink(),
        "fake gh must be a symlink so parallel fork/exec never hits ETXTBSY"
    );

    let handles: Vec<_> = (0..16)
        .map(|_| {
            std::thread::spawn(|| {
                let fake = Fake::new();
                fake.main_run("completed", Some("failure"), 1);
                assert_eq!(fake.commands(), [RERUN]);
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
}
