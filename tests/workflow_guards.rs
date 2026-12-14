//! Guard live security, portability, determinism, and branch-gating contracts in `.github/`.
#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use regex::Regex;

const ROOT: &str = env!("CARGO_MANIFEST_DIR");

fn workflow_files() -> Vec<PathBuf> {
    let dir = Path::new(ROOT).join(".github/workflows");
    let mut files: Vec<PathBuf> = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension()
                .is_some_and(|ext| ext == "yml" || ext == "yaml")
        })
        .collect();
    files.sort();
    assert!(!files.is_empty(), "expected workflows in {}", dir.display());
    files
}

fn action_files() -> Vec<PathBuf> {
    let dir = Path::new(ROOT).join(".github/actions");
    let mut files = Vec::new();
    if let Ok(entries) = fs::read_dir(&dir) {
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                for name in ["action.yml", "action.yaml"] {
                    let candidate = path.join(name);
                    if candidate.is_file() {
                        files.push(candidate);
                    }
                }
            }
        }
    }
    files.sort();
    files
}

fn parse_jobs(yaml: &str) -> BTreeMap<String, Vec<String>> {
    let mut jobs: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut in_jobs = false;
    let mut current_job: Option<String> = None;

    for raw_line in yaml.lines() {
        let trimmed_end = raw_line.trim_end();
        if !in_jobs {
            if trimmed_end == "jobs:" {
                in_jobs = true;
            }
            continue;
        }
        if !trimmed_end.is_empty() && !trimmed_end.starts_with(' ') && !trimmed_end.starts_with('#')
        {
            break;
        }
        if let Some(rest) = trimmed_end.strip_prefix("  ")
            && !rest.starts_with(' ')
            && !rest.starts_with('#')
            && let Some(job_id) = rest.strip_suffix(':')
            && !job_id.is_empty()
            && !job_id.contains(' ')
        {
            current_job = Some(job_id.to_owned());
            jobs.entry(job_id.to_owned()).or_default();
            continue;
        }
        if let Some(job) = current_job.as_ref() {
            jobs.get_mut(job).unwrap().push(trimmed_end.to_owned());
        }
    }

    jobs
}

fn rel(path: &Path) -> String {
    path.strip_prefix(ROOT)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}

#[test]
fn all_external_actions_are_pinned_to_commit_sha_with_tag_comment() {
    let uses_re = Regex::new(r"^\s*(?:-\s*)?uses:\s*(.+)$").unwrap();
    let pinned_re = Regex::new(
        r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_./-]+)?@[0-9a-f]{40}\s+#\s+v[0-9]",
    )
    .unwrap();

    let mut files = workflow_files();
    files.extend(action_files());

    let mut failures = Vec::new();
    for path in files {
        let text = fs::read_to_string(&path).unwrap();
        for (idx, line) in text.lines().enumerate() {
            let trimmed = line.trim_start();
            if trimmed.starts_with('#') {
                continue;
            }
            let Some(caps) = uses_re.captures(line) else {
                continue;
            };
            let target = caps.get(1).unwrap().as_str().trim();
            if target.starts_with("./") || target.starts_with("docker://") {
                continue;
            }
            if !pinned_re.is_match(target) {
                failures.push(format!(
                    "{}:{}: unpinned action `{target}`",
                    rel(&path),
                    idx + 1
                ));
            }
        }
    }

    assert!(
        failures.is_empty(),
        "external GitHub Actions must pin a 40-char commit SHA with `# v...` comment:\n{}",
        failures.join("\n")
    );
}

#[test]
fn every_workflow_declares_permissions_and_every_job_has_timeout() {
    let mut failures = Vec::new();

    for path in workflow_files() {
        let text = fs::read_to_string(&path).unwrap();
        let has_top_permissions = text.lines().any(|line| line.starts_with("permissions:"));
        if !has_top_permissions {
            failures.push(format!("{}: missing top-level `permissions:`", rel(&path)));
        }

        let jobs = parse_jobs(&text);
        if jobs.is_empty() {
            failures.push(format!("{}: parsed zero jobs", rel(&path)));
        }
        for (job_id, body) in jobs {
            let is_reusable_call = body.iter().any(|l| l.starts_with("    uses:"));
            if is_reusable_call {
                continue;
            }
            let has_timeout = body.iter().any(|l| l.starts_with("    timeout-minutes:"));
            if !has_timeout {
                failures.push(format!(
                    "{}: job `{job_id}` is missing `timeout-minutes:`",
                    rel(&path)
                ));
            }
        }
    }

    assert!(
        failures.is_empty(),
        "workflow security/timeout contract violations:\n{}",
        failures.join("\n")
    );
}

#[test]
fn workflows_keep_forks_opt_in_and_untrusted_prs_on_hosted_runners() {
    for path in workflow_files() {
        let text = fs::read_to_string(&path).unwrap();
        for (id, body) in parse_jobs(&text) {
            if !body.iter().any(|line| line.starts_with("    needs:")) {
                let guard = if path.ends_with("ci-watch.yml") {
                    "github.repository == 'vntrevx/Cataly' &&"
                } else {
                    "github.repository == 'vntrevx/Cataly' || vars.FORK_CI == 'on'"
                };
                assert!(
                    body.iter().any(|line| line.contains(guard)),
                    "{}: missing fork guard on {id}",
                    rel(&path)
                );
            }
            if body.iter().any(|line| line.contains("self-hosted")) {
                assert!(
                    body.iter()
                        .any(|line| line.contains("vars.CUE_RUNNER == 'on'"))
                );
                if text.contains("  pull_request:") {
                    assert!(body.iter().any(|line| line.contains(
                        "github.event.pull_request.head.repo.full_name == github.repository"
                    )));
                }
            }
        }
    }
}

#[test]
fn every_workflow_cargo_command_uses_locked() {
    let cargo_re = Regex::new(r"\bcargo\s+(build|test|clippy|doc|metadata)\b").unwrap();
    let mut failures = Vec::new();

    for path in workflow_files() {
        let text = fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        let mut idx = 0;
        while idx < lines.len() {
            let line = lines[idx];
            let trimmed = line.trim_start();
            if trimmed.starts_with('#') || !cargo_re.is_match(line) {
                idx += 1;
                continue;
            }
            let start_line = idx + 1;
            let mut command = line.to_owned();
            while command.trim_end().ends_with('\\') && idx + 1 < lines.len() {
                idx += 1;
                command.push(' ');
                command.push_str(lines[idx].trim());
            }
            if !command.contains("--locked") {
                failures.push(format!(
                    "{}:{start_line}: cargo invocation missing `--locked`: {}",
                    rel(&path),
                    trimmed
                ));
            }
            idx += 1;
        }
    }

    assert!(
        failures.is_empty(),
        "every workflow cargo command must pass `--locked`:\n{}",
        failures.join("\n")
    );
}

#[test]
fn ci_preserves_protected_check_names_and_release_gates() {
    let path = Path::new(ROOT).join(".github/workflows/ci.yml");
    let text = fs::read_to_string(&path).unwrap();
    assert!(text.contains("branches: [main]"));
    assert!(text.contains("  pull_request:"));
    let jobs = parse_jobs(&text);
    for (id, name) in [
        ("targets", "targets"),
        ("deny", "cargo deny"),
        (
            "build",
            "${{ matrix.voice && 'build with voice' || 'build' }} (${{ matrix.target }})",
        ),
        (
            "contract",
            "contract against ${{ matrix.omp_name }} (${{ matrix.target }})",
        ),
        ("release", "release build (${{ matrix.target }})"),
        ("smoke", "release smoke (${{ matrix.target }})"),
    ] {
        let actual = jobs[id]
            .iter()
            .find_map(|line| line.strip_prefix("    name: "));
        assert_eq!(actual, Some(name), "changed the status context for {id}");
    }
    let policy =
        fs::read_to_string(Path::new(ROOT).join(".github/workflows/provenance.yml")).unwrap();
    assert!(
        parse_jobs(&policy)["provenance"]
            .iter()
            .any(|line| line == "    name: provenance")
    );
}

#[test]
fn workflows_and_jobs_have_clear_display_names_and_valid_workflow_run_links() {
    let mut workflow_names = BTreeSet::new();
    let mut workflow_run_refs: Vec<(String, String)> = Vec::new();
    let mut failures = Vec::new();

    for path in workflow_files() {
        let text = fs::read_to_string(&path).unwrap();
        let file = rel(&path);

        let name = text
            .lines()
            .find_map(|line| line.strip_prefix("name:").map(str::trim));
        match name {
            Some(val) if !val.is_empty() => {
                workflow_names.insert(val.trim_matches(['"', '\'']).to_owned());
            }
            _ => failures.push(format!("{file}: missing top-level `name:`")),
        }

        let mut in_workflow_run = false;
        for line in text.lines() {
            if line.starts_with("  workflow_run:") {
                in_workflow_run = true;
                continue;
            }
            if in_workflow_run {
                if !line.is_empty()
                    && !line.starts_with("    ")
                    && !line.trim_start().starts_with('#')
                {
                    in_workflow_run = false;
                    continue;
                }
                if let Some(rest) = line.strip_prefix("    workflows:") {
                    for item in rest.trim().trim_matches(['[', ']']).split(',') {
                        let wf = item.trim().trim_matches(['"', '\'']);
                        if !wf.is_empty() {
                            workflow_run_refs.push((file.clone(), wf.to_owned()));
                        }
                    }
                }
            }
        }

        for (job_id, body) in parse_jobs(&text) {
            let job_name = body
                .iter()
                .find_map(|l| l.strip_prefix("    name:").map(str::trim));
            if job_name.is_none_or(str::is_empty) {
                failures.push(format!(
                    "{file}: job `{job_id}` is missing explicit `name:`"
                ));
            }
        }
    }

    for (file, referenced) in workflow_run_refs {
        if !workflow_names.contains(&referenced) {
            failures.push(format!(
                "{file}: `workflow_run.workflows` references `{referenced}`, which matches no workflow `name:` ({workflow_names:?})"
            ));
        }
    }

    assert!(
        failures.is_empty(),
        "workflow display-name / workflow_run reference violations:\n{}",
        failures.join("\n")
    );
}
