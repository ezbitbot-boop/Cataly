//! Git for lanes (LANE req. 15b, 60-61): worktree creation and non-forced removal and the
//! unsent-work check. Every call runs without a shell, with the repository-redirecting variables
//! absent (the runner passes only its allow-list) and the C locale, here or on the lane's worker
//! ([`Place`]).

use std::path::Path;
use std::time::Duration;

use super::checks::CLEAN_ENV;
use crate::sys::command::{self, Output, Spec};
use crate::worker::Place;

const LOCAL: Duration = Duration::from_secs(60);
const CAP: u64 = 1024 * 1024;

pub(super) async fn git(
    place: &Place,
    cwd: &Path,
    args: &[&str],
    limit: Duration,
) -> Result<(bool, String), String> {
    let mut line = vec!["git".to_string()];
    line.extend(args.iter().map(|a| (*a).to_string()));
    let done = place
        .run(&Spec {
            argv: &line,
            cwd: Some(cwd),
            env: &CLEAN_ENV,
            timeout: limit,
            kill_grace: command::KILL_GRACE,
            output_cap: CAP,
            output: Output::Capture,
        })
        .await?;
    if done.timed_out || done.truncated {
        return Err(format!(
            "git {} did not finish within its bounds",
            args.join(" ")
        ));
    }
    Ok((
        done.success(),
        String::from_utf8_lossy(&done.stdout).into_owned(),
    ))
}

/// Whether a Git repository of its own lies anywhere below the checkout `dir`: a `.git` entry
/// other than the checkout's own, or a bare repository (a `HEAD` file beside `objects` and
/// `refs`). Git lists such a repository as one folder and never looks at its commits. A search
/// that cannot finish is an error.
pub(super) async fn holds_repository(
    place: &Place,
    dir: &Path,
    limit: Duration,
) -> Result<bool, String> {
    let line = [
        "find", ".", "-path", "./.git", "-prune", "-o", "(", "-name", ".git", "-o", "-name",
        "HEAD", "-type", "f", "-execdir", "test", "-d", "objects", "-a", "-d", "refs", ";", ")",
        "-print",
    ]
    .map(str::to_string);
    let done = place
        .run(&Spec {
            argv: &line,
            cwd: Some(dir),
            env: &CLEAN_ENV,
            timeout: limit,
            kill_grace: command::KILL_GRACE,
            output_cap: CAP,
            output: Output::Capture,
        })
        .await?;
    if done.timed_out || done.truncated || !done.success() {
        return Err("the search for repositories below the worktree did not finish".into());
    }
    Ok(!done.stdout.is_empty())
}

/// Creates a worktree on a new branch; refused when the path exists (LANE req. 15b).
pub(crate) async fn add_worktree(
    repo: &Path,
    path: &str,
    branch: &str,
    base: &str,
) -> Result<(), String> {
    // Check for blanks without changing the recorded path or Git's revision expression.
    for (label, arg) in [("path", path), ("branch", branch), ("base", base)] {
        if arg.trim().is_empty() {
            return Err(format!("worktree {label} must not be empty"));
        }
        if arg.starts_with('-') {
            return Err(format!("worktree {label} must not start with '-'"));
        }
    }
    match repo.join(path).symlink_metadata() {
        Ok(_) => return Err(format!("the worktree path {path} exists")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("cannot check the worktree path {path}: {e}")),
    }
    let (ok, _) = git(
        &Place::Local,
        repo,
        &["worktree", "add", "-b", branch, path, base],
        LOCAL,
    )
    .await?;
    if ok {
        Ok(())
    } else {
        Err(format!("git worktree add {path} failed"))
    }
}

/// Unsent work in one checkout: tracked changes or commits on no remote. Untracked files do not
/// count; git state that cannot be read counts (LANE req. 60). `None` when it is not a checkout.
pub(crate) async fn unsent(place: &Place, dir: &Path) -> Option<String> {
    match git(place, dir, &["rev-parse", "--is-inside-work-tree"], LOCAL).await {
        Ok((true, out)) if out.trim() == "true" => {}
        Ok(_) => return None,
        Err(e) => return Some(format!("{}: git state unreadable ({e})", dir.display())),
    }
    match git(
        place,
        dir,
        &["status", "--porcelain", "--untracked-files=no"],
        LOCAL,
    )
    .await
    {
        Ok((true, out)) if out.trim().is_empty() => {}
        Ok((true, _)) => return Some(format!("{}: uncommitted tracked changes", dir.display())),
        _ => return Some(format!("{}: git status unreadable", dir.display())),
    }
    // A local-only repository has nothing to send. Dirty tracked files above remain protected.
    match git(place, dir, &["remote"], LOCAL).await {
        Ok((true, out)) if out.trim().is_empty() => return None,
        Ok((true, _)) => {}
        _ => return Some(format!("{}: remotes unreadable", dir.display())),
    }
    match git(
        place,
        dir,
        &["rev-list", "--count", "HEAD", "--not", "--remotes"],
        LOCAL,
    )
    .await
    {
        Ok((true, out)) if out.trim() == "0" => None,
        Ok((true, out)) => Some(format!(
            "{}: {} commits on no remote",
            dir.display(),
            out.trim()
        )),
        // A repository without commits has nothing to send.
        Ok((false, _)) => match git(place, dir, &["rev-parse", "HEAD"], LOCAL).await {
            Ok((false, _)) => None,
            _ => Some(format!("{}: commits unreadable", dir.display())),
        },
        Err(e) => Some(format!("{}: commits unreadable ({e})", dir.display())),
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::process::Command;

    use super::*;
    use crate::sys::fs::tests::scratch;

    fn git_cmd(repo: &Path, args: &[&str]) {
        let status = Command::new("git")
            .arg("-C")
            .arg(repo)
            .args(args)
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE")
            .status()
            .expect("spawn git");
        assert!(status.success(), "git {args:?} failed: {status}");
    }

    fn init_repo(tag: &str) -> (crate::sys::fs::tests::Scratch, PathBuf) {
        let dir = scratch(tag);
        let repo = dir.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        git_cmd(&repo, &["init"]);
        std::fs::write(repo.join("README.md"), "hello\n").unwrap();
        git_cmd(&repo, &["add", "README.md"]);
        git_cmd(
            &repo,
            &[
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@e",
                "commit",
                "--no-gpg-sign",
                "-m",
                "init",
            ],
        );
        (dir, repo)
    }

    #[tokio::test]
    async fn add_worktree_refuses_existing_relative_path_and_dangling_symlink() {
        let (_dir, repo) = init_repo("lanes-git-exists");
        std::fs::create_dir_all(repo.join("wt-existing")).unwrap();
        let err = add_worktree(&repo, "wt-existing", "feat/existing", "HEAD")
            .await
            .unwrap_err();
        assert_eq!(err, "the worktree path wt-existing exists");

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(repo.join("missing-target"), repo.join("wt-dangling"))
                .unwrap();
            let err = add_worktree(&repo, "wt-dangling", "feat/dangling", "HEAD")
                .await
                .unwrap_err();
            assert_eq!(err, "the worktree path wt-dangling exists");
        }
    }

    #[tokio::test]
    async fn add_worktree_rejects_blank_or_flag_inputs_and_keeps_the_path() {
        let (_dir, repo) = init_repo("lanes-git-guards");
        for (path, branch, base) in [
            ("", "feat/a", "HEAD"),
            ("   ", "feat/a", "HEAD"),
            ("wt-a", "   ", "HEAD"),
            ("wt-a", "feat/a", "   "),
            ("--force", "feat/a", "HEAD"),
            ("wt-a", "-f", "HEAD"),
            ("wt-a", "feat/a", "--orphan"),
        ] {
            let err = add_worktree(&repo, path, branch, base).await.unwrap_err();
            assert!(
                err.contains("must not be empty") || err.contains("must not start with '-'"),
                "unexpected error for ({path:?}, {branch:?}, {base:?}): {err}"
            );
        }

        let path = if cfg!(windows) {
            "  wt-clean"
        } else {
            "  wt-clean  "
        };
        add_worktree(&repo, path, "feat/one", "HEAD")
            .await
            .expect("valid worktree arguments should succeed");
        assert!(repo.join(path).join("README.md").exists());
    }
}
