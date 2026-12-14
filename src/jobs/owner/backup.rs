//! Backup of a git working tree to a private repository with a secret scan (OJ-15): stage every
//! change, scan what is staged with the built-in token shapes and the owner's patterns, refuse files
//! over the size limit, and only then commit with the configured identity and push to the configured
//! branch. Never force-pushes, rewrites history or pulls. A refusal unstages everything and alerts
//! once per distinct set of files, naming files and rule but never the matched text. The Cataly home
//! backup also reads the remote repository's visibility before every push and refuses unless GitHub
//! says it is private (decision 16): a repository made public after setup gets nothing more.

use std::path::{Path, PathBuf};
use std::time::Duration;

use super::Tick;
use crate::config::owner::Backup;
use crate::jobs::event::{Emit, EventKind, Severity, one_line};
use crate::sys::secrets;
use serde_json::Value;

const LOCAL: Duration = Duration::from_secs(60);
const PUSH: Duration = Duration::from_secs(300);
const GIT_CAP: u64 = 4 * 1024 * 1024;
const SCAN: &str = "scan";
const PUSHED: &str = "push";
const GH: Duration = Duration::from_secs(60);
const GH_CAP: u64 = 1024 * 1024;

/// `owner/name` as GitHub allows it.
pub(crate) fn valid_repo(repo: &str) -> bool {
    let part = |s: &str| {
        !s.is_empty()
            && s.len() <= 100
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
            && !s.starts_with('.')
    };
    repo.split_once('/')
        .is_some_and(|(o, n)| part(o) && part(n))
}

/// What `gh api repos/<repo>` said, as its JSON or its error text: `Some(true)` private,
/// `Some(false)` public, `None` absent (decision 16).
pub(crate) fn private(repo: &str, answer: Result<&Value, &str>) -> Result<Option<bool>, String> {
    match answer {
        Ok(v) => v
            .get("private")
            .and_then(Value::as_bool)
            .map(Some)
            .ok_or_else(|| format!("gh did not say whether {repo} is private")),
        Err(stderr) if stderr.contains("404") || stderr.contains("Not Found") => Ok(None),
        Err(stderr) => Err(format!(
            "gh could not read {repo}: {}",
            secrets::mask(
                stderr
                    .lines()
                    .find(|l| !l.trim().is_empty())
                    .unwrap_or_default()
            )
        )),
    }
}

/// Where a remote URL points: a GitHub repository, a path on this machine, or elsewhere.
#[derive(Debug, PartialEq, Eq)]
enum Place {
    GitHub(String),
    Local,
    Elsewhere,
}

fn is_github_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("github.com") || host.eq_ignore_ascii_case("ssh.github.com")
}

fn github_path(url: &str) -> Option<&str> {
    if let Some(rest) = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("ssh://"))
    {
        let (authority, path) = rest.split_once('/')?;
        if authority.contains(['?', '#', '\\']) {
            return None;
        }
        let host_port = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
        let host = match host_port.rsplit_once(':') {
            Some((h, port)) => {
                if !port.bytes().all(|b| b.is_ascii_digit()) || port.parse::<u16>().ok()? == 0 {
                    return None;
                }
                h
            }
            None => host_port,
        };
        return is_github_host(host).then_some(path);
    }
    if url.contains("://") {
        return None;
    }
    let (lhs, path) = url.split_once(':')?;
    let host = lhs.rsplit_once('@').map_or(lhs, |(_, h)| h);
    (!lhs.contains(['/', '\\']) && is_github_host(host)).then_some(path)
}

/// A share (including a file URL with an authority) is not a local backup. Git on
/// Unix reads a drive-like `D:/path` as an SSH remote on host D.
fn local_path(url: &str) -> bool {
    if let Some(rest) = url.strip_prefix("file:///") {
        // Git decodes file URLs before opening them. A second separator starts a UNC path.
        return !rest.starts_with(['/', '\\'])
            && !rest
                .get(..3)
                .is_some_and(|s| s.eq_ignore_ascii_case("%2f") || s.eq_ignore_ascii_case("%5c"));
    }
    if let Some(rest) = url.strip_prefix('/') {
        return !rest.starts_with(['/', '\\']);
    }
    #[cfg(windows)]
    {
        use std::path::{Component, Prefix};
        // Git for Windows also accepts file://C:/path. Require a local drive
        // after the scheme, not a host name or a UNC share.
        let path = Path::new(url.strip_prefix("file://").unwrap_or(url));
        path.is_absolute()
            && matches!(
                path.components().next(),
                Some(Component::Prefix(p)) if matches!(p.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_))
            )
    }
    #[cfg(not(windows))]
    false
}

fn place(url: &str) -> Place {
    if local_path(url) {
        return Place::Local;
    }
    match github_path(url).map(|p| {
        let trimmed = p.trim_end_matches('/');
        trimmed.strip_suffix(".git").unwrap_or(trimmed)
    }) {
        Some(repo) if valid_repo(repo) => Place::GitHub(repo.to_string()),
        _ => Place::Elsewhere,
    }
}

struct Git<'t, 'a> {
    t: &'t Tick<'a>,
    dir: &'t Path,
    index: Option<PathBuf>,
}

impl Git<'_, '_> {
    async fn run(
        &self,
        args: &[&str],
        limit: Duration,
    ) -> Result<crate::sys::command::Finished, String> {
        let mut line = vec![
            "git".to_string(),
            "-C".to_string(),
            self.dir.display().to_string(),
        ];
        line.extend(args.iter().map(|a| (*a).to_string()));
        let index = self.index.as_ref().map(|p| p.display().to_string());
        let mut env = vec![("GIT_TERMINAL_PROMPT", "0"), ("GIT_OPTIONAL_LOCKS", "0")];
        #[cfg(test)]
        env.extend(tests::GIT_CONFIG_ENV);
        if let Some(index) = &index {
            env.push(("GIT_INDEX_FILE", index.as_str()));
        }
        self.t.command(&line, None, &env, limit, GIT_CAP).await
    }

    async fn ok(&self, args: &[&str], limit: Duration) -> Result<Vec<u8>, String> {
        let done = self.run(args, limit).await?;
        if !done.success() {
            return Err(format!(
                "git {} failed: {}",
                args.first().unwrap_or(&""),
                super::said(&done)
            ));
        }
        Ok(done.stdout)
    }

    async fn stage(&self, home: bool) -> Result<(), String> {
        self.ok(&["add", "-A"], LOCAL).await?;
        if home {
            // Older homes already track logs. Remove only index entries, keeping files and history.
            // An exclude pathspec on `add` fails once the home ignores `logs`, so unstage after.
            self.ok(
                &[
                    "rm",
                    "--cached",
                    "-r",
                    "-f",
                    "--ignore-unmatch",
                    "--",
                    ":(top)logs",
                ],
                LOCAL,
            )
            .await?;
        }
        Ok(())
    }
}

/// Paths in `-z` output.
fn nul_list(bytes: &[u8]) -> Vec<String> {
    bytes
        .split(|b| *b == 0)
        .filter(|p| !p.is_empty())
        .map(|p| String::from_utf8_lossy(p).into_owned())
        .collect()
}

pub(super) async fn tick(t: &mut Tick<'_>, b: &Backup) -> Result<(), String> {
    let git_dir = b.dir.join(".git");
    if git_dir.join("index.lock").exists() {
        return Err("a git lock is held by another process; skipped".into());
    }
    if b.include_cataly && !t.dry {
        cataly_files(t, b).await?;
    }
    // A dry tick stages into a private copy of the index, so the real index is never touched.
    let index = if t.dry {
        let copy = t.ctx.files_dir.join(format!("backup-{}.index", t.job.name));
        let _ = std::fs::remove_file(&copy);
        if git_dir.join("index").exists() {
            std::fs::copy(git_dir.join("index"), &copy).map_err(|e| format!("index copy: {e}"))?;
        }
        Some(copy)
    } else {
        None
    };
    let result = run(
        t,
        b,
        &Git {
            t,
            dir: &b.dir,
            index: index.clone(),
        },
    )
    .await;
    if let Some(copy) = index {
        let _ = std::fs::remove_file(copy);
    }
    let outcome = result?;
    apply(t, outcome);
    Ok(())
}

/// The Cataly home backup (owner decision 16): the config file copied to `config/cataly.toml` and a
/// consistent store snapshot at `store/cataly.db`, both scanned like every other file. The live
/// store, its WAL and journal stay ignored.
async fn cataly_files(t: &Tick<'_>, b: &Backup) -> Result<(), String> {
    let config = b.dir.join("config");
    std::fs::create_dir_all(&config).map_err(|e| format!("config copy: {}", e.kind()))?;
    copy_config(&t.ctx.config_file, &config.join("cataly.toml"))?;
    let store = b.dir.join("store");
    std::fs::create_dir_all(&store).map_err(|e| format!("store snapshot: {}", e.kind()))?;
    let tmp = store.join(".cataly.db.tmp");
    let _ = std::fs::remove_file(&tmp);
    let target = tmp.clone();
    t.ctx
        .store
        .read(move |r| r.snapshot_into(&target))
        .await
        .map_err(|e| format!("store snapshot: {e}"))?;
    std::fs::rename(&tmp, store.join("cataly.db"))
        .map_err(|e| format!("store snapshot: {}", e.kind()))
}

/// Mirror an absent config, but never mistake a read failure for a deletion.
fn copy_config(source: &Path, copy: &Path) -> Result<(), String> {
    match crate::sys::fs::read_private(source, 1024 * 1024)
        .map_err(|e| format!("config copy: {e}"))?
    {
        Some(bytes) => {
            crate::sys::fs::write_atomic(copy, &bytes).map_err(|e| format!("config copy: {e}"))
        }
        None => match std::fs::remove_file(copy) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(format!("config copy: {e}")),
        },
    }
}

/// What a tick found, applied to memory and events after git is done.
enum Found {
    Nothing {
        push: Option<Result<(), String>>,
    },
    Refused {
        files: Vec<String>,
        rule: String,
    },
    Committed {
        commit: String,
        push: Option<Result<(), String>>,
    },
}

async fn run(t: &Tick<'_>, b: &Backup, git: &Git<'_, '_>) -> Result<Found, String> {
    let own = own_files_not_ignored(t, b, git).await?;
    git.stage(b.include_cataly).await?;
    let staged = nul_list(
        &git.ok(&["diff", "--cached", "--name-only", "-z"], LOCAL)
            .await?,
    );
    if staged.is_empty() && own.is_empty() {
        // A stopped tick can leave a commit without recording its pending push.
        let push = if t.dry || (t.memory.get(PUSHED, "pending").is_none() && !ahead(git, b).await?)
        {
            None
        } else {
            Some(push(git, b).await)
        };
        return Ok(Found::Nothing { push });
    }
    let mut hits: Vec<(String, String)> = own
        .into_iter()
        .map(|f| {
            (
                f,
                "the hub's own config or secrets, not ignored".to_string(),
            )
        })
        .collect();
    for path in &staged {
        if b.include_cataly && (path == "logs" || path.starts_with("logs/")) {
            continue; // Only staged removals from the index; the local files remain.
        }
        let full = b.dir.join(path);
        let Ok(meta) = std::fs::symlink_metadata(&full) else {
            continue; // a staged deletion
        };
        if !meta.is_file() {
            continue;
        }
        if meta.len() > b.max_file_bytes {
            hits.push((
                path.clone(),
                format!("file over {} MiB", b.max_file_bytes / 1024 / 1024),
            ));
            continue;
        }
        let bytes = std::fs::read(&full).map_err(|e| format!("reading {path}: {}", e.kind()))?;
        if let Some(rule) = secrets::find_rule(&bytes) {
            hits.push((path.clone(), rule.to_string()));
            continue;
        }
        let text = String::from_utf8_lossy(&bytes);
        if let Some(re) = b.patterns.iter().find(|re| re.is_match(&text)) {
            hits.push((path.clone(), format!("owner pattern {}", re.as_str())));
        }
    }
    if !hits.is_empty() {
        git.ok(&["reset", "-q"], LOCAL).await?;
        hits.sort();
        let mut rules: Vec<String> = hits.iter().map(|(_, r)| r.clone()).collect();
        rules.sort();
        rules.dedup();
        return Ok(Found::Refused {
            files: hits.into_iter().map(|(f, _)| f).collect(),
            rule: rules.join("; "),
        });
    }
    if t.dry {
        return Ok(Found::Committed {
            commit: "dry run, not committed".into(),
            push: None,
        });
    }
    let message = format!(
        "backup {}",
        jiff::Timestamp::from_millisecond(t.now)
            .map_or_else(|_| t.now.to_string(), |s| s.to_string())
    );
    let name = format!("user.name={}", b.name);
    let email = format!("user.email={}", b.email);
    git.ok(
        &[
            "-c",
            &name,
            "-c",
            &email,
            "commit",
            "-q",
            "--no-verify",
            "--no-gpg-sign",
            "-m",
            &message,
        ],
        LOCAL,
    )
    .await?;
    let head = git.ok(&["rev-parse", "--short", "HEAD"], LOCAL).await?;
    Ok(Found::Committed {
        commit: String::from_utf8_lossy(&head).trim().to_string(),
        push: Some(push(git, b).await),
    })
}

/// The hub's config file or secrets directory inside the tree and not ignored (OJ req. 40).
async fn own_files_not_ignored(
    t: &Tick<'_>,
    b: &Backup,
    git: &Git<'_, '_>,
) -> Result<Vec<String>, String> {
    let config = t.ctx.config_file.clone();
    let secrets = config.parent().map(|d| d.join("secrets"));
    let mut found = Vec::new();
    for path in [Some(config), secrets].into_iter().flatten() {
        let Ok(rel) = path.strip_prefix(&b.dir) else {
            continue;
        };
        if !path.exists() {
            continue;
        }
        let rel = rel.display().to_string();
        let done = git.run(&["check-ignore", "-q", &rel], LOCAL).await?;
        match done.exit {
            crate::sys::command::Exit::Code(0) => {}
            crate::sys::command::Exit::Code(1) => found.push(rel),
            _ => return Err(format!("git check-ignore failed: {}", super::said(&done))),
        }
    }
    Ok(found)
}

/// Commits absent from the backup target. A missing remote-tracking ref counts every commit; an
/// unborn HEAD has none.
async fn ahead(git: &Git<'_, '_>, b: &Backup) -> Result<bool, String> {
    let target = format!("refs/remotes/{}/{}", b.remote, b.branch);
    let count = git
        .ok(
            &[
                "rev-list",
                "--count",
                "--ignore-missing",
                "HEAD",
                "--not",
                &target,
            ],
            LOCAL,
        )
        .await?;
    Ok(String::from_utf8_lossy(&count)
        .trim()
        .parse::<u64>()
        .is_ok_and(|count| count > 0))
}

/// Pushes HEAD to the configured branch. Never forced.
async fn push(git: &Git<'_, '_>, b: &Backup) -> Result<(), String> {
    if b.include_cataly {
        remote_is_private(git, b).await?;
    }
    let target = format!("HEAD:refs/heads/{}", b.branch);
    let done = git
        .run(&["push", "--quiet", &b.remote, &target], PUSH)
        .await?;
    if done.success() {
        Ok(())
    } else {
        Err(super::said(&done))
    }
}

/// One git read that may find nothing.
async fn git_value(git: &Git<'_, '_>, args: &[&str]) -> Result<Option<String>, String> {
    let done = git.run(args, LOCAL).await?;
    Ok(done
        .success()
        .then(|| String::from_utf8_lossy(&done.stdout).trim().to_string())
        .filter(|v| !v.is_empty()))
}

/// Decision 16, before every push of the Cataly home: every push URL as configured and as Git
/// expands it must be a GitHub repository that reads back private, or a local path. Anything
/// else, a public or missing repository, or a visibility that cannot be read, refuses the push.
async fn remote_is_private(git: &Git<'_, '_>, b: &Backup) -> Result<(), String> {
    let pushurl = format!("remote.{}.pushurl", b.remote);
    let url = format!("remote.{}.url", b.remote);
    let configured = match git_value(git, &["config", "--get-all", &pushurl]).await? {
        Some(found) => found,
        None => git_value(git, &["config", "--get-all", &url])
            .await?
            .unwrap_or_else(|| b.remote.clone()),
    };
    let expanded = git_value(git, &["remote", "get-url", "--push", "--all", &b.remote]).await?;
    let mut urls: Vec<_> = configured
        .lines()
        .chain(expanded.as_deref().into_iter().flat_map(str::lines))
        .collect();
    urls.sort_unstable();
    urls.dedup();
    for url in urls {
        let repo = match place(url) {
            Place::Local => continue,
            Place::GitHub(repo) => repo,
            Place::Elsewhere => {
                return Err(format!(
                    "refused: the remote {} is not a GitHub repository whose visibility can be read",
                    b.remote
                ));
            }
        };
        let argv: Vec<String> = ["gh", "api", &format!("repos/{repo}")]
            .iter()
            .map(|w| (*w).to_string())
            .collect();
        let done = git
            .t
            .command(&argv, None, &super::GH_ENV, GH, GH_CAP)
            .await?;
        if done.timed_out {
            return Err(format!(
                "refused: gh did not say within 60 s whether {repo} is private"
            ));
        }
        let stderr = String::from_utf8_lossy(&done.stderr);
        let json = done
            .success()
            .then(|| serde_json::from_slice::<Value>(&done.stdout).ok())
            .flatten();
        let answer = match (&json, done.success()) {
            (Some(v), _) => Ok(v),
            (None, true) => Err("gh printed no JSON"),
            (None, false) => Err(stderr.as_ref()),
        };
        match private(&repo, answer) {
            Ok(Some(true)) => {}
            Ok(Some(false)) => {
                return Err(format!(
                    "refused: {repo} is public; the home backup never pushes to a public repository"
                ));
            }
            Ok(None) => return Err(format!("refused: GitHub does not show {repo}")),
            Err(e) => return Err(format!("refused: {e}")),
        }
    }
    Ok(())
}

fn apply(t: &mut Tick<'_>, found: Found) {
    let push = match found {
        Found::Nothing { push } => push,
        Found::Refused { files, rule } => {
            let list = files.join(", ");
            // The alert repeats only when the set of files changes.
            if t.memory.transition(SCAN, "refused", &list) {
                t.emit(
                    Emit::new(EventKind::BackupRefused, Severity::Error, true, SCAN)
                        .with("files", one_line(&list, 300))
                        .with("rule", rule),
                );
            }
            None
        }
        Found::Committed { commit, push } => {
            if t.memory.clear(SCAN, "refused").is_some() {
                t.emit(
                    Emit::new(EventKind::BackupClean, Severity::Info, false, SCAN)
                        .with("commit", &commit),
                );
            }
            if !t.dry {
                t.memory.transition(PUSHED, "pending", &commit);
            }
            push
        }
    };
    match push {
        Some(Ok(())) => {
            t.memory.clear(PUSHED, "pending");
            t.memory.clear(PUSHED, "error");
        }
        Some(Err(reason)) if t.memory.transition(PUSHED, "error", &reason) => {
            t.emit(
                Emit::new(EventKind::BackupPushFailed, Severity::Warning, true, PUSHED)
                    .with("reason", reason),
            );
        }
        Some(Err(_)) | None => {}
    }
}

#[cfg(test)]
mod tests {
    use crate::config::file::toml_string;
    use crate::jobs::owner::tests::live_tick;
    use crate::jobs::tests::ctx_with;
    use std::path::Path;
    use std::process::Command;

    use super::{Place, place, private, valid_repo};
    use serde_json::json;

    // Fixture setup and backup ticks both ignore host settings such as core.autocrlf and
    // URL rewrites without changing Git's environment in the running test process.
    pub(super) const GIT_CONFIG_ENV: [(&str, &str); 2] = [
        (
            "GIT_CONFIG_GLOBAL",
            if cfg!(windows) { "NUL" } else { "/dev/null" },
        ),
        ("GIT_CONFIG_NOSYSTEM", "1"),
    ];

    #[test]
    fn config_copy_distinguishes_a_missing_source_from_a_failed_read() {
        let root = crate::sys::fs::tests::scratch("config-copy");
        let source = root.join("live");
        let copy = root.join("copy");
        crate::sys::fs::write_atomic(&source, b"current").unwrap();
        super::copy_config(&source, &copy).unwrap();
        assert_eq!(std::fs::read(&copy).unwrap(), b"current");
        std::fs::remove_file(&source).unwrap();
        std::fs::create_dir(&source).unwrap();
        assert!(
            super::copy_config(&source, &copy)
                .unwrap_err()
                .contains("config copy")
        );
        assert_eq!(std::fs::read(&copy).unwrap(), b"current");
        std::fs::remove_dir(source.as_path()).unwrap();
        super::copy_config(&source, &copy).unwrap();
        assert!(!copy.exists());
        super::copy_config(&source, &copy).unwrap();
    }

    #[test]
    fn repository_names() {
        assert!(valid_repo("someone/cataly-home"));
        assert!(!valid_repo("someone"));
        assert!(!valid_repo("a/b/c"));
        assert!(!valid_repo("../x"));
        assert!(!valid_repo("a/ b"));
    }

    /// Safety finding 8: which remotes are read as GitHub repositories before a home push.
    #[test]
    fn remote_places_and_visibility_answers() {
        let gh = |r: &str| Place::GitHub(r.to_string());
        assert_eq!(
            place("https://github.com/o/cataly-home.git"),
            gh("o/cataly-home")
        );
        assert_eq!(place("https://x:t@github.com/o/n"), gh("o/n"));
        assert_eq!(place("git@github.com:o/n.git"), gh("o/n"));
        assert_eq!(place("ssh://git@github.com/o/n.git"), gh("o/n"));
        assert_eq!(place("/srv/bare.git"), Place::Local);
        assert_eq!(place("file:///srv/bare.git"), Place::Local);
        assert_eq!(place("https://gitlab.com/o/n.git"), Place::Elsewhere);
        assert_eq!(
            place("https://github.com.evil.example/o/n"),
            Place::Elsewhere
        );
        assert_eq!(
            place("https://github.com:notaport/o/n.git"),
            Place::Elsewhere
        );
        assert_eq!(place("ssh://git@ssh.github.com:443/o/n.git"), gh("o/n"));
        assert_eq!(place("ssh://git@github.com:22/o/n.git"), gh("o/n"));
        assert_eq!(
            place("https://github.com:443/o/foo.git.git"),
            gh("o/foo.git")
        );
        assert_eq!(place("git@ssh.github.com:o/n.git"), gh("o/n"));
        assert_eq!(place("git@GitHub.com:o/n.git"), gh("o/n"));
        for path in [r"C:\backups\home", "D:/backups/home"] {
            assert_eq!(
                place(path),
                if cfg!(windows) {
                    Place::Local
                } else {
                    Place::Elsewhere
                }
            );
        }
        assert_eq!(place(r"\\nas\backups\home"), Place::Elsewhere);
        assert_eq!(place("//nas/backups/home"), Place::Elsewhere);
        assert_eq!(place("file://nas/backups/home"), Place::Elsewhere);
        assert_eq!(place("file:////nas/backups/home"), Place::Elsewhere);
        assert_eq!(place("origin"), Place::Elsewhere);
        assert_eq!(
            private("o/n", Ok(&json!({ "private": true }))),
            Ok(Some(true))
        );
        assert_eq!(
            private("o/n", Ok(&json!({ "private": false }))),
            Ok(Some(false))
        );
        assert!(private("o/n", Ok(&json!({}))).is_err());
        assert_eq!(private("o/n", Err("gh: Not Found (HTTP 404)")), Ok(None));
        assert!(private("o/n", Err("gh: HTTP 502")).is_err());
    }

    fn git(dir: &Path, args: &[&str]) -> String {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .envs(GIT_CONFIG_ENV)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    fn backup_config(work: &Path, extra: &str) -> String {
        let dir = toml_string(work.to_str().unwrap());
        format!(
            "[jobs.bk]\nkind = \"backup\"\ndir = {dir}\nname = \"Backup\"\nemail = \"b@example.org\"\n{extra}"
        )
    }

    /// A bare remote and a work tree whose `origin` is that remote.
    fn repos(root: &Path) -> (std::path::PathBuf, std::path::PathBuf) {
        let remote = root.join("remote.git");
        let work = root.join("work");
        std::fs::create_dir_all(&work).unwrap();
        let remote_arg = remote.to_str().unwrap();
        git(root, &["init", "-q", "--bare", "-b", "main", remote_arg]);
        git(&work, &["init", "-q", "-b", "main"]);
        git(&work, &["remote", "add", "origin", remote_arg]);
        (remote, work)
    }

    fn commit(dir: &Path, message: &str) {
        git(dir, &["add", "-A"]);
        git(
            dir,
            &[
                "-c",
                "user.name=Backup",
                "-c",
                "user.email=b@example.org",
                "commit",
                "-q",
                "-m",
                message,
            ],
        );
    }

    /// Moves the remote on with a commit made in a separate clone.
    fn push_from_another_clone(root: &Path, remote: &Path) {
        let other = root.join("other");
        let (remote_arg, other_arg) = (remote.to_str().unwrap(), other.to_str().unwrap());
        git(root, &["clone", "-q", remote_arg, other_arg]);
        std::fs::write(other.join("theirs"), "x").unwrap();
        git(&other, &["add", "theirs"]);
        let identity = ["-c", "user.name=o", "-c", "user.email=o@x"];
        let commit = ["commit", "-q", "-m", "theirs"];
        git(&other, &[&identity[..], &commit[..]].concat());
        git(&other, &["push", "-q", "origin", "main"]);
    }

    #[tokio::test]
    async fn unchanged_tick_pushes_without_upstream_or_pending_memory() {
        let root = crate::sys::fs::tests::scratch("backup-unpushed");
        let (remote, work) = repos(&root);
        let cfg = backup_config(&work, "");
        let (ctx, _stop, _dir) = ctx_with(&cfg, "backup-unpushed-ctx");
        std::fs::write(work.join("notes.md"), "first backup\n").unwrap();
        assert_eq!(live_tick(&ctx, "bk").await, Vec::<String>::new());
        let pushed = git(&remote, &["rev-parse", "main"]);

        // The next tick committed, but stopped before pushing or saving its memory.
        std::fs::write(work.join("notes.md"), "next backup\n").unwrap();
        commit(&work, "interrupted backup");
        let head = git(&work, &["rev-parse", "HEAD"]);
        assert_ne!(head, pushed);
        assert_eq!(git(&work, &["status", "--porcelain"]), "");
        let memory = ctx.store.read(|r| r.memory("bk", false)).await.unwrap();
        assert!(
            !memory
                .iter()
                .any(|(s, c, _)| s == super::PUSHED && c == "pending")
        );

        assert_eq!(
            git(
                &work,
                &["for-each-ref", "--format=%(upstream)", "refs/heads/main"]
            ),
            "\n",
            "backup pushes do not set an upstream"
        );

        // A dry tick must not recover the missing push either.
        let config = ctx.config();
        let job = config.jobs.get("bk").unwrap();
        let crate::config::Work::Owner(owner) = &job.work else {
            panic!("not a backup job");
        };
        assert_eq!(
            super::super::tick(&ctx, job, owner, true, None)
                .await
                .unwrap(),
            Vec::<crate::store::EventRecord>::new()
        );
        assert_eq!(git(&remote, &["rev-parse", "main"]), pushed);

        assert_eq!(live_tick(&ctx, "bk").await, Vec::<String>::new());
        assert_eq!(git(&remote, &["rev-parse", "main"]), head);
        assert_eq!(git(&work, &["rev-parse", "HEAD"]), head, "no extra commit");

        // A missing tracking ref must also trigger a push, even with a clean tree.
        git(&work, &["update-ref", "-d", "refs/remotes/origin/main"]);
        assert_eq!(live_tick(&ctx, "bk").await, Vec::<String>::new());
        assert_eq!(git(&work, &["rev-parse", "refs/remotes/origin/main"]), head);

        // Once caught up, a clean tick must not attempt another push.
        git(
            &work,
            &[
                "remote",
                "set-url",
                "origin",
                root.join("missing.git").to_str().unwrap(),
            ],
        );
        assert_eq!(live_tick(&ctx, "bk").await, Vec::<String>::new());
    }

    #[tokio::test]
    async fn unchanged_tick_in_a_new_empty_repository_pushes_nothing() {
        let root = crate::sys::fs::tests::scratch("backup-unborn");
        let (remote, work) = repos(&root);
        let cfg = backup_config(&work, "");
        let (ctx, _stop, _dir) = ctx_with(&cfg, "backup-unborn-ctx");
        assert_eq!(live_tick(&ctx, "bk").await, Vec::<String>::new());
        assert_eq!(git(&remote, &["for-each-ref"]), "");
    }

    #[tokio::test]
    async fn unchanged_tick_skips_ancestor_but_not_diverged_head() {
        let root = crate::sys::fs::tests::scratch("backup-ancestor");
        let (remote, work) = repos(&root);
        let cfg = backup_config(&work, "");
        let (ctx, _stop, _dir) = ctx_with(&cfg, "backup-ancestor-ctx");
        std::fs::write(work.join("notes.md"), "first backup\n").unwrap();
        assert_eq!(live_tick(&ctx, "bk").await, Vec::<String>::new());
        let first = git(&work, &["rev-parse", "HEAD"]);
        std::fs::write(work.join("notes.md"), "next backup\n").unwrap();
        assert_eq!(live_tick(&ctx, "bk").await, Vec::<String>::new());
        let pushed = git(&remote, &["rev-parse", "main"]);
        assert_ne!(first, pushed);

        // The owner moved back to a commit already contained in the successful backup.
        git(&work, &["reset", "--hard", first.trim()]);
        assert_eq!(git(&work, &["status", "--porcelain"]), "");
        assert_eq!(live_tick(&ctx, "bk").await, Vec::<String>::new());
        assert_eq!(git(&remote, &["rev-parse", "main"]), pushed);
        assert_eq!(git(&work, &["rev-parse", "HEAD"]), first);

        // A new, divergent commit is not already backed up; still attempt the non-forced push.
        std::fs::write(work.join("notes.md"), "different backup\n").unwrap();
        commit(&work, "diverged backup");
        assert_eq!(live_tick(&ctx, "bk").await, ["backup.push_failed"]);
        assert_eq!(git(&remote, &["rev-parse", "main"]), pushed);
    }

    #[tokio::test]
    async fn unchanged_tick_uses_configured_backup_target_not_upstream() {
        let root = crate::sys::fs::tests::scratch("backup-target");
        let (upstream, work) = repos(&root);
        let remote = root.join("backup.git");
        git(&root, &["init", "-q", "--bare", remote.to_str().unwrap()]);
        git(&work, &["remote", "add", "vault", remote.to_str().unwrap()]);
        std::fs::write(work.join("notes.md"), "first backup\n").unwrap();
        commit(&work, "first backup");
        git(&work, &["push", "-q", "-u", "origin", "main"]);
        git(&work, &["push", "-q", "vault", "HEAD:refs/heads/backup"]);
        let cfg = backup_config(&work, "remote = \"vault\"\nbranch = \"backup\"\n");
        let (ctx, _stop, _dir) = ctx_with(&cfg, "backup-target-ctx");

        // Upstream already has this commit, but the configured backup does not.
        std::fs::write(work.join("notes.md"), "next backup\n").unwrap();
        commit(&work, "interrupted backup");
        git(&work, &["push", "-q", "origin", "main"]);
        let head = git(&work, &["rev-parse", "HEAD"]);
        assert_eq!(git(&work, &["rev-parse", "@{u}"]), head);
        assert_ne!(git(&remote, &["rev-parse", "backup"]), head);
        assert_eq!(live_tick(&ctx, "bk").await, Vec::<String>::new());
        assert_eq!(git(&remote, &["rev-parse", "backup"]), head);

        // Once backed up, being ahead of the unrelated upstream must not cause another push.
        std::fs::write(work.join("notes.md"), "latest backup\n").unwrap();
        commit(&work, "another interrupted backup");
        let latest = git(&work, &["rev-parse", "HEAD"]);
        assert_eq!(live_tick(&ctx, "bk").await, Vec::<String>::new());
        assert_eq!(git(&remote, &["rev-parse", "backup"]), latest);
        assert_eq!(git(&upstream, &["rev-parse", "main"]), head);
        git(
            &work,
            &[
                "remote",
                "set-url",
                "vault",
                root.join("missing.git").to_str().unwrap(),
            ],
        );
        assert_eq!(live_tick(&ctx, "bk").await, Vec::<String>::new());
    }

    #[tokio::test]
    async fn home_backup_stops_tracking_logs_without_removing_local_files() {
        let root = crate::sys::fs::tests::scratch("backup-home-logs");
        let (remote, work) = repos(&root);
        // Use the supported local file transport for the home backup's visibility check.
        let path = remote.to_str().unwrap().replace('%', "%25");
        let path = if cfg!(windows) {
            path.replace('\\', "/")
        } else {
            path
        };
        git(
            &work,
            &["remote", "set-url", "origin", &format!("file://{path}")],
        );
        let cfg = backup_config(
            &work,
            "include_cataly = true\npatterns = [\"LOCAL-ONLY\"]\n",
        );
        let (ctx, _stop, _dir) = ctx_with(&cfg, "backup-home-logs-ctx");
        let logs = work.join("logs");
        std::fs::create_dir(&logs).unwrap();
        std::fs::write(logs.join("events.jsonl"), "old event log\n").unwrap();
        commit(&work, "legacy home backup");
        git(&work, &["push", "-q", "origin", "main"]);
        let old = git(&remote, &["rev-parse", "main"]);
        std::fs::write(logs.join("events.jsonl"), "LOCAL-ONLY legacy log\n").unwrap();
        std::fs::write(logs.join("hub.log"), "LOCAL-ONLY pre-staged log\n").unwrap();
        git(&work, &["add", "--", "logs"]);
        std::fs::write(logs.join("update.log"), "LOCAL-ONLY untracked log\n").unwrap();
        std::fs::write(work.join("notes"), "still backed up\n").unwrap();

        assert_eq!(live_tick(&ctx, "bk").await, Vec::<String>::new());

        assert_eq!(
            git(
                &remote,
                &["ls-tree", "-r", "--name-only", "main", "--", "logs"]
            ),
            ""
        );
        assert_eq!(
            git(
                &remote,
                &["show", &format!("{}:logs/events.jsonl", old.trim())]
            ),
            "old event log\n"
        );
        assert_eq!(git(&remote, &["show", "main:notes"]), "still backed up\n");
        for (name, text) in [
            ("events.jsonl", "LOCAL-ONLY legacy log\n"),
            ("hub.log", "LOCAL-ONLY pre-staged log\n"),
            ("update.log", "LOCAL-ONLY untracked log\n"),
        ] {
            assert_eq!(std::fs::read_to_string(logs.join(name)).unwrap(), text);
        }
    }

    #[tokio::test]
    async fn refuses_tokens_and_big_files_then_commits_and_pushes_without_force() {
        let root = crate::sys::fs::tests::scratch("backup");
        let (remote, work) = repos(&root);
        let cfg = backup_config(&work, "patterns = [\"PRIVATE-[0-9]{4}\"]\n");
        let (ctx, _stop, _dir) = ctx_with(&cfg, "backup-ctx");
        std::fs::write(work.join("notes.md"), "plain notes\n").unwrap();
        let token = format!("ghp_{}", "Ab3".repeat(12));
        std::fs::write(work.join("env.sh"), format!("export T={token}\n")).unwrap();
        assert_eq!(live_tick(&ctx, "bk").await, ["backup.refused"]);
        let events = ctx.store.read(|r| r.events_after(0, 10)).await.unwrap();
        assert!(
            events[0].text.contains("env.sh") && events[0].text.contains("GitHub token"),
            "{}",
            events[0].text
        );
        assert!(!events[0].text.contains(&token) && !events[0].text.contains("notes.md"));
        assert_eq!(
            git(&work, &["diff", "--cached", "--name-only"]),
            "",
            "unstaged again"
        );
        assert!(
            live_tick(&ctx, "bk").await.is_empty(),
            "same files: no second alert"
        );
        // A 60 MiB file joins the set: alert again.
        let big = std::fs::File::create(work.join("big.bin")).unwrap();
        big.set_len(60 * 1024 * 1024).unwrap();
        assert_eq!(live_tick(&ctx, "bk").await, ["backup.refused"]);
        let events = ctx.store.read(|r| r.events_after(0, 10)).await.unwrap();
        assert!(
            events[1].text.contains("big.bin") && events[1].text.contains("over 50 MiB"),
            "{}",
            events[1].text
        );
        std::fs::remove_file(work.join("big.bin")).unwrap();
        std::fs::write(work.join("env.sh"), "PRIVATE-1234\n").unwrap();
        assert!(
            live_tick(&ctx, "bk")
                .await
                .contains(&"backup.refused".to_string()),
            "owner pattern"
        );
        std::fs::remove_file(work.join("env.sh")).unwrap();
        assert_eq!(live_tick(&ctx, "bk").await, ["backup.clean"]);
        assert_eq!(
            git(&remote, &["log", "--format=%an", "main"]).trim(),
            "Backup"
        );
        // A remote that moved on is never overwritten: the push fails and is reported once.
        push_from_another_clone(&root, &remote);
        std::fs::write(work.join("notes.md"), "more\n").unwrap();
        assert_eq!(live_tick(&ctx, "bk").await, ["backup.push_failed"]);
        std::fs::write(work.join("notes.md"), "more and more\n").unwrap();
        assert!(
            live_tick(&ctx, "bk").await.is_empty(),
            "same reason: no repeat"
        );
        assert!(
            git(&remote, &["log", "--format=%s", "main"]).starts_with("theirs"),
            "never forced"
        );
    }
}
