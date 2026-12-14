//! `[workers.<name>]` (docs/design/workers.md 4.3): the machines that run work sessions over SSH.
//! `cataly worker add` writes a section; `cataly worker remove` takes it out.

use std::collections::BTreeMap;
use std::time::Duration;

use super::{ConfigError, Section, WORK_CAPACITY};
use crate::worker::enrol::{Destination, name_ok};

/// How often an idle worker gets its light check (`check`), by default and at the most often.
const CHECK: Duration = Duration::from_mins(10);
const CHECK_MIN: Duration = Duration::from_mins(1);

/// One worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WorkerSettings {
    /// `user@host`; with `tailscale`, the host is the tailnet IP.
    pub(crate) destination: String,
    pub(crate) port: u16,
    /// The name shown; the tailnet machine name with `tailscale`.
    pub(crate) name: Option<String>,
    /// `worker doctor` checks the address again with `tailscale ip`.
    pub(crate) tailscale: bool,
    /// Normalised Git origins (`github.com/owner/name`): placement evidence and doctor checks.
    pub(crate) repos: Vec<String>,
    /// Allow new Git work sessions on this worker to export explicit project facts.
    pub(crate) memory_sync: bool,
    /// Exact trusted URLs. Placement names discard the transport, user and port.
    pub(crate) memory_repos: Vec<String>,
    /// Remote lanes at once.
    pub(crate) lanes: u32,
    /// How often the hub checks the worker while no lane keeps it connected: `hello` and `status`
    /// over a connection it closes again.
    pub(crate) check: Duration,
}

fn parse_host_port(authority: &str, allow_port: bool) -> Option<String> {
    let host = if allow_port
        && !authority.ends_with(']')
        && let Some((host, port)) = authority.rsplit_once(':')
    {
        if !port.bytes().all(|b| b.is_ascii_digit()) || port.parse::<u16>().ok()? == 0 {
            return None;
        }
        host
    } else {
        authority
    };
    if let Some(v6) = host.strip_prefix('[') {
        let address = v6.strip_suffix(']')?.parse::<std::net::Ipv6Addr>().ok()?;
        return Some(format!("[{address}]"));
    }
    if matches!(host, "" | "." | "..")
        || !host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
    {
        return None;
    }
    Some(host.to_ascii_lowercase())
}

/// A normalised Git origin: `host/owner/name`, from an HTTPS, SSH or scp-like URL.
pub(crate) fn normalise_origin(url: &str) -> Option<String> {
    let url = url.trim();
    if url.contains(['?', '#']) || url.contains(char::is_whitespace) {
        return None;
    }
    let (host, path) = if let Some((scheme, rest)) = url.split_once("://") {
        if !matches!(
            scheme.to_ascii_lowercase().as_str(),
            "https" | "http" | "ssh" | "git"
        ) {
            return None;
        }
        let (authority, path) = rest.split_once('/')?;
        let host_part = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
        (parse_host_port(host_part, true)?, path)
    } else if let Some((left, path)) = url.split_once("]:") {
        let host_part = left.rsplit_once('@').map_or(left, |(_, h)| h);
        if left.contains('/') || !host_part.starts_with('[') {
            return None;
        }
        (parse_host_port(&format!("{host_part}]"), false)?, path)
    } else if let Some((left, path)) = url
        .split_once(':')
        .filter(|(l, _)| !l.contains('/') && !l.contains('['))
    {
        let host_part = left.rsplit_once('@').map_or(left, |(_, h)| h);
        (parse_host_port(host_part, false)?, path)
    } else {
        let trimmed = url.trim_start_matches('/');
        let (host_part, path) = trimmed.split_once('/')?;
        (parse_host_port(host_part, false)?, path)
    };
    let path = path.trim_end_matches('/');
    let path = path.strip_suffix(".git").unwrap_or(path);
    let parts: Vec<&str> = path.split('/').filter(|p| !p.is_empty()).collect();
    if parts.len() < 2
        || parts.iter().any(|p| {
            matches!(*p, "." | "..")
                || !p
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
        })
    {
        return None;
    }
    Some(format!("{host}/{}", parts.join("/")))
}

fn memory_repo(url: &str) -> bool {
    let Some(remote) = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("ssh://git@"))
        .or_else(|| url.strip_prefix("git@"))
    else {
        return false;
    };
    !remote.contains('@')
        && !url.contains(char::is_whitespace)
        && (!url.starts_with("git@") || remote.contains(':'))
        && normalise_origin(url).is_some()
}

pub(super) fn parse(
    errors: &mut Vec<ConfigError>,
    root: &mut Section<'_>,
    out: &mut BTreeMap<String, WorkerSettings>,
    warnings: &mut Vec<String>,
) {
    let Some(mut all) = root.table(errors, "workers") else {
        return;
    };
    for (name, value) in all.entries() {
        let path = all.child(name);
        let Some(table) = value.as_table() else {
            errors.push(ConfigError {
                path,
                message: "expected a table".into(),
            });
            continue;
        };
        if !name_ok(name) {
            errors.push(ConfigError {
                path: path.clone(),
                message:
                    "a worker name is a letter or digit, then letters, digits, '.', '_' or '-', \
                          64 at most"
                        .into(),
            });
        }
        let mut s = Section::new(path, table);
        let destination = s.required_string(errors, "destination").unwrap_or_default();
        let port = s
            .integer(errors, "port", 1, 65535)
            .and_then(|p| u16::try_from(p).ok())
            .unwrap_or(22);
        if !destination.is_empty()
            && let Err(e) = Destination::parse(&format!("{destination}:{port}"))
        {
            errors.push(s.error("destination", &e));
        }
        let display = s.string(errors, "name").map(str::to_string);
        if display
            .as_deref()
            .is_some_and(|d| d.is_empty() || d.len() > 64)
        {
            errors.push(s.error("name", "expected 1 to 64 characters"));
        }
        let tailscale = s.bool(errors, "tailscale").unwrap_or(false);
        let mut repos = Vec::new();
        for (i, repo) in s
            .strings(errors, "repos")
            .unwrap_or_default()
            .iter()
            .enumerate()
        {
            match normalise_origin(repo) {
                Some(r) => repos.push(r),
                None => errors.push(ConfigError {
                    path: format!("{}[{i}]", s.child("repos")),
                    message: "expected a Git origin such as github.com/owner/name".into(),
                }),
            }
        }
        let lanes = s
            .aliased_key(errors, warnings, WORK_CAPACITY)
            .and_then(|key| s.integer(errors, key, 1, i64::from(crate::worker::LANES_MAX)))
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(1);
        let check = s
            .duration(errors, "check", CHECK_MIN, super::DAY)
            .unwrap_or(CHECK);
        let memory_sync = s.bool(errors, "memory_sync").unwrap_or(false);
        let memory_repos = s.strings(errors, "memory_repos").unwrap_or_default();
        if memory_sync && memory_repos.is_empty() {
            errors.push(s.error("memory_repos", "memory_sync requires trusted Git origins"));
        }
        if memory_repos.iter().any(|url| !memory_repo(url)) {
            errors.push(s.error(
                "memory_repos",
                "expected HTTPS or Git SSH URLs without secrets",
            ));
        }
        s.finish(errors);
        out.insert(
            name.clone(),
            WorkerSettings {
                destination: destination.to_string(),
                port,
                name: display,
                tailscale,
                repos,
                memory_sync,
                memory_repos,
                lanes,
                check,
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_requires_explicit_trusted_origins() {
        let settings = "[workers.box]\ndestination = \"dev@box\"\nmemory_sync = true\n";
        assert!(crate::config::parse(settings).is_err());
        for bad in [
            "github.com/a/b",
            "https://token@github.com/a/b",
            "file:///a/b",
            "https://github.com:bad/a/b",
            "https://github.com:0/a/b",
        ] {
            assert!(!memory_repo(bad), "{bad}");
        }
        for good in [
            "https://github.com/a/b",
            "ssh://git@host:2222/a/b",
            "git@host:a/b",
        ] {
            assert!(memory_repo(good));
        }
    }

    #[test]
    fn origins_normalise_from_every_url_form() {
        for url in [
            "https://github.com/vntrevx/cataly-core.git",
            "https://github.com/vntrevx/cataly-core",
            "https://token@GitHub.com/vntrevx/cataly-core/",
            "HTTPS://GitHub.com/vntrevx/cataly-core.git",
            "git@github.com:vntrevx/cataly-core.git",
            "ssh://git@github.com:22/vntrevx/cataly-core.git",
            "github.com/vntrevx/cataly-core",
        ] {
            assert_eq!(
                normalise_origin(url).as_deref(),
                Some("github.com/vntrevx/cataly-core"),
                "{url}"
            );
        }
        for url in [
            "ssh://git@[FD7A:115C::1]:2222/vntrevx/cataly-core.git",
            "git@[fd7a:115c::1]:vntrevx/cataly-core.git",
        ] {
            assert_eq!(
                normalise_origin(url).as_deref(),
                Some("[fd7a:115c::1]/vntrevx/cataly-core"),
                "{url}"
            );
        }
        assert_eq!(
            normalise_origin("https://gitlab.com/group/sub/proj.git").as_deref(),
            Some("gitlab.com/group/sub/proj")
        );
        assert_eq!(
            normalise_origin("/tmp/.tmp123/work/origin.git").as_deref(),
            Some("tmp/.tmp123/work/origin")
        );
        for bad in [
            "",
            "cataly-core",
            "ftp://h/o/n",
            "https://h/o",
            "file:///tmp/x",
            "h/../n/x",
            "/tmp/origin.git",
            "/tmp/./origin.git",
            "https://github.com/./repo",
            "https://github.com/owner/.",
            "https://github.com:bad/a/b",
            "https://github.com:0/a/b",
            "https://github.com/a/b?token=1",
            "https://github.com/a/b#frag",
        ] {
            assert_eq!(normalise_origin(bad), None, "{bad}");
        }
        // Normalising twice changes nothing.
        let once = normalise_origin("git@github.com:a/b.git").unwrap();
        assert_eq!(normalise_origin(&once).unwrap(), once);
        let once_v6 = normalise_origin("git@[fd7a:115c::1]:vntrevx/cataly-core.git").unwrap();
        assert_eq!(normalise_origin(&once_v6).unwrap(), once_v6);
    }

    #[test]
    fn a_worker_section_parses_and_is_checked() {
        let c = crate::config::parse(
            "[workers.linux-box]\ndestination = \"dev@100.101.102.103\"\nport = 2222\nname = \"linux-box\"\n\
             tailscale = true\nrepos = [\"https://github.com/vntrevx/cataly-core.git\"]\nlanes = 2\n\
             check = \"30m\"\n",
        )
        .unwrap();
        let w = c.workers.get("linux-box").unwrap();
        assert_eq!((w.port, w.lanes, w.tailscale), (2222, 2, true));
        assert_eq!(w.check, Duration::from_mins(30));
        assert_eq!(w.repos, ["github.com/vntrevx/cataly-core"]);
        let c = crate::config::parse("[workers.b]\ndestination = \"dev@b\"\n").unwrap();
        assert_eq!((c.workers["b"].port, c.workers["b"].lanes), (22, 1));
        assert_eq!(c.workers["b"].check, CHECK);
        let errors = crate::config::parse(
            "[workers.b]\ndestination = \"-oProxyCommand=x\"\nlanes = 9\nrepos = [\"nope\"]\nextra = 1\n\
             check = \"30s\"\n",
        )
        .unwrap_err();
        let paths: Vec<&str> = errors.iter().map(|e| e.path.as_str()).collect();
        for p in [
            "workers.b.destination",
            "workers.b.lanes",
            "workers.b.repos[0]",
            "workers.b.extra",
            "workers.b.check",
        ] {
            assert!(paths.contains(&p), "{p}: {paths:?}");
        }
        assert!(crate::config::parse("[workers.b]\nport = 22\n").is_err());
    }
}
