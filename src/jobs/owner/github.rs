//! The GitHub watch (OJ-05, OJ-06) through `gh`: discovers the newest 40 PRs per watched repository
//! and author and hands them to the PR follower, and reports participating notifications (mention,
//! team mention, review requested) for watched repositories once per identity. Discovery and
//! notifications are read before anything changes; a failure of either leaves the tick's state as
//! it was.

use std::collections::HashMap;

use serde_json::Value;

use super::Tick;
use super::pr::{self, FOLLOW, Gh};
use crate::config::owner::Github;
use crate::jobs::event::{Emit, EventKind, Severity, one_line};

const LIST_LIMIT: &str = "40";
const TITLE_MAX: usize = 60;
const NOTICE_TITLE_MAX: usize = 80;
const REASONS: [&str; 3] = ["mention", "team_mention", "review_requested"];
/// Remembered notification identities are forgotten after 30 days.
const SEEN_FOR_MS: i64 = 30 * 86_400_000;
const NOTICE: &str = "notice";

struct Listed {
    key: String,
    repo: String,
    number: u64,
    title: String,
    state: String,
    author: String,
    url: String,
}

pub(super) async fn tick(t: &mut Tick<'_>, g: &Github) -> Result<(), String> {
    let mut listed = Vec::new();
    let mut notices = Vec::new();
    {
        let gh = Gh { t, program: &g.gh };
        for watched in &g.repos {
            for author in &watched.authors {
                let answer = gh
                    .json(&[
                        "pr",
                        "list",
                        "--repo",
                        &watched.repo,
                        "--author",
                        author,
                        "--state",
                        "all",
                        "--limit",
                        LIST_LIMIT,
                        "--json",
                        "number,title,state,url,author",
                    ])
                    .await?;
                let rows = answer.as_array().ok_or("gh pr list printed no list")?;
                for row in rows {
                    let number = row
                        .get("number")
                        .and_then(Value::as_u64)
                        .ok_or("a listed PR has no number")?;
                    let text = |k: &str| {
                        row.get(k)
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string()
                    };
                    listed.push(Listed {
                        key: format!("{}#{number}", watched.repo),
                        repo: watched.repo.clone(),
                        number,
                        title: text("title"),
                        state: text("state").to_ascii_lowercase(),
                        author: row
                            .pointer("/author/login")
                            .and_then(Value::as_str)
                            .unwrap_or(author)
                            .to_string(),
                        url: text("url"),
                    });
                }
            }
        }
        if g.notifications {
            let answer = gh
                .json(&["api", "/notifications?participating=true&per_page=50"])
                .await?;
            notices = answer
                .as_array()
                .cloned()
                .ok_or("gh api /notifications printed no list")?;
        }
    }
    // A key can appear in several lists. Remember whether any row listed it as closed.
    let mut listed_closed = HashMap::with_capacity(listed.len());
    for pr in &listed {
        *listed_closed.entry(pr.key.as_str()).or_insert(false) |= pr.state == "closed";
    }
    discover(t, &listed, &listed_closed);
    notify(t, g, &notices);
    // Only this tick's list can save the closed PR's individual read. First reads and PRs
    // without a closed row in this tick still go through the full follower.
    pr::follow_all(t, &g.gh, &g.own, false, |key| {
        listed_closed.get(key).copied().unwrap_or(false)
    })
    .await
}

fn discover(t: &mut Tick<'_>, listed: &[Listed], listed_closed: &HashMap<&str, bool>) {
    let now = t.now.to_string();
    for pr in listed {
        if t.memory.get(&pr.key, FOLLOW).is_some() {
            continue;
        }
        t.memory.transition(&pr.key, FOLLOW, &now);
        if pr.state == "merged" {
            // Never fetched: nothing can happen to a merged PR.
            let cursor = pr::Cursor {
                state: "merged".into(),
                ..pr::Cursor::default()
            };
            if let Ok(v) = serde_json::to_string(&cursor) {
                t.memory.transition(&pr.key, "cursor", &v);
            }
        }
        if !t.first {
            t.emit(
                Emit::new(EventKind::GithubPr, Severity::Attention, true, &pr.key)
                    .with("repo", &pr.repo)
                    .with("number", pr.number)
                    .with("title", one_line(&pr.title, TITLE_MAX))
                    .with("state", &pr.state)
                    .with("author", one_line(&pr.author, 40))
                    .with("url", pr::link(Some(&pr.url))),
            );
        }
    }
    // A finished PR that left the newest-40 lists is forgotten.
    for (key, _) in t.memory.with_condition(FOLLOW) {
        let finished = t
            .memory
            .get(&key, "cursor")
            .and_then(|v| serde_json::from_str::<pr::Cursor>(v).ok())
            .is_some_and(|c| c.state != "open");
        if finished && !listed_closed.contains_key(key.as_str()) {
            t.memory.clear(&key, FOLLOW);
            t.memory.clear(&key, "cursor");
        }
    }
}

fn notify(t: &mut Tick<'_>, g: &Github, notices: &[Value]) {
    for n in notices {
        let text = |p: &str| n.pointer(p).and_then(Value::as_str).unwrap_or_default();
        let repo = text("/repository/full_name").to_ascii_lowercase();
        let reason = text("/reason");
        if !REASONS.contains(&reason) || !g.repos.iter().any(|w| w.repo == repo) {
            continue;
        }
        let id = text("/id").trim();
        let updated_at = text("/updated_at").trim();
        if id.is_empty() || updated_at.is_empty() {
            continue;
        }
        let identity = format!("{id}@{updated_at}");
        if t.memory.get(&identity, NOTICE).is_some() {
            continue;
        }
        t.memory.transition(&identity, NOTICE, &t.now.to_string());
        if !t.first {
            t.emit(
                Emit::new(
                    EventKind::GithubNotification,
                    Severity::Attention,
                    true,
                    &identity,
                )
                .with("repo", &repo)
                .with("reason", reason.replace('_', " "))
                .with("title", one_line(text("/subject/title"), NOTICE_TITLE_MAX))
                .with("kind", one_line(text("/subject/type"), 40)),
            );
        }
    }
    for (identity, at) in t.memory.with_condition(NOTICE) {
        if at.parse::<i64>().is_ok_and(|at| t.now - at > SEEN_FOR_MS) {
            t.memory.clear(&identity, NOTICE);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{NOTICE, notify, pr};
    use crate::config::owner::{Github, Own, WatchedRepo};
    use crate::jobs::memory::Memory;
    use crate::jobs::owner::Tick;
    use crate::jobs::tests::ctx_with;

    #[test]
    fn safe_https_url_trims_and_rejects_whitespace_or_control_chars() {
        assert_eq!(
            pr::link(Some("  https://github.com/vntrevx/Cataly/pull/1  ")),
            "https://github.com/vntrevx/Cataly/pull/1"
        );
        assert_eq!(pr::link(Some("https://github.com/a b")), "-");
        assert_eq!(pr::link(Some("https://github.com/a\nb")), "-");
        assert_eq!(pr::link(Some("http://github.com/a")), "-");
    }

    #[test]
    fn notify_skips_missing_or_blank_identity_fields_and_trims_valid_ones() {
        let (ctx, _stop, _dir) =
            ctx_with("[jobs.host]\nkind = \"pressure\"\n", "github-notify-guards");
        let job = ctx.config().jobs.get("host").cloned().unwrap();
        let mut t = Tick {
            ctx: &ctx,
            job: &job,
            dry: false,
            scheduled: true,
            first: false,
            memory: Memory::new("gh", false, Vec::new()),
            emits: Vec::new(),
            now: 1000,
            soft_failure: None,
        };
        let cfg = Github {
            gh: "gh".into(),
            repos: vec![WatchedRepo {
                repo: "vntrevx/cataly".into(),
                authors: Vec::new(),
            }],
            notifications: true,
            own: Own::default(),
        };
        let notices = [
            serde_json::json!({
                "id": "   ",
                "updated_at": "2026-12-14T00:00:00Z",
                "reason": "review_requested",
                "repository": { "full_name": "vntrevx/Cataly" },
                "subject": { "title": "bad", "type": "PullRequest" }
            }),
            serde_json::json!({
                "id": "42",
                "updated_at": "  ",
                "reason": "review_requested",
                "repository": { "full_name": "vntrevx/Cataly" },
                "subject": { "title": "bad", "type": "PullRequest" }
            }),
            serde_json::json!({
                "id": " 42 ",
                "updated_at": " 2026-12-14T00:00:00Z ",
                "reason": "review_requested",
                "repository": { "full_name": "vntrevx/Cataly" },
                "subject": { "title": "good", "type": "PullRequest" }
            }),
        ];
        notify(&mut t, &cfg, &notices);
        assert_eq!(t.emits.len(), 1);
        assert!(t.memory.get("42@2026-12-14T00:00:00Z", NOTICE).is_some());
    }
}
