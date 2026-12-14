//! The new-items watch (OJ-19): an owner command prints one item per line as identity, a tab and a
//! title; each identity not seen before is reported once. The mail watch is this kind with a
//! mail-search command.

use std::time::Duration;

use super::Tick;
use crate::config::owner::Items;
use crate::jobs::event::{Emit, EventKind, Severity, one_line};

const OUTPUT_CAP: u64 = 64 * 1024;
const LINES_MAX: usize = 100;
const TITLE_MAX: usize = 160;
/// Seen identities kept; the oldest are forgotten first.
const SEEN_MAX: usize = 5000;
/// Bound of the owner command, inside the tick's own deadline (OJ req. 48).
const COMMAND_TIMEOUT: Duration = Duration::from_secs(60);

pub(super) async fn tick(t: &mut Tick<'_>, items: &Items) -> Result<(), String> {
    let limit = COMMAND_TIMEOUT.min(t.job.timeout);
    let done = t
        .command(&items.argv, Some(&items.cwd), &[], limit, OUTPUT_CAP)
        .await?;
    if !done.success() {
        return Err(format!(
            "the command failed ({:?}): {}",
            done.exit,
            super::said(&done)
        ));
    }
    let text = String::from_utf8(done.stdout)
        .map_err(|_| "the command printed non-UTF-8 text".to_string())?;
    let clean = text.strip_prefix('\u{feff}').unwrap_or(&text);
    let lines = clean.lines().filter(|l| !l.trim().is_empty());
    let count = lines.clone().take(LINES_MAX + 1).count();
    if count > LINES_MAX {
        return Err(format!("the command printed more than {LINES_MAX} lines"));
    }
    let mut parsed = Vec::with_capacity(count);
    for (n, line) in lines.enumerate() {
        let Some((id, title)) = line
            .split_once('\t')
            .filter(|(id, _)| !id.trim().is_empty())
        else {
            return Err(format!(
                "line {} is not an identity, a tab and a title",
                n + 1
            ));
        };
        parsed.push((id.trim(), title.trim()));
    }
    let now = t.now.to_string();
    let mut grew = false;
    for (id, title) in parsed {
        let already_seen = t.memory.get(id, "seen").is_some();
        t.memory.transition(id, "seen", &now);
        grew |= !already_seen;
        if !already_seen && !t.first {
            t.emit(
                Emit::new(EventKind::ItemNew, Severity::Attention, true, id)
                    .with("job", &t.job.name)
                    .with("id", id)
                    .with("title", one_line(title, TITLE_MAX)),
            );
        }
    }
    // Refreshing timestamps alone cannot exceed the cap. Avoid copying all 5,000 rows.
    if grew {
        evict_seen(&mut t.memory, SEEN_MAX);
    }
    Ok(())
}

fn evict_seen(memory: &mut crate::jobs::memory::Memory, cap: usize) {
    let mut seen = memory.with_condition("seen");
    if seen.len() <= cap {
        return;
    }
    seen.sort_by_key(|(_, at)| at.parse::<i64>().unwrap_or(0));
    let excess = seen.len() - cap;
    for (id, _) in seen.into_iter().take(excess) {
        memory.clear(&id, "seen");
    }
}

#[cfg(test)]
mod tests {
    use super::evict_seen;
    use crate::jobs::memory::Memory;
    use crate::jobs::owner::tests::live_tick;
    use crate::jobs::tests::{command_settings, ctx_with, fixture_shell};

    fn mail_cfg(path: &std::path::Path) -> String {
        let raw = path.to_str().unwrap();
        let mut argv = fixture_shell(
            r#"exec cat "$0""#,
            &format!(
                "$bytes = [IO.File]::ReadAllBytes('{}'); [Console]::OpenStandardOutput().Write($bytes, 0, $bytes.Length)",
                raw.replace('\'', "''")
            ),
        );
        if cfg!(unix) {
            argv.push(raw.into());
        }
        let command = command_settings(&argv);
        format!("[jobs.mail]\nkind = \"items\"\n{command}")
    }

    #[tokio::test]
    async fn new_items_are_reported_once_after_the_baseline() {
        let dir = crate::sys::fs::tests::scratch("items");
        let list = dir.join("item list's rows.txt");
        std::fs::write(&list, "1\tHello\n2\tOld news\n").unwrap();
        let (ctx, _stop, _dir) = ctx_with(&mail_cfg(&list), "items-ctx");
        assert!(
            live_tick(&ctx, "mail").await.is_empty(),
            "baseline reports nothing old"
        );
        std::fs::write(&list, "1\tHello\n3\tInvoice\n").unwrap();
        assert_eq!(live_tick(&ctx, "mail").await, ["items.new"]);
        assert!(live_tick(&ctx, "mail").await.is_empty(), "no repeat");
        let events = ctx.store.read(|r| r.events_after(0, 10)).await.unwrap();
        assert_eq!(events[0].text, "mail: Invoice");
        std::fs::write(&list, "no tab here\n").unwrap();
        assert_eq!(live_tick(&ctx, "mail").await, ["job.failed"]);
    }

    #[tokio::test]
    async fn utf8_bom_whitespace_lines_and_seen_refresh_work_across_ticks() {
        let dir = crate::sys::fs::tests::scratch("items-bom");
        let list = dir.join("rows.txt");
        std::fs::write(&list, "\u{feff}1\tHello\n   \n2\tOld news\n").unwrap();
        let (ctx, _stop, _dir) = ctx_with(&mail_cfg(&list), "items-bom-ctx");
        assert_eq!(live_tick(&ctx, "mail").await, Vec::<String>::new());
        let first_seen = ctx
            .store
            .read(|r| r.memory_value("mail", "1", "seen", false))
            .await
            .unwrap();
        assert!(first_seen.is_some(), "BOM must not corrupt item 1 identity");

        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        std::fs::write(&list, "1\tHello\n2\tOld news\n").unwrap();
        assert_eq!(live_tick(&ctx, "mail").await, Vec::<String>::new());
        let second_seen = ctx
            .store
            .read(|r| r.memory_value("mail", "1", "seen", false))
            .await
            .unwrap();
        assert!(
            second_seen > first_seen,
            "active item timestamp must refresh across ticks ({first_seen:?} -> {second_seen:?})"
        );
    }

    #[test]
    fn evict_seen_keeps_refreshed_active_items() {
        let mut memory = Memory::new(
            "mail",
            false,
            vec![
                ("old-active".into(), "seen".into(), "100".into()),
                ("vanished".into(), "seen".into(), "200".into()),
            ],
        );
        memory.transition("old-active", "seen", "300");
        memory.transition("newest", "seen", "300");
        evict_seen(&mut memory, 2);
        assert_eq!(memory.get("old-active", "seen"), Some("300"));
        assert_eq!(memory.get("newest", "seen"), Some("300"));
        assert_eq!(memory.get("vanished", "seen"), None);
    }
}
