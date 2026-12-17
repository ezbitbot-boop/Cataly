//! Text for chat posts, written from DISC-OUT req. 38-45 and OJ req. 55: splitting into parts of at
//! most a given number of UTF-16 units with code-block repair, pipe-table rendering into aligned
//! monospace blocks, markdown as Telegram HTML (TELE req. 30, 33), and the outgoing text checks.

#[cfg(test)]
use std::fmt::Write as _;

pub(crate) use table::render_tables;

mod table;

/// Discord's part limit in UTF-16 code units.
pub(crate) const DISCORD_LIMIT: usize = 2000;
/// Room kept in every part for a closing fence line.
const CLOSE: &str = "\n```";

/// `text` on one line: whitespace runs become one space, cut to `max` characters with no marker.
pub(crate) fn one_line(text: &str, max: usize) -> String {
    if max == 0 {
        return String::new();
    }
    let text = text.trim_start();
    let mut out = String::with_capacity(text.len().min(max.saturating_mul(4)));
    let mut remaining = max;
    let mut separator = false;
    for c in text.chars() {
        if c.is_whitespace() {
            separator = true;
            continue;
        }
        // A space belongs to the joined text only if another word follows.
        if separator {
            out.push(' ');
            remaining -= 1;
            if remaining == 0 {
                break;
            }
            separator = false;
        }
        out.push(c);
        remaining -= 1;
        if remaining == 0 {
            break;
        }
    }
    out
}

/// Length in UTF-16 code units, the unit Discord counts in.
pub(crate) fn utf16_len(text: &str) -> usize {
    text.chars().map(char::len_utf16).sum()
}

fn backtick_run(text: &str, at: usize) -> usize {
    text.get(at..)
        .map_or(0, |rest| rest.bytes().take_while(|b| *b == b'`').count())
}

/// A fence-language tag is 1-32 letters, digits and `_+-.#`.
fn language(text: &str, after: usize) -> Option<String> {
    let line = text.get(after..)?.split('\n').next()?;
    let ok = (1..=32).contains(&line.len())
        && line
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_+-.#".contains(&b));
    ok.then(|| line.to_string())
}

/// Fence state at the end of `text`: open or not, the open block's language, and where its opener
/// starts. Every run of three or more backticks toggles a block (Discord's pairing).
#[derive(Debug, Default, Clone)]
struct Fence {
    open: bool,
    lang: Option<String>,
    opener: usize,
    runs: usize,
}

fn scan(text: &str) -> Fence {
    let mut fence = Fence::default();
    let mut i = 0;
    while i < text.len() {
        let run = backtick_run(text, i);
        if run >= 3 {
            fence.runs += 1;
            if fence.open {
                fence.open = false;
                fence.lang = None;
            } else {
                fence.open = true;
                fence.opener = i;
                fence.lang = language(text, i + run);
            }
            i += run;
        } else if run > 0 {
            i += run;
        } else {
            i += text
                .get(i..)
                .and_then(|r| r.chars().next())
                .map_or(1, char::len_utf8);
        }
    }
    fence
}

/// If `cut` falls inside an inline code span on its line (outside a block), the start of that span.
fn inline_span_start(text: &str, cut: usize) -> Option<usize> {
    let line_start = text.get(..cut)?.rfind('\n').map_or(0, |i| i + 1);
    let mut open: Option<(usize, usize)> = None;
    let mut i = line_start;
    while i < cut {
        let run = backtick_run(text, i);
        if run == 0 {
            i += text
                .get(i..)
                .and_then(|r| r.chars().next())
                .map_or(1, char::len_utf8);
            continue;
        }
        match open {
            Some((_, n)) if n == run => open = None,
            None if run < 3 => open = Some((i, run)),
            _ => {}
        }
        i += run;
    }
    open.map(|(start, _)| start).filter(|s| *s > 0)
}

/// Byte offset of the cut, or `None` if all of `rest` fits. Only a nonfinal part reserves
/// room for a closing fence. Measure both the window and its midpoint in UTF-16 units.
fn choose_cut(rest: &str, available: usize) -> Option<usize> {
    let window = available.saturating_sub(CLOSE.len());
    let (mut blank, mut newline, mut space) = (None, None, None);
    let (mut used, mut end) = (0, 0);
    for (i, c) in rest.char_indices() {
        let start = used;
        used += c.len_utf16();
        if used <= window || i == 0 {
            end = i + c.len_utf8();
        }
        if used > available {
            return Some(blank.or(newline).or(space).unwrap_or(end));
        }
        if start < window / 2 || used > window {
            continue;
        }
        if c == '\n' {
            if newline == Some(i) {
                blank = Some(end);
            }
            newline = Some(end);
        } else if c == ' ' {
            space = Some(end);
        }
    }
    None
}

/// A relay message and whether its cut removed a line break from the answer.
pub(crate) struct SplitPart {
    pub(crate) text: String,
    pub(crate) newline_after: bool,
}

impl From<String> for SplitPart {
    fn from(text: String) -> Self {
        Self {
            text,
            newline_after: false,
        }
    }
}

pub(crate) fn split(text: &str, limit: usize) -> Option<Vec<String>> {
    split_parts(text, limit).map(|parts| parts.into_iter().map(|part| part.text).collect())
}

/// Splits `text` into parts of at most `limit` UTF-16 units (fence lines included). A part ending
/// inside a code block is closed with a fence and the next part reopens it with the same language.
/// Whitespace-only parts are dropped; `None` when nothing but whitespace remains. Text that fits in
/// one part comes back unchanged.
pub(crate) fn split_parts(text: &str, limit: usize) -> Option<Vec<SplitPart>> {
    if text.trim().is_empty() {
        return None;
    }
    // The UTF-8 byte count bounds the UTF-16 length from above.
    if text.len() <= limit {
        return Some(vec![text.to_string().into()]);
    }
    let mut parts: Vec<SplitPart> = Vec::new();
    let mut prefix = String::new();
    let mut rest = text;
    while !rest.is_empty() {
        // The generated fence and its language tag are ASCII.
        let Some(mut cut) = choose_cut(rest, limit.saturating_sub(prefix.len())) else {
            parts.push(format!("{prefix}{rest}").into());
            break;
        };
        let mut part = format!("{prefix}{}", rest.get(..cut).unwrap_or_default());
        let mut fence = scan(&part);
        if !fence.open
            && let Some(start) = inline_span_start(&part, part.len()).filter(|s| *s > prefix.len())
        {
            cut = start - prefix.len();
            part.truncate(start);
            fence = scan(&part);
        }
        if fence.open
            && fence.opener > prefix.len()
            && part.get(fence.opener..).is_some_and(|tail| {
                tail.split_once('\n')
                    .is_none_or(|(_, code)| code.trim().is_empty())
            })
        {
            // A block opener with no code after it moves whole to the next part.
            cut = fence.opener - prefix.len();
            part.truncate(fence.opener);
            fence = scan(&part);
        }
        rest = rest.get(cut..).unwrap_or_default();
        let newline_after = rest
            .chars()
            .take_while(|c| c.is_whitespace())
            .any(|c| c == '\n')
            || part
                .get(part.trim_end().len()..)
                .is_some_and(|tail| tail.contains('\n'));
        let mut part = part.trim_end().to_string();
        prefix.clear();
        if fence.open {
            part.push_str(CLOSE);
            let after = rest.trim_start_matches('\n');
            let run = backtick_run(after, 0);
            if run >= 3 {
                // The block's own closing fence comes right after the cut: consumed, not reopened.
                rest = after.get(run..).unwrap_or_default();
            } else {
                prefix = format!("```{}\n", fence.lang.as_deref().unwrap_or_default());
                rest = rest.trim_start_matches('\n');
            }
        } else {
            rest = rest.trim_start_matches('\n');
        }
        if !part.trim().is_empty() {
            parts.push(SplitPart {
                text: part,
                newline_after,
            });
        } else if newline_after && let Some(previous) = parts.last_mut() {
            previous.newline_after = true;
        }
    }
    parts.retain(|p| !p.text.trim().is_empty());
    (!parts.is_empty()).then_some(parts)
}

/// Telegram's HTML for one part of markdown (parse mode `HTML`, TELE req. 30): fenced blocks become
/// `pre`, inline code `code`, `**`/`__` bold, `*`/`_` italic, `~~` struck, `[label](http…)` links
/// and `#` headings bold; everything else is escaped. Blocks pair as [`split`] pairs them and every
/// other mark pairs within its line, so each tag closes in the part it opens in, and the text
/// Telegram shows is never longer than the markdown. Code inside other formatting, which Telegram
/// refuses, stays as written. `None` when nothing would show.
pub(crate) fn telegram_html(text: &str) -> Option<String> {
    let mut html = Html::default();
    let fence = |n| n >= 3;
    let mut start = 0;
    while let Some(i) = find_backticks(text, start, fence) {
        let run = backtick_run(text, i);
        html.lines(text.get(start..i).unwrap_or_default());
        let lang = language(text, i + run).filter(|l| {
            text.get(i + run + l.len()..)
                .is_some_and(|r| r.starts_with('\n'))
        });
        let mut body = i + run + lang.as_ref().map_or(0, String::len);
        if text.get(body..).is_some_and(|r| r.starts_with('\n')) {
            body += 1;
        }
        let end = find_backticks(text, body, fence).unwrap_or(text.len());
        let code = text.get(body..end).unwrap_or_default();
        let code = code.strip_suffix('\n').unwrap_or(code);
        if !code.is_empty() {
            html.tag("<pre>");
            if let Some(l) = &lang {
                html.tag("<code class=\"language-");
                html.tag(l);
                html.tag("\">");
            }
            html.text(code);
            html.tag(if lang.is_some() {
                "</code></pre>"
            } else {
                "</pre>"
            });
        }
        start = end + backtick_run(text, end);
    }
    html.lines(text.get(start..).unwrap_or_default());
    html.shown.then_some(html.out)
}

/// Bytes from `at` to the next character: a whole backtick run, else one character.
fn step(text: &str, at: usize) -> usize {
    match backtick_run(text, at) {
        0 => text
            .get(at..)
            .and_then(|r| r.chars().next())
            .map_or(1, char::len_utf8),
        run => run,
    }
}

/// Find a whole run without matching a shorter delimiter inside a longer one.
fn find_backticks(text: &str, mut i: usize, matches: impl Fn(usize) -> bool) -> Option<usize> {
    while i < text.len() {
        if matches(backtick_run(text, i)) {
            return Some(i);
        }
        i += step(text, i);
    }
    None
}

/// Emphasis marks, longest first, with their tags.
const PAIRS: [(&str, &str, &str); 5] = [
    ("**", "<b>", "</b>"),
    ("__", "<b>", "</b>"),
    ("~~", "<s>", "</s>"),
    ("*", "<i>", "</i>"),
    ("_", "<i>", "</i>"),
];

/// Where formatting is written: code may appear only at the top, links anywhere but in a link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Nest {
    Top,
    Tag,
    Link,
}

/// The close of the emphasis `mark` opening at `at`: the opener is followed by a non-space and the
/// closer preceded by one; `_` marks never pair inside a word. Code spans are skipped, and a longer
/// run of the mark's character closes at its end (`***x***`).
fn closer(text: &str, at: usize, mark: &str) -> Option<usize> {
    let word = mark.starts_with('_');
    let first = text.get(at + mark.len()..)?.chars().next()?;
    let before = text.get(..at)?.chars().next_back();
    if first.is_whitespace() || (word && before.is_some_and(char::is_alphanumeric)) {
        return None;
    }
    let c = mark.bytes().next()?;
    let mut i = at + mark.len() + first.len_utf8();
    while let Some(rest) = text.get(i..).filter(|r| !r.is_empty()) {
        let run = backtick_run(text, i);
        if run > 0 {
            i = find_backticks(text, i + run, |n| n == run).map_or(i + run, |end| end + run);
            continue;
        }
        if rest.starts_with(mark) {
            let end = i + rest.bytes().take_while(|b| *b == c).count();
            let close = end - mark.len();
            let inside = text.get(..close)?.chars().next_back()?;
            let after = text.get(end..)?.chars().next();
            let in_word = word && after.is_some_and(char::is_alphanumeric);
            if !inside.is_whitespace() && !in_word {
                return Some(close);
            }
            i = end;
            continue;
        }
        i += step(text, i);
    }
    None
}

fn escape(out: &mut String, c: char) {
    match c {
        '&' => out.push_str("&amp;"),
        '<' => out.push_str("&lt;"),
        '>' => out.push_str("&gt;"),
        '"' => out.push_str("&quot;"),
        c => out.push(c),
    }
}

/// Telegram HTML being written: tags as given, text escaped, and whether any of it shows.
#[derive(Debug, Default)]
struct Html {
    out: String,
    shown: bool,
}

impl Html {
    fn tag(&mut self, tag: &str) {
        self.out.push_str(tag);
    }

    /// Text with `&`, `<`, `>` and `"` escaped.
    fn text(&mut self, text: &str) {
        text.chars().for_each(|c| self.char(c));
    }

    /// One character, escaped; `shown` once anything but whitespace is written.
    fn char(&mut self, c: char) {
        self.shown |= !c.is_whitespace();
        escape(&mut self.out, c);
    }

    /// Lines outside blocks: a `#` heading in bold, every line formatted on its own.
    fn lines(&mut self, text: &str) {
        for (n, line) in text.split('\n').enumerate() {
            if n > 0 {
                self.out.push('\n');
            }
            let hashes = line.bytes().take_while(|b| *b == b'#').count();
            let title = line
                .get(hashes..)
                .and_then(|r| r.strip_prefix(' '))
                .map(str::trim)
                .filter(|t| (1..=6).contains(&hashes) && !t.is_empty());
            match title {
                Some(title) => {
                    self.tag("<b>");
                    self.inline(title, Nest::Tag);
                    self.tag("</b>");
                }
                None => self.inline(line, Nest::Top),
            }
        }
    }

    fn inline(&mut self, text: &str, nest: Nest) {
        let mut i = 0;
        while let Some(c) = text.get(i..).and_then(|r| r.chars().next()) {
            let used = match c {
                '`' => self.code(text, i, nest),
                '[' if nest != Nest::Link => self.link(text.get(i..).unwrap_or_default()),
                '*' | '_' | '~' => self.pair(text, i, nest),
                '\\' => text
                    .get(i + 1..)
                    .and_then(|r| r.chars().next())
                    .filter(char::is_ascii_punctuation)
                    .map(|p| {
                        self.char(p);
                        1 + p.len_utf8()
                    }),
                _ => None,
            };
            i += used.unwrap_or_else(|| {
                self.char(c);
                c.len_utf8()
            });
        }
    }

    /// An inline code span at `at`, kept as written inside other formatting; a run of backticks
    /// with no close is text.
    fn code(&mut self, text: &str, at: usize, nest: Nest) -> Option<usize> {
        let run = backtick_run(text, at);
        let Some(close) = find_backticks(text, at + run, |n| n == run) else {
            self.text(text.get(at..at + run)?);
            return Some(run);
        };
        if nest == Nest::Top {
            self.tag("<code>");
            self.text(text.get(at + run..close)?);
            self.tag("</code>");
        } else {
            self.text(text.get(at..close + run)?);
        }
        Some(close + run - at)
    }

    /// `[label](http…)` at the start of `rest` as a link, its label formatted.
    fn link(&mut self, rest: &str) -> Option<usize> {
        let (label, after) = rest.get(1..)?.split_once("](")?;
        let url = after.get(..after.find(')')?)?;
        let web = url.starts_with("https://") || url.starts_with("http://");
        if !web
            || label.trim().is_empty()
            || label.contains('[')
            || url.contains(char::is_whitespace)
        {
            return None;
        }
        self.tag("<a href=\"");
        url.chars().for_each(|c| escape(&mut self.out, c));
        self.tag("\">");
        self.inline(label, Nest::Link);
        self.tag("</a>");
        Some(label.len() + url.len() + 4)
    }

    /// An emphasis pair opening at `at`, its inside formatted.
    fn pair(&mut self, text: &str, at: usize, nest: Nest) -> Option<usize> {
        let rest = text.get(at..)?;
        let (mark, open, close, end) = PAIRS.iter().find_map(|&(mark, open, close)| {
            rest.starts_with(mark)
                .then(|| closer(text, at, mark))
                .flatten()
                .map(|end| (mark, open, close, end))
        })?;
        self.tag(open);
        let inner = if nest == Nest::Link { nest } else { Nest::Tag };
        self.inline(text.get(at + mark.len()..end)?, inner);
        self.tag(close);
        Some(end + mark.len() - at)
    }
}

/// The owner's outgoing text checks (OJ req. 55).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Checks {
    /// Placeholder words, matched case-insensitively.
    pub(crate) placeholders: Vec<String>,
    /// Characters that must not appear.
    pub(crate) banned: Vec<char>,
}

/// Every relay checks the original words, then renders tables and splits at its own limit.
pub(super) fn answer_parts(
    text: &str,
    checks: &Checks,
    limit: usize,
) -> Result<Vec<SplitPart>, String> {
    let text = text.trim();
    check(text, checks).map_err(|e| format!("refused by the outgoing text checks: {e}"))?;
    split_parts(&render_tables(text), limit).ok_or_else(|| "empty answer".into())
}

/// Refuses text with an unfilled template field (`{name}`), a placeholder word or a banned
/// character; the reason names what matched.
pub(crate) fn check(text: &str, checks: &Checks) -> Result<(), String> {
    let bytes = text.as_bytes();
    for (i, _) in text.match_indices('{') {
        let name: String = text
            .get(i + 1..)
            .unwrap_or_default()
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect();
        let starts_ok = name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
        if starts_ok && bytes.get(i + 1 + name.len()) == Some(&b'}') {
            return Err(format!("unfilled template field {{{name}}}"));
        }
    }
    let lower = text.to_lowercase();
    if let Some(word) = checks
        .placeholders
        .iter()
        .find(|w| !w.is_empty() && lower.contains(&w.to_lowercase()))
    {
        return Err(format!("placeholder word '{word}'"));
    }
    if let Some(c) = text.chars().find(|c| checks.banned.contains(c)) {
        return Err(format!("banned character U+{:04X}", u32::from(c)));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn joined(parts: &[String]) -> String {
        parts.concat()
    }

    #[test]
    fn one_line_collapses_whitespace_and_cuts_by_character() {
        let text = " \n\u{2003}é😀\t\u{00a0}한字  z\u{3000}";
        for (max, expected) in [
            "",
            "é",
            "é😀",
            "é😀 ",
            "é😀 한",
            "é😀 한字",
            "é😀 한字 ",
            "é😀 한字 z",
            "é😀 한字 z",
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(one_line(text, max), expected);
        }
        assert_eq!(one_line("hi \t\u{2003}\n", 3), "hi");
        assert_eq!(one_line(" \n\u{3000}\t", 10), "");
        assert_eq!(one_line("", 10), "");
        assert_eq!(one_line("e\u{0301}", 1), "e");
    }

    #[test]
    fn short_text_is_identical_and_blank_is_refused() {
        assert_eq!(split("  hi\n", 2000).unwrap(), ["  hi\n"]);
        assert!(split(" \n\t", 2000).is_none());
        assert_eq!(utf16_len("a😀"), 3);
    }

    #[test]
    fn cuts_prefer_blank_lines_then_newlines_then_spaces() {
        let text = format!("{}\n\n{}", "a".repeat(30), "b".repeat(30));
        let parts = split(&text, 40).unwrap();
        assert_eq!(parts, ["a".repeat(30), "b".repeat(30)]);
        let words = "word ".repeat(30);
        for p in split(&words, 40).unwrap() {
            assert!(utf16_len(&p) <= 40);
            assert!(!p.starts_with(' '));
        }
        let solid = "x".repeat(95);
        let parts = split(&solid, 40).unwrap();
        assert_eq!(joined(&parts), solid);
        assert!(parts.iter().all(|p| utf16_len(p) <= 40));
    }

    #[test]
    fn cut_priority_uses_the_second_half_in_utf16_units() {
        // A 36-unit window: the newline wins over the later space only at or after unit 18.
        for (left, right, newline) in [
            ("x".repeat(17), "y", false),
            ("한".repeat(17), "y", false),
            ("x".repeat(18), "한", true),
            ("𝔸".repeat(9), "한", true),
        ] {
            let middle = right.repeat(10);
            let end = right.repeat(14);
            let text = format!("{left}\n{middle} {end}");
            let parts = split_parts(&text, 40).unwrap();
            assert_eq!(parts[0].newline_after, newline, "{text}");
            let expected = if newline {
                [left, format!("{middle} {end}")]
            } else {
                [format!("{left}\n{middle}"), end]
            };
            assert_eq!(
                parts.into_iter().map(|p| p.text).collect::<Vec<_>>(),
                expected
            );
        }
    }

    #[test]
    fn surrogate_pairs_stay_together() {
        let text = "😀".repeat(30);
        let parts = split(&text, 11).unwrap();
        assert!(parts.iter().all(|p| utf16_len(p) <= 11));
        assert_eq!(joined(&parts), text);
    }

    #[test]
    fn final_part_accounts_for_reopened_fence_and_utf16_width() {
        let first = "😀".repeat(7);
        let last = "😀".repeat(6);
        let text = format!("```rs\n{first}\n{last}\n```\n ");
        assert_eq!(
            split(&text, 24).unwrap(),
            [
                format!("```rs\n{first}\n```"),
                format!("```rs\n{last}\n```\n "),
            ]
        );
        assert_eq!(
            split(&format!("{text}x"), 24).unwrap(),
            [
                format!("```rs\n{first}\n```"),
                format!("```rs\n{last}\n```"),
                "\n x".to_string(),
            ]
        );
    }

    #[test]
    fn code_blocks_are_closed_and_reopened_with_their_language() {
        let code: String = (0..40).fold(String::new(), |mut s, i| {
            let _ = writeln!(s, "let x{i} = {i};");
            s
        });
        let text = format!("intro\n```rust\n{code}```\nafter");
        let parts = split(&text, 200).unwrap();
        assert!(parts.len() > 2);
        for p in &parts {
            assert!(utf16_len(p) <= 200, "{p}");
            assert_eq!(scan(p).runs % 2, 0, "every part has balanced fences: {p}");
        }
        assert!(parts[1].starts_with("```rust\n") || parts[0].ends_with("```"));
        assert!(
            parts
                .iter()
                .skip(1)
                .filter(|p| p.contains("let"))
                .all(|p| p.starts_with("```rust\n"))
        );
        assert!(parts.last().unwrap().ends_with("after"));
    }

    #[test]
    fn an_opener_without_code_moves_to_the_next_part() {
        let text = format!("{}\n```sh\n{}\n```", "w ".repeat(14), "y".repeat(20));
        let parts = split(&text, 40).unwrap();
        assert!(!parts[0].contains("```"), "{parts:?}");
        assert!(parts[1].starts_with("```sh\ny"), "{parts:?}");
    }

    #[test]
    fn inline_code_span_is_not_split() {
        let text = format!("{} `code span here` tail", "a".repeat(25));
        let parts = split(&text, 40).unwrap();
        assert!(
            parts.iter().all(|p| p.matches('`').count() % 2 == 0),
            "{parts:?}"
        );
    }

    #[test]
    fn many_random_texts_keep_the_limit_and_their_content() {
        let mut seed: u64 = 7;
        let pieces = [
            "word ",
            "\n",
            "\n\n",
            "```py\n",
            "`x` ",
            "😀",
            "é",
            "| a | b |\n",
        ];
        for _ in 0..300 {
            let mut text = String::new();
            for _ in 0..200 {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                text.push_str(pieces[(seed >> 33) as usize % pieces.len()]);
            }
            let Some(parts) = split(&text, 120) else {
                continue;
            };
            for p in &parts {
                assert!(utf16_len(p) <= 120, "{p:?}");
                assert!(!p.trim().is_empty(), "no blank part");
            }
            let letters = |s: &str| s.chars().filter(|c| c.is_alphanumeric()).count();
            let (before, after) = (letters(&text), letters(&joined(&parts)));
            // Only fence-language tags are added or consumed.
            assert!(before.abs_diff(after) <= 2 * 40 * parts.len());
        }
    }

    #[test]
    fn tables_render_aligned_and_idempotent() {
        let text = "Result:\n| name | n |\n|:--|--:|\n| alpha | 1 |\n| b | 22 |\ndone";
        let out = render_tables(text);
        assert_eq!(
            out,
            "Result:\n```\nname  |  n\n----- | --\nalpha |  1\nb     | 22\n```\ndone"
        );
        assert_eq!(render_tables(&out), out);
        let wide = "| 名前 | x |\n|---|---|\n| 漢字漢字 | y |";
        assert!(render_tables(wide).contains("漢字漢字 | y"));
        assert!(render_tables(wide).contains("名前     | x"));
    }

    #[test]
    fn tables_render_after_long_paired_fences() {
        let open = "`".repeat(8192);
        let close = "`".repeat(8193);
        let prefix = format!("```한글````\n{open}\n| a | b |\n|---|---|\n| 1 | 2 |\n{close}\n");
        let text = format!("{prefix}| `a` | ``b`` |\n|---|---|\n| x | y |");
        let out = render_tables(&text);
        assert_eq!(
            out,
            format!("{prefix}```\n`a` | ``b``\n--- | -----\nx   | y\n```")
        );
        assert_eq!(render_tables(&out), out);
    }

    #[test]
    fn ambiguous_or_wide_tables_and_code_are_untouched() {
        for text in [
            "| a | b |\n|---|---|\n| 1 | 2 | 3 |",
            "| a | `b |\n|---|---|\n| 1 | 2 |",
            &format!("| {} | b |\n|---|---|\n| 1 | 2 |", "x".repeat(90)),
            "```\n| a | b |\n|---|---|\n```",
            "```\nopen fence\n| a | b |\n|---|---|",
            "- | a | b |\n|---|---|",
            "| a \\| b | c |",
        ] {
            assert_eq!(render_tables(text), text, "{text}");
        }
        let escaped = render_tables("| a \\| b | c |\n|---|---|\n| `x|y` | 2 |");
        assert!(escaped.contains("a | b | c"), "{escaped}");
        assert!(escaped.contains("`x|y` | 2"), "{escaped}");
    }

    #[test]
    fn rejected_table_candidates_leave_later_overlapping_tables_renderable() {
        let wide = "x".repeat(81);
        let suffix = "|-|-|\n|-|-|\n| a | b |\n";
        let rendered = "```\n- | -\n- | -\na | b\n```\n";
        for prefix in [
            format!("| {wide} | b |\n"),
            format!("| a | b |\n|-|-|\n| {wide} | b |\n"),
        ] {
            assert_eq!(
                render_tables(&format!("{prefix}{suffix}")),
                format!("{prefix}{rendered}")
            );
        }
        assert_eq!(
            render_tables("| a | b |\n|-|-|\n| last |\n|-|\n| x |"),
            "| a | b |\n|-|-|\n```\nlast\n----\nx\n```"
        );
    }

    #[test]
    fn outgoing_checks() {
        let checks = Checks {
            placeholders: vec!["lorem ipsum".into()],
            banned: vec!['\u{2014}'],
        };
        assert!(check("all good {\"a\": 1} { spaced }", &checks).is_ok());
        assert_eq!(
            check("hello {name}", &checks).unwrap_err(),
            "unfilled template field {name}"
        );
        assert!(
            check("Lorem Ipsum here", &checks)
                .unwrap_err()
                .contains("placeholder")
        );
        assert_eq!(
            check("a \u{2014} b", &checks).unwrap_err(),
            "banned character U+2014"
        );
    }

    #[test]
    fn telegram_html_formats_markdown_and_escapes_the_rest() {
        let cases = [
            (
                "**bold** and *it* and _it_ and ~~gone~~",
                "<b>bold</b> and <i>it</i> and <i>it</i> and <s>gone</s>",
            ),
            (
                "run `a<b && c>d` now",
                "run <code>a&lt;b &amp;&amp; c&gt;d</code> now",
            ),
            (
                "# Title `x`\n- snake_case_name, 2 * 3 * 4, **open, ``a`b``",
                "<b>Title `x`</b>\n- snake_case_name, 2 * 3 * 4, **open, <code>a`b</code>",
            ),
            (
                "see [the **docs**](https://x.y/a?b=1&c=\"2\") or [bad](javascript:x)",
                "see <a href=\"https://x.y/a?b=1&amp;c=&quot;2&quot;\">the <b>docs</b></a> or \
                 [bad](javascript:x)",
            ),
            (
                "```rust\nlet a = b < c;\n```\nafter <br>",
                "<pre><code class=\"language-rust\">let a = b &lt; c;</code></pre>\nafter &lt;br&gt;",
            ),
            (
                "```\nplain\n``` and ```x```",
                "<pre>plain</pre> and <pre>x</pre>",
            ),
            (
                "**bold `code` inside** \\*not\\* ***both***",
                "<b>bold `code` inside</b> *not* <b><i>both</i></b>",
            ),
            (
                "**a `**` b** and *open `code`",
                "<b>a `**` b</b> and *open <code>code</code>",
            ),
            (
                "한글 섞인 **볼드 한글** 테스트 😀",
                "한글 섞인 <b>볼드 한글</b> 테스트 😀",
            ),
        ];
        for (markdown, html) in cases {
            assert_eq!(telegram_html(markdown).as_deref(), Some(html), "{markdown}");
        }
        assert_eq!(telegram_html("```\n```"), None);
        assert_eq!(telegram_html("` `"), None);
    }
}
