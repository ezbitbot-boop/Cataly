//! The review of the owner's standing guidance: `[cataly] instructions` and `guidance_files`.
//!
//! `guidance.review` changes nothing: it hands Cataly the fixed procedure and each file's digest.
//! `guidance.propose` posts the exact numbered edits through the owner's relay. `guidance.apply`
//! takes only a citation: the owner's original reply selects the proposal and its items. Proposals
//! live only in this hub, one per configured file, until replaced, applied or expired.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use serde_json::Value;
use tokio::sync::Mutex;

use super::Hub;
use super::owner::{self, Word};
use super::persona;
use crate::config::file::{self, Snapshot};
use crate::params as p;
use crate::sys::{now_ms, secrets};

const PROCEDURE: &str = include_str!("../../assets/guidance-review.md");
const APPROVE: &str = "approve guidance ";
const DAY_MS: i64 = 24 * 60 * 60 * 1000;
const BUSY: &str = "another guidance proposal is being posted or applied; try again after it";
const CHANGED: &str = "the guidance file changed; review it again and ask for fresh approval";
const EXPIRED: &str = "no current guidance proposal for that reply here; review it again";
const HOW: &str = "cite the owner's standalone approval exactly as posted, with just the chosen \
                   item numbers in order, comma-separated";
/// One change at a time, `persona.set` included, so a second one sees the first.
pub(super) static WRITING: Mutex<()> = Mutex::const_new(());

/// One replacement: `old` is in the reviewed file exactly once.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Edit {
    old: String,
    new: String,
}

/// The edits and approval code never come back from the model at write time.
pub(super) struct Proposal {
    path: PathBuf,
    file: (u64, u64),
    digest: String,
    edits: Vec<Edit>,
    id: String,
    relay: String,
    room: String,
    posted_ms: i64,
}

/// The files under review, as configured.
fn files(hub: &Hub) -> Result<Vec<PathBuf>, String> {
    let config = hub.config();
    let lead = config.lead.as_ref().ok_or("Cataly is not configured")?;
    let own = lead.instructions.iter();
    Ok(own.chain(&lead.guidance_files).cloned().collect())
}

/// Never offer a saved original for editing, even when named in the configuration.
fn read(path: &Path) -> Result<Snapshot, String> {
    if let Some(name) = path.file_name().and_then(|s| s.to_str())
        && let Some((_, suffix)) = name.strip_suffix(".bak").and_then(|s| s.rsplit_once('.'))
        && suffix.len() == 12
        && suffix.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err("a saved guidance backup".into());
    }
    file::snapshot(path)
}

fn contents<'a>(path: &Path, now: &'a Snapshot) -> Result<&'a str, String> {
    let bytes = now
        .bytes
        .as_deref()
        .ok_or_else(|| format!("{} does not exist", path.display()))?;
    std::str::from_utf8(bytes).map_err(|_| format!("{} is not UTF-8", path.display()))
}

/// `guidance.review`: the procedure and the files, never their text.
pub(crate) fn review(hub: &Hub) -> Result<String, String> {
    let files = files(hub)?;
    if files.is_empty() {
        return Err(
            "no guidance to review: neither [cataly] instructions nor guidance_files is set".into(),
        );
    }
    let mut out = format!("{}\n\nFiles under review:\n", PROCEDURE.trim_end());
    for path in files {
        let result = read(&path).and_then(|now| {
            let text = contents(&path, &now)?;
            let _ = writeln!(
                out,
                "- {}: {} bytes, {} lines, digest {}",
                path.display(),
                text.len(),
                text.lines().count(),
                now.digest()
            );
            Ok::<_, String>(())
        });
        if let Err(why) = result {
            let _ = writeln!(out, "- {}: cannot be changed: {why}", path.display());
        }
    }
    Ok(out)
}

/// `old` with every edit made, each found in `old` itself, or why none is.
fn edited<'a>(old: &str, edits: impl IntoIterator<Item = &'a Edit>) -> Result<String, String> {
    let mut spots = Vec::new();
    for (n, edit) in (1..).zip(edits) {
        match (old.find(&edit.old), old.rfind(&edit.old)) {
            _ if edit.old.is_empty() => return Err(format!("edit {n}: old is empty")),
            (Some(first), Some(last)) if first == last => {
                spots.push((first, first + edit.old.len(), edit.new.as_str(), n));
            }
            (None, _) => return Err(format!("edit {n}: old is not in the file")),
            _ => return Err(format!("edit {n}: old is in the file more than once")),
        }
    }
    spots.sort_unstable();
    let (mut new, mut done, mut before) = (String::with_capacity(old.len()), 0, 0);
    for (start, end, text, n) in spots {
        if start < done {
            return Err(format!("edits {before} and {n} overlap"));
        }
        new.push_str(old.get(done..start).unwrap_or_default());
        new.push_str(text);
        (done, before) = (end, n);
    }
    new.push_str(old.get(done..).unwrap_or_default());
    if new == old {
        return Err("the edits change nothing".into());
    }
    if new.trim().is_empty() {
        return Err("the edits would leave the file empty".into());
    }
    if !persona::same_block(old, &new) {
        return Err("the edits touch the persona block; persona.set changes that".into());
    }
    Ok(new)
}

/// Show every item in one message. Quote line breaks, controls and backticks so even a file
/// containing chat markup cannot end the block or supply its own approval line.
fn preview(path: &Path, digest: &str, edits: &[Edit], id: &str) -> Result<String, String> {
    let path = secrets::mask_all(&path.to_string_lossy());
    if path.contains(secrets::MASK) {
        return Err("cannot show a masked file name in a proposal".into());
    }
    let mut body = format!("{path:?}\ndigest {digest}\n");
    let mut numbers = String::new();
    for (n, edit) in (1..).zip(edits) {
        if [edit.old.as_str(), edit.new.as_str()]
            .into_iter()
            .any(|s| secrets::mask_all(s) != s)
        {
            return Err("omit edits containing private or masked text".into());
        }
        let _ = writeln!(body, "{n}. {:?} -> {:?}", edit.old, edit.new);
        if n > 1 {
            numbers.push(',');
        }
        let _ = write!(numbers, "{n}");
    }
    let body = body.replace('`', "\\u{60}");
    let text = format!(
        "Guidance proposal (replaces the previous one for this file):\n```\n{body}```\n\
         To approve, send this line here within 24 hours. Keep only the numbers you want, in order:\n\
         {APPROVE}{id} {numbers}"
    );
    if secrets::mask(&text) != text {
        return Err("cannot show this proposal without masking it".into());
    }
    if crate::relay::text::utf16_len(&text) > crate::relay::text::DISCORD_LIMIT {
        return Err("proposal too long for one message; propose fewer or shorter edits".into());
    }
    Ok(text)
}

/// A timer or an unrelated message in another room is not permission to display private
/// text there. Slack may leave a space after removing the bot's address.
fn display_request(word: &Word, sent: i64, now: i64) -> bool {
    word.text.len() <= 100
        && matches!(
            word.text.trim_start_matches(' '),
            "show guidance here" | "review guidance here" | "여기서 지침 보여줘"
        )
        && [sent, word.admitted_ms]
            .into_iter()
            .all(|at| (0..DAY_MS).contains(&now.saturating_sub(at)))
}

/// Register only the exact reply the relay confirmed, never a pending draft.
pub(super) async fn propose(hub: &Hub, input: &Value) -> Result<String, String> {
    let (request, sent) = owner::original_word_at(&hub.store, p::MESSAGE.some(input)?).await?;
    if !display_request(&request, sent, now_ms()) {
        return Err(
            "ask the owner to send “show guidance here” in the room for the proposal".into(),
        );
    }
    let path = Path::new(p::PATH.need(input, 4096, true)?);
    let digest = p::DIGEST.need(input, 64, true)?;
    let raw = p::EDITS.raw(input).ok_or("edits required")?;
    if raw
        .as_array()
        .is_none_or(|a| !(1..=16).contains(&a.len()) || !a.iter().all(Value::is_object))
    {
        return Err("edits: give 1 to 16 replacements".into());
    }
    let edits = Vec::<Edit>::deserialize(raw)
        .map_err(|_| "edits: a list of {old, new}, both strings".to_string())?;
    if input.as_object().is_none_or(|a| a.len() != 5) {
        return Err("give only op, message, path, digest and edits".into());
    }
    // This lock orders registrations and consumption. The file writer lock is never held
    // across a post, and a second proposal cannot race delivery of the first.
    let mut pending = hub.guidance.try_lock().map_err(|_| BUSY)?;
    let configured = files(hub)?;
    let path = configured
        .iter()
        .find(|p| p.as_path() == path)
        .ok_or("path: not a file guidance.review lists")?;
    let now = read(path)?;
    let old = contents(path, &now)?;
    let file = now.file_id().ok_or(CHANGED)?;
    if now.digest() != digest {
        return Err(CHANGED.into());
    }
    file::check_fits(path, &now, edited(old, &edits)?.as_bytes())?;
    let mut nonce = [0; 8];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut nonce)
        .map_err(|_| "could not generate a guidance proposal ID")?;
    let id = crate::sys::hex(&nonce);
    if pending.iter().any(|p| p.id == id) {
        return Err("could not generate a unique guidance proposal ID".into());
    }
    let text = preview(path, digest, &edits, &id)?;
    // A post in doubt must not leave the previous approval live. A config reload cannot
    // grow this list beyond the configured paths, nor can a second link create a second slot.
    pending.retain(|p| p.file != file && p.path != *path && configured.contains(&p.path));
    let shared = match request.relay.as_str() {
        "discord" => &hub.discord,
        "telegram" => &hub.telegram,
        _ => &hub.slack,
    };
    let result = shared
        .answer(
            &request.room,
            &request.message,
            &text,
            Some(&request.room),
            Vec::new(),
            false,
            None,
            false,
        )
        .await?;
    let relay = request.relay.clone();
    let room = hub
        .store
        .read(move |r| {
            r.guidance_destination(&request.relay, &request.room, &request.message, &text)
        })
        .await
        .map_err(|e| e.to_string())?
        .ok_or("proposal not confirmed as shown; no approval will work for it")?;
    pending.push(Proposal {
        path: path.clone(),
        file,
        digest: digest.into(),
        edits,
        id,
        relay,
        room,
        posted_ms: now_ms(),
    });
    Ok(format!(
        "{result}. Await his standalone approval; no file changed."
    ))
}

/// The exact command is shorter than the relay's retained 500 UTF-16 units. Never trim a
/// trailing qualification off a truncated owner message.
fn selection<'a>(items: &'a [Edit], numbers: &str) -> Result<Vec<&'a Edit>, String> {
    let mut chosen = Vec::new();
    let mut previous = 0;
    for number in numbers.split(',') {
        let n = number.parse::<usize>().map_err(|_| HOW)?;
        if n <= previous || number.starts_with(['+', '0']) {
            return Err(HOW.into());
        }
        chosen.push(items.get(n - 1).ok_or(HOW)?);
        previous = n;
    }
    Ok(chosen)
}

/// Keeps the original beside the file, named by its digest; one already kept is left as it is.
fn keep(path: &Path, now: &Snapshot, text: &str) -> Result<PathBuf, String> {
    let digest = now.digest();
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(format!(".{}.bak", digest.get(..12).unwrap_or(&digest)));
    let copy = path.with_file_name(name);
    let kept = file::snapshot(&copy)?;
    if kept.bytes.is_none() {
        file::publish_in_place(&copy, &kept, text.as_bytes())?;
    } else if kept.bytes != now.bytes {
        return Err(format!("{} holds something else", copy.display()));
    }
    Ok(copy)
}

fn require_later(posted: i64, sent: i64, admitted: i64, now: i64) -> Result<(), String> {
    if !(0..DAY_MS).contains(&now.saturating_sub(posted)) {
        return Err(EXPIRED.into());
    }
    if sent <= posted || admitted <= posted || sent > now || admitted > now {
        return Err("the approval must be sent after the proposal; ask for a fresh reply".into());
    }
    Ok(())
}

/// A reply selects one single-use slot, not caller-supplied edits or a caller-supplied file.
pub(super) async fn apply(hub: &Hub, word: &Word, sent_ms: i64) -> Result<String, String> {
    // Even all 16 numbers take fewer than 100 bytes. The retained owner words may be a
    // 500-unit prefix; reject padding that could otherwise hide trailing qualifications.
    if word.text.len() > 100 {
        return Err(HOW.into());
    }
    let (id, numbers) = word
        .text
        .trim_start_matches(' ')
        .strip_prefix(APPROVE)
        .and_then(|s| s.split_once(' '))
        .ok_or(HOW)?;
    let mut pending = hub.guidance.try_lock().map_err(|_| BUSY)?;
    let proposal = pending
        .iter()
        .find(|p| p.id == id && p.relay == word.relay && p.room == word.room)
        .ok_or(EXPIRED)?;
    require_later(proposal.posted_ms, sent_ms, word.admitted_ms, now_ms())?;
    let chosen = selection(&proposal.edits, numbers)?;
    let count = chosen.len();
    let _one = WRITING.lock().await;
    let path = &proposal.path;
    if !files(hub)?.contains(path) {
        return Err("path: no longer a file guidance.review lists".into());
    }
    let now = read(path)?;
    let old = contents(path, &now)?;
    if now.file_id() != Some(proposal.file) || now.digest() != proposal.digest {
        return Err(CHANGED.into());
    }
    let new = edited(old, chosen)?;
    file::check_fits(path, &now, new.as_bytes())?;
    let (relay, room, message) = (word.relay.clone(), word.room.clone(), word.message.clone());
    let prefix = format!("{APPROVE}{id} ");
    if hub
        .store
        .read(move |r| r.guidance_superseded(&relay, &room, &message, sent_ms, &prefix))
        .await
        .map_err(|e| e.to_string())?
    {
        return Err("another approval supersedes or conflicts with this one".into());
    }
    require_later(proposal.posted_ms, sent_ms, word.admitted_ms, now_ms())?;
    let copy = keep(path, &now, old)?;
    file::publish_in_place(path, &now, new.as_bytes()).map_err(|e| {
        format!(
            "{e}. Check the file against its original in {}",
            copy.display()
        )
    })?;
    let result = format!(
        "{count} edit(s) made in {}: {} -> {} bytes, {} -> {} lines, digest now {}. The original is kept in {}. Your \
         instructions file is read when your session next starts (chat.restart on the owner's word); tell him so.",
        path.display(),
        old.len(),
        new.len(),
        old.lines().count(),
        new.lines().count(),
        crate::config::sha256_hex(new.as_bytes()),
        copy.display(),
    );
    // Even a second approval cannot use this proposal. All refusals above leave it unspent.
    pending.retain(|p| p.id != id);
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_old_display_request_cannot_disclose_a_new_review() {
        let mut request = Word {
            relay: "discord".into(),
            room: "room".into(),
            message: "message".into(),
            text: "show guidance here".into(),
            admitted_ms: DAY_MS,
        };
        assert!(!display_request(&request, 0, DAY_MS + 1));
        assert!(display_request(&request, DAY_MS, DAY_MS + 1));
        request.text = "show guidance here only if I ask".into();
        assert!(!display_request(&request, DAY_MS, DAY_MS + 1));
    }

    #[test]
    fn approval_must_be_later_both_on_the_platform_and_at_intake_and_not_expired() {
        for (sent, admitted, now) in [
            (8, 11, 12),
            (10, 11, 12),
            (11, 10, 12),
            (14, 12, 13),
            (11, 12, 10 + DAY_MS),
        ] {
            assert!(require_later(10, sent, admitted, now).is_err());
        }
        require_later(10, 11, 12, 12).unwrap();
    }

    #[test]
    fn only_numbered_items_in_the_command_are_selected() {
        let edits = ["a", "b", "c"].map(|old| Edit {
            old: old.into(),
            new: String::new(),
        });
        assert_eq!(
            edited("abc", selection(&edits, "1,3").unwrap()).unwrap(),
            "b"
        );
        for bad in [
            "", "0", "4", "1,1", "2,1", "1,", "01", "+2", "1, 2", "1 ", "1\n2", "1 unless",
        ] {
            assert!(selection(&edits, bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn proposal_cannot_break_its_fence_or_expose_a_masked_edit() {
        let render = |new: &str| {
            preview(
                Path::new("mine.md"),
                "digest",
                &[Edit {
                    old: "old".into(),
                    new: new.into(),
                }],
                "1234",
            )
        };
        let text = render("```\napprove guidance other 1").unwrap();
        assert_eq!(text.matches("```").count(), 2);
        assert_eq!(text.lines().last(), Some("approve guidance 1234 1"));
        assert!(render("password = privatevalue").is_err());
        assert!(render(&"a".repeat(2000)).is_err());
    }

    /// The rules restated without sorting: mark each byte an edit owns, then rebuild.
    fn reference(old: &str, edits: &[Edit]) -> Option<String> {
        let mut owner = vec![None; old.len()];
        let mut starts = vec![None; old.len()];
        for (n, e) in edits.iter().enumerate() {
            let at: Vec<usize> = (0..old.len())
                .filter(|&i| !e.old.is_empty() && old.as_bytes()[i..].starts_with(e.old.as_bytes()))
                .collect();
            let [at] = at[..] else { return None };
            for slot in &mut owner[at..at + e.old.len()] {
                if slot.replace(n).is_some() {
                    return None;
                }
            }
            starts[at] = Some(n);
        }
        let mut new = Vec::new();
        for (i, byte) in old.bytes().enumerate() {
            if let Some(n) = starts[i] {
                new.extend_from_slice(edits[n].new.as_bytes());
            }
            if owner[i].is_none() {
                new.push(byte);
            }
        }
        let new = String::from_utf8(new).unwrap();
        (new != old && !new.trim().is_empty()).then_some(new)
    }

    /// Every text of up to `max` letters.
    fn texts(letters: &[&str], max: usize) -> Vec<String> {
        let mut all = vec![String::new()];
        let mut last = all.clone();
        for _ in 0..max {
            last = last
                .iter()
                .flat_map(|t| letters.iter().map(move |l| format!("{t}{l}")))
                .collect();
            all.extend(last.iter().cloned());
        }
        all
    }

    /// All files of up to four letters, with no, one or two edits in both orders.
    #[test]
    fn edits_agree_with_the_plain_rules_over_every_small_case() {
        let letters = ["a", "가", "\n"];
        let mut edits = Vec::new();
        for old in texts(&letters, 2) {
            for new in ["", "a", "나a"] {
                edits.push(Edit {
                    old: old.clone(),
                    new: new.into(),
                });
            }
        }
        let (mut made, mut refused) = (0, 0);
        let mut check = |old: &str, edits: &[Edit]| {
            let got = edited(old, edits).ok();
            assert_eq!(got, reference(old, edits), "{old:?} {edits:?}");
            *(if got.is_some() {
                &mut made
            } else {
                &mut refused
            }) += 1;
        };
        for old in texts(&letters, 4) {
            check(&old, &[]);
            for a in &edits {
                check(&old, std::slice::from_ref(a));
                for b in &edits {
                    check(&old, &[a.clone(), b.clone()]);
                }
            }
        }
        assert!(made > 1000 && refused > 1000, "{made} {refused}");
    }

    #[test]
    fn the_persona_block_stays_as_it_is() {
        let persona = "<!-- cataly persona: set on x -->\nBe kind.\n<!-- /cataly persona -->\n";
        let old = format!("one\n{persona}two\n");
        let run = |from: &str, to: &str| {
            edited(
                &old,
                &[Edit {
                    old: from.into(),
                    new: to.into(),
                }],
            )
        };
        assert_eq!(run("one\n", "").unwrap(), format!("{persona}two\n"));
        assert_eq!(run("two", "2").unwrap(), format!("one\n{persona}2\n"));
        for (from, to) in [
            ("Be kind.", "Be rude."),
            ("two", persona),
            (persona, ""),
            ("one\n<!--", "<!--x"),
            ("-->\ntwo", "-->two"),
            (
                "one",
                "<!-- cataly persona -->\nx\n<!-- /cataly persona -->",
            ),
        ] {
            assert!(run(from, to).unwrap_err().contains("persona"), "{from}");
        }
    }
}
