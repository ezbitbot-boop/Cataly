//! Proof results belong to a submission, not to the lifetime of the Discord connection.

use serde_json::{Value, json};

use super::super::Upload;
use super::{
    Card, DISCORD_LIMIT, Intake, Kind, Language, NAME, Press, Runtime, Snowflake, State, buttons,
    neutral, nonce,
};
use crate::lanes::{ProofCard, ProofReceipt, ProofRender, ProofStatus};
use crate::log;

const PAGE: u8 = 100;
// An older message cannot be this submission; allow for skew between the hub and Discord.
const CLOCK_SKEW_MS: i64 = 5 * 60 * 1000;

struct View {
    dialog: String,
    stamp: String,
    marker: String,
    body: String,
    attachment: Option<String>,
    choices: Vec<String>,
    render: ProofRender,
    stop: Option<Value>,
}

/// Keep the proof footer visible when a result exceeds one Discord message.
fn closed(body: &str, status: &str) -> String {
    const CUT: &str = "…";
    let tail = format!("\n\n{status}");
    let full = body.encode_utf16().count() + tail.encode_utf16().count();
    if full <= DISCORD_LIMIT {
        return format!("{body}{tail}");
    }
    let room =
        DISCORD_LIMIT.saturating_sub(tail.encode_utf16().count() + CUT.encode_utf16().count());
    let mut used = 0;
    let head: String = body
        .chars()
        .take_while(|c| {
            used += c.len_utf16();
            used <= room
        })
        .collect();
    // A cut right after an escaping backslash would escape the mark instead.
    let escaping = head.chars().rev().take_while(|c| *c == '\\').count() % 2 == 1;
    let head = if escaping {
        head.strip_suffix('\\').unwrap_or(&head)
    } else {
        &head
    };
    format!("{head}{CUT}{tail}")
}

impl View {
    fn new(proof: &ProofCard, bot: Snowflake, language: Language, interactive: bool) -> Self {
        let stamp = nonce(&format!("proof:{bot}:{}", proof.id), 0);
        let marker = format!("-# `{stamp}`");
        let render = match (proof.status, interactive) {
            (ProofStatus::Review, true) => ProofRender::Review,
            (ProofStatus::Review, false) => ProofRender::Waiting,
            (ProofStatus::Closing, _) => ProofRender::Closing,
            (ProofStatus::Finished | ProofStatus::Progress | ProofStatus::Superseded, _) => {
                ProofRender::Result
            }
        };
        let (title, [review, done, progress, superseded], unavailable, finish, again) =
            match language {
                Language::Korean => (
                    "제출 증명",
                    ["확인 필요", "끝남", "진행", "대체됨"],
                    "Discord 버튼을 켜면 여기에서 확인할 수 있습니다.",
                    "정리",
                    "계속",
                ),
                Language::English => (
                    "Submission proof",
                    ["Needs review", "Done", "In progress", "Superseded"],
                    "Review is available when Discord buttons are enabled.",
                    "Finish",
                    "Continue",
                ),
            };
        let status = match proof.status {
            ProofStatus::Superseded => superseded,
            ProofStatus::Review => review,
            ProofStatus::Finished => done,
            ProofStatus::Closing | ProofStatus::Progress => progress,
        };
        let body = format!("**{title} · {status}**\n{}", neutral(&proof.body));
        let tail = if render == ProofRender::Waiting {
            format!("{unavailable}\n{marker}")
        } else {
            marker.clone()
        };
        let attachment = (body.encode_utf16().count() + 2 + tail.encode_utf16().count()
            > super::DISCORD_LIMIT)
            .then(|| proof.body.clone());
        let body = closed(&body, &tail);
        let choices = if render == ProofRender::Review {
            vec![finish.into(), again.into()]
        } else {
            Vec::new()
        };
        Self {
            dialog: format!("proof:{}", proof.id),
            stamp,
            marker,
            body,
            attachment,
            choices,
            render,
            stop: (interactive
                && matches!(proof.status, ProofStatus::Review | ProofStatus::Closing))
            .then(|| crate::jobs::ops::render::work::stop(&proof.key, &proof.run, language)),
        }
    }

    fn payload(&self) -> Value {
        let mut components = buttons(&self.stamp, &self.choices, None, false, "");
        if let (Value::Array(rows), Some(stop)) = (&mut components, &self.stop) {
            rows.push(json!({"type": 1, "components": [stop]}));
        }
        json!({"content": self.body, "attachments": [], "components": components})
    }

    fn upload(&self) -> Option<Upload<'_>> {
        self.attachment.as_ref().map(|text| Upload {
            name: "proof.txt",
            mime: "text/plain; charset=utf-8",
            bytes: text.as_bytes(),
        })
    }

    async fn edit(
        &self,
        rest: &super::Rest,
        channel: Snowflake,
        message: Snowflake,
    ) -> Result<(), String> {
        rest.edit_with(channel, message, self.payload(), self.upload().as_slice())
            .await
            .map_err(|e| e.to_string())
    }
}

fn message_id(message: &Value) -> Option<Snowflake> {
    Snowflake::parse(message.get("id")?.as_str()?)
}

fn address(receipt: &ProofReceipt) -> Option<(Snowflake, Snowflake)> {
    Some((
        Snowflake::parse(&receipt.channel)?,
        Snowflake::parse(&receipt.message)?,
    ))
}

enum Search {
    Found(Snowflake),
    Absent,
    More(Snowflake),
}

impl<T: Runtime> Intake<T> {
    // Restore confirmed review buttons before the Gateway can deliver presses. Ordinary questions
    // are closed at startup because their OMP dialogs do not survive in the same way.
    pub(super) async fn restore_proofs(&self) {
        if !self.buttons {
            return;
        }
        for proof in self.lanes.proof_cards().await {
            if let Some(receipt) = &proof.receipt
                && proof.status == ProofStatus::Review
                && receipt.render == ProofRender::Review
                && let Some(at) = address(receipt)
            {
                let view = View::new(&proof, self.bot, self.language, self.buttons);
                self.open_proof(&proof, &view, at);
            }
        }
    }

    pub(super) async fn sync_proofs(&self) {
        for proof in self.lanes.proof_cards().await {
            let view = View::new(&proof, self.bot, self.language, self.buttons);
            // An acknowledged press in progress owns the card until the lane records its answer.
            {
                let mut cards = self.cards.lock();
                if cards
                    .open
                    .get(&view.dialog)
                    .is_some_and(|c| c.state == State::Taking)
                {
                    continue;
                }
                if view.render != ProofRender::Review {
                    cards.open.remove(&view.dialog);
                }
            }
            if let Err(e) = self.sync_proof(&proof, &view).await {
                log::warn(
                    "submission proof not reconciled",
                    &[("lane", &proof.key), ("error", &e)],
                );
            }
        }
    }

    async fn sync_proof(&self, proof: &ProofCard, view: &View) -> Result<(), String> {
        let at = if let Some(receipt) = &proof.receipt {
            let at = address(receipt).ok_or("invalid proof receipt")?;
            if receipt.render == view.render && receipt.quiet == proof.quiet {
                self.open_proof(proof, view, at);
                return Ok(());
            }
            at
        } else {
            let Some(at) = self.publish_proof(proof, view).await? else {
                return Ok(());
            };
            at
        };
        // Discord delivers a press as soon as a button is visible: register the card first
        // (DISC-OUT req. 66, 69). A failed edit leaves no button to press, and the next pass
        // finds the message again by its marker.
        self.open_proof(proof, view, at);
        view.edit(&self.rest, at.0, at.1).await?;
        let receipt = ProofReceipt {
            channel: at.0.to_string(),
            message: at.1.to_string(),
            render: view.render,
            quiet: proof.quiet,
        };
        self.lanes
            .proof_posted(&proof.key, &proof.id, receipt)
            .await
    }

    /// A create may have succeeded before its acknowledgement reached us. Before trying it again,
    /// find the same bot's exact marker in the pinned room; a failed read is not an empty history.
    async fn publish_proof(
        &self,
        proof: &ProofCard,
        view: &View,
    ) -> Result<Option<(Snowflake, Snowflake)>, String> {
        let channel = if let Some(room) = &proof.attempt_room {
            let channel = Snowflake::parse(room).ok_or("invalid proof room")?;
            let before = self.cards.lock().proof_search.get(&view.dialog).copied();
            match self
                .search_proof(channel, before, proof.created_at_ms, &view.marker)
                .await?
            {
                Search::Found(message) => {
                    self.cards.lock().proof_search.remove(&view.dialog);
                    return Ok(Some((channel, message)));
                }
                Search::Absent => {
                    self.cards.lock().proof_search.remove(&view.dialog);
                    channel
                }
                Search::More(before) => {
                    self.cards
                        .lock()
                        .proof_search
                        .insert(view.dialog.clone(), before);
                    self.lanes.approvals.notify_one();
                    return Ok(None);
                }
            }
        } else {
            let route = match proof.thread.as_deref() {
                Some(thread) => thread
                    .strip_prefix(&format!("{NAME}:"))
                    .and_then(Snowflake::parse),
                None => self.settings().home(),
            };
            let Some(channel) = route else {
                return Ok(None);
            };
            self.lanes
                .proof_room(&proof.key, &proof.id, &channel.to_string())
                .await?;
            channel
        };
        let mut payload = view.payload();
        // Its buttons come with the edit after the card is registered (see `sync_proof`).
        super::super::put(&mut payload, "components", json!([]));
        super::super::put(&mut payload, "nonce", json!(view.stamp));
        let posted = self
            .rest
            .create_with(channel, payload, view.upload().as_slice())
            .await
            .map_err(|e| e.to_string())?;
        let message = message_id(&posted).ok_or("invalid proof message ID")?;
        Ok(Some((channel, message)))
    }

    async fn search_proof(
        &self,
        channel: Snowflake,
        before: Option<Snowflake>,
        since_ms: i64,
        marker: &str,
    ) -> Result<Search, String> {
        let page = self
            .rest
            .messages(channel, before, PAGE)
            .await
            .map_err(|e| e.to_string())?;
        let mut older = before;
        for row in &page {
            let id = message_id(row)
                .filter(|id| older.is_none_or(|prev| *id < prev))
                .ok_or("invalid proof history order")?;
            older = Some(id);
            let author = row
                .pointer("/author/id")
                .and_then(Value::as_str)
                .and_then(Snowflake::parse)
                .ok_or("proof history did not identify a message author")?;
            if author == self.bot {
                let content = row["content"]
                    .as_str()
                    .ok_or("proof history did not contain the bot's content")?;
                if content.lines().last() == Some(marker) {
                    return Ok(Search::Found(id));
                }
            }
        }
        if page.is_empty() {
            self.rest
                .history_readable(channel)
                .await
                .map_err(|e| e.to_string())?;
        }
        if page.len() < usize::from(PAGE) {
            return Ok(Search::Absent);
        }
        let oldest = older.ok_or("proof history has no cursor")?;
        if oldest.seq() < Snowflake::at_ms(since_ms.saturating_sub(CLOCK_SKEW_MS)) {
            Ok(Search::Absent)
        } else {
            Ok(Search::More(oldest))
        }
    }

    fn open_proof(&self, proof: &ProofCard, view: &View, at: (Snowflake, Snowflake)) {
        if view.render != ProofRender::Review {
            return;
        }
        self.cards
            .lock()
            .open
            .entry(view.dialog.clone())
            .or_insert_with(|| Card {
                dialog: view.dialog.clone(),
                channel: at.0,
                message: at.1,
                kind: Kind::Proof {
                    key: proof.key.clone(),
                    id: proof.id.clone(),
                },
                choices: view.choices.clone(),
                body: view.body.clone(),
                stamp: view.stamp.clone(),
                state: State::Open,
                items: None,
                draft: Vec::new(),
                extra: Vec::new(),
                target: None,
            });
    }

    pub(super) async fn submit_proof(
        &self,
        card: &Card,
        key: &str,
        id: &str,
        finish: bool,
        press: &Press,
    ) {
        match self.lanes.answer_proof(key, id, finish).await {
            Ok(_) => {
                self.cards.remove(&card.dialog);
            }
            Err(e) => {
                self.cards.reopen(&card.dialog);
                let note = json!({"content": neutral(&e), "flags": 64});
                if let Err(e) = self
                    .rest
                    .follow_up(self.application, &press.token, note)
                    .await
                {
                    log::info("proof press outcome not sent", &[("error", &e)]);
                }
            }
        }
        self.lanes.approvals.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_proof_keeps_its_footer_without_escaping_the_cut_mark() {
        let status = "Proof result";
        assert_eq!(closed("short", status), format!("short\n\n{status}"));
        let cut = closed(&"😀".repeat(1200), status);
        assert!(cut.encode_utf16().count() <= DISCORD_LIMIT);
        assert!(cut.ends_with(&format!("…\n\n{status}")));
        let escaped = closed(
            &format!("{}\\*{}", "a".repeat(1986), "b".repeat(10)),
            "Withdrawn.",
        );
        assert!(!escaped.contains("\\…"), "{escaped}");
    }
}
