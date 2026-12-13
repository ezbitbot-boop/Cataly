//! Typed answers to question cards (DISC-OUT req. 70-73): the texts around them and the field-limit
//! messages (number ranges, text lengths, required fields) in the owner's language
//! (`[hub] language`), and a typed answer to one part of a card with several questions or fields.

use super::super::form::{Limits, Misfit};
use super::panel::{Item, Val};
use super::{Card, Kind, neutral, pick};
use crate::config::Language;

/// The texts around typed answers. A pair is the text before and after the inserted value.
pub(super) struct Words {
    /// Under a question that takes a typed answer.
    pub(super) hint: &'static str,
    /// Under a question with menus.
    pub(super) panel_hint: &'static str,
    /// Added to a card answered by a typed reply.
    pub(super) answered: &'static str,
    /// A reply to a card with several open parts that names none of them.
    pub(super) which: &'static str,
    /// An answer that is empty or too long.
    pub(super) length: &'static str,
    retry: [&'static str; 2],
    number: [&'static str; 2],
    recorded: [&'static str; 2],
    /// A required part left without an answer, around its name.
    required: [&'static str; 2],
    /// Fill in answers that were refused, around the problems.
    not_taken: [&'static str; 2],
    /// Submit refused, around the problems.
    not_submitted: [&'static str; 2],
    /// The head of a card with one question, several, a choice and a confirmation.
    pub(super) ask_head: &'static str,
    pub(super) asks_head: &'static str,
    pub(super) select_head: &'static str,
    pub(super) confirm_head: &'static str,
    /// The placeholder a question card starts as.
    pub(super) follows: &'static str,
    /// The second and later messages of a large card, around the part number.
    part: [&'static str; 2],
    /// A button press refused: its card is closed, it is not the owner's, or the button is not
    /// one of the card's.
    pub(super) closed: &'static str,
    pub(super) owner_only: &'static str,
    pub(super) not_part: &'static str,
    /// A press whose acknowledgement Discord did not confirm, so it did not count.
    pub(super) unconfirmed: &'static str,
    /// A typed answer that overlapped a press or submission.
    pub(super) busy: &'static str,
    language: Language,
}

pub(super) const fn words(language: Language) -> Words {
    match language {
        Language::Korean => Words {
            hint: "번호를 누르거나, 원하는 답을 채팅으로 보내 주세요.",
            panel_hint: "메뉴에서 고르고 Fill in으로 글을 채운 뒤 Submit을 눌러 주세요. 질문 하나에 답장으로 답할 수도 있어요.",
            answered: "주인님이 채팅으로 답했습니다.",
            which: "열린 질문이 여러 개예요. 답할 질문의 메시지에 답장하거나 메뉴를 써 주세요",
            length: "답은 1자에서 2000자까지예요",
            retry: ["그 답은 받을 수 없어요: ", ". 다시 보내 주세요."],
            number: ["1부터 ", "까지의 번호로 답해 주세요"],
            recorded: [
                "",
                "에 대한 답을 받았어요. 나머지를 채운 뒤 Submit을 눌러 주세요.",
            ],
            required: ["", ": 꼭 답해 주세요"],
            not_taken: ["받지 못했어요: ", ". Fill in을 다시 눌러 주세요."],
            not_submitted: ["제출하지 못했어요: ", "."],
            ask_head: "Cataly의 질문",
            asks_head: "Cataly의 질문들",
            select_head: "Cataly가 고르기를 부탁해요",
            confirm_head: "Cataly가 확인을 부탁해요",
            follows: "Cataly의 질문이 이어집니다.",
            part: ["위 질문의 ", "번째 부분입니다."],
            closed: "이 질문은 닫혔습니다.",
            owner_only: "주인님만 답할 수 있습니다.",
            not_part: "이 버튼은 이 질문에 속하지 않습니다.",
            unconfirmed: "디스코드가 방금 누른 버튼을 확인해 주지 않아 답으로 받지 못했습니다. 질문은 아직 열려 있으니 다시 눌러 주세요.",
            busy: "다른 답을 처리하는 중이라 이 답은 받지 못했어요. 질문이 계속 열려 있으면 다시 보내 주세요.",
            language,
        },
        Language::English => Words {
            hint: "Reply to this message with a number or your answer.",
            panel_hint: "Choose in the menus, use Fill in for text, then press Submit. You can also reply to one question.",
            answered: "Answered by Master's reply.",
            which: "several parts are open; reply to that part's message or use the menus",
            length: "answers are 1 to 2000 characters",
            retry: ["That answer was not taken: ", ". Please try again."],
            number: ["answer with a number from 1 to ", ""],
            recorded: ["Taken for ", "; fill in the rest, then press Submit."],
            required: ["", " is required"],
            not_taken: ["Not taken: ", ". Use Fill in again."],
            not_submitted: ["Not submitted: ", "."],
            ask_head: "Question from the lead",
            asks_head: "Questions from the lead",
            select_head: "Choice asked by the lead",
            confirm_head: "Confirmation asked by the lead",
            follows: "A question from the lead follows.",
            part: ["Part ", " of the question above."],
            closed: "This question is closed.",
            owner_only: "Only Master can answer this.",
            not_part: "This button is not part of the question.",
            unconfirmed: "Discord did not confirm that press, so it did not count. The question is still open: press again.",
            busy: "This answer was not taken because another answer was being processed. If the question stays open, please try again.",
            language,
        },
    }
}

impl Words {
    pub(super) fn retry(&self, problem: &str) -> String {
        format!("{}{problem}{}", self.retry[0], self.retry[1])
    }

    pub(super) fn number(&self, last: usize) -> String {
        format!("{}{last}{}", self.number[0], self.number[1])
    }

    pub(super) fn recorded(&self, part: &str) -> String {
        format!("{}{}{}", self.recorded[0], neutral(part), self.recorded[1])
    }

    pub(super) fn required(&self, name: &str) -> String {
        format!("{}{name}{}", self.required[0], self.required[1])
    }

    pub(super) fn not_taken(&self, problems: &[String]) -> String {
        let [before, after] = self.not_taken;
        format!("{before}{}{after}", problems.join("; "))
    }

    pub(super) fn not_submitted(&self, problems: &[String]) -> String {
        let [before, after] = self.not_submitted;
        format!("{before}{}{after}", problems.join("; "))
    }

    pub(super) fn part(&self, n: usize) -> String {
        format!("{}{n}{}", self.part[0], self.part[1])
    }

    /// How long a question waits, as its default line and closing status say it.
    fn wait(&self, d: std::time::Duration) -> String {
        let s = d.as_secs();
        match (self.language, s >= 60 && s.is_multiple_of(60)) {
            (Language::Korean, true) => format!("{}분", s / 60),
            (Language::Korean, false) => format!("{s}초"),
            (Language::English, true) => format!("{} minute(s)", s / 60),
            (Language::English, false) => format!("{s} s"),
        }
    }

    /// Under a card whose recommended choice is used after `after` (only when the owner set
    /// `form_default_after`).
    pub(super) fn default_line(&self, after: std::time::Duration, choice: usize) -> String {
        let wait = self.wait(after);
        match self.language {
            Language::Korean => format!("{wait} 동안 답이 없으면 {choice}번(추천)으로 진행해요."),
            Language::English => {
                format!("Without an answer in {wait}, choice {choice} (recommended) is used.")
            }
        }
    }

    /// The status of a card closed by its recommended choice.
    pub(super) fn default_used(&self, after: std::time::Duration, label: &str) -> String {
        let wait = self.wait(after);
        match self.language {
            Language::Korean => {
                format!("{wait} 동안 답이 없어 추천 답 \"{label}\"으로 진행했어요.")
            }
            Language::English => {
                format!("No answer within {wait}: the recommended choice \"{label}\" was used.")
            }
        }
    }

    /// Checks `value` against a field's limits; a misfit names the field `name`.
    pub(super) fn check(&self, name: &str, limits: &Limits, value: &str) -> Result<(), String> {
        limits
            .check(value)
            .map_err(|misfit| self.misfit(name, limits, misfit))
    }

    fn misfit(&self, name: &str, limits: &Limits, misfit: Misfit) -> String {
        let least = limits.min_len.unwrap_or(0);
        match (self.language, misfit) {
            (Language::English, Misfit::Length) => format!(
                "{name} takes {least} to {} characters",
                limits
                    .max_len
                    .map_or_else(|| "any number of".into(), |m| m.to_string())
            ),
            (Language::Korean, Misfit::Length) => match limits.max_len {
                Some(most) => format!("{name}: {least}자에서 {most}자까지 써 주세요"),
                None => format!("{name}: {least}자 이상 써 주세요"),
            },
            (Language::English, Misfit::NotNumber) => format!("{name} takes a number"),
            (Language::Korean, Misfit::NotNumber) => format!("{name}: 숫자로 답해 주세요"),
            (Language::English, Misfit::Range) => format!("{name} takes {}", self.range(limits)),
            (Language::Korean, Misfit::Range) => {
                format!("{name}: {}로 답해 주세요", self.range(limits))
            }
        }
    }

    /// The numbers a field takes, as its placeholder and in its misfit.
    pub(super) fn range(&self, limits: &Limits) -> String {
        let (min, max) = (limits.min.as_deref(), limits.max.as_deref());
        match self.language {
            Language::English => format!(
                "a number from {} to {}",
                min.unwrap_or("any"),
                max.unwrap_or("any")
            ),
            Language::Korean => match (min, max) {
                (Some(low), Some(high)) => format!("{low}부터 {high}까지의 숫자"),
                (Some(low), None) => format!("{low} 이상의 숫자"),
                (None, Some(high)) => format!("{high} 이하의 숫자"),
                (None, None) => "숫자".into(),
            },
        }
    }
}

/// The part a typed answer is for: the part whose message was replied to, else the only part
/// still without an answer.
pub(super) fn part_of(card: &Card, replied: Option<usize>) -> Option<usize> {
    if replied.is_some() {
        return replied;
    }
    let mut open = card
        .draft
        .iter()
        .enumerate()
        .filter(|(_, v)| **v == Val::Unset)
        .map(|(n, _)| n);
    match (open.next(), open.next()) {
        (Some(n), None) => Some(n),
        _ => None,
    }
}

/// A typed answer to part `n`: option numbers or labels for a choice (comma-separated where
/// several may be picked), free text where OMP takes it (an `ask` question, a text field).
pub(super) fn part_value(card: &Card, n: usize, text: &str, words: &Words) -> Result<Val, String> {
    let text = text.trim();
    if text.is_empty() || text.chars().count() > 2000 {
        return Err(words.length.into());
    }
    match card.items.as_ref().and_then(|items| items.get(n)) {
        Some(Item::Choice { options, multi, .. }) => {
            let given: Vec<&str> = if *multi {
                text.split(',').collect()
            } else {
                vec![text]
            };
            let picked: Option<Vec<usize>> = given.iter().map(|g| pick(options, g)).collect();
            match picked {
                Some(p) => Ok(Val::Picks(p)),
                None if matches!(card.kind, Kind::Asks { .. }) => Ok(Val::Text(text.to_string())),
                None => Err(words.number(options.len())),
            }
        }
        Some(Item::Text { label, limits, .. }) => {
            words.check(&neutral(label), limits, text)?;
            Ok(Val::Text(text.to_string()))
        }
        None => Err(words.which.into()),
    }
}
