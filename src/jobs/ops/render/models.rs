//! Private session and model pickers for the ops panel.

pub(crate) mod desk;

use std::collections::HashSet;
use std::fmt::Write as _;

use serde_json::{Map, Value, json};

use super::{PICKER_MAX, PRIMARY, SECONDARY, button, cut, plain, t};
use crate::config::Language;
use crate::host::{inbox::LEAD, model::Recovery};
use crate::lanes::record::model_error;
use crate::relay::text::utf16_len;

pub(crate) const OPEN: &str = "ops:model";
pub(crate) const TARGET: &str = "ops:model:target";
pub(crate) const PAGE: &str = "ops:model:page:";
pub(crate) const PICK: &str = "ops:model:pick:";
pub(crate) const TYPE: &str = "ops:model:type:";
pub(crate) const SUBMIT: &str = "ops:model:submit:";
pub(crate) const INPUT: &str = "model";

const OPTION_MAX: usize = 100;
const MODEL_INPUT_MAX: usize = 256;
// Leave room for the session name and for escaping the selector within 2,000 UTF-16 units.
const MODEL_DISPLAY_MAX: usize = 800;

/// A process and OMP conversation offered together in a private session picker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Target {
    /// The lane key, or the reserved lead key.
    pub(crate) key: String,
    /// The live process handle.
    pub(crate) handle: String,
    /// The selected OMP conversation in that process.
    pub(crate) session_id: String,
    /// The current selector, empty when OMP has not reported a model.
    pub(crate) model: String,
}

impl Target {
    /// A bounded wire identifier for both pieces, even for long provider session IDs.
    pub(crate) fn binding(&self) -> String {
        let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
        hash.update(self.handle.as_bytes());
        hash.update(&[0]);
        hash.update(self.session_id.as_bytes());
        crate::sys::hex(hash.finish().as_ref())
    }
}

fn name(target: &Target, lang: Language) -> String {
    if target.key == LEAD {
        return "Cataly".into();
    }
    let label = t(lang, "작업 세션", "Work session");
    option_text(format!("{label} {}", target.key))
}

fn option_text(name: String) -> String {
    if utf16_len(&name) <= OPTION_MAX {
        return name;
    }
    let mut shortened: String = name
        .chars()
        .scan(OPTION_MAX - 1, |left, c| {
            *left = left.checked_sub(c.len_utf16())?;
            Some(c)
        })
        .collect();
    shortened.push('…');
    shortened
}

fn select_row(custom_id: &str, placeholder: &str, options: &[Value]) -> Value {
    json!({"type": 1, "components": [{
        "type": 3,
        "custom_id": custom_id,
        "placeholder": placeholder,
        "min_values": 1,
        "max_values": 1,
        "options": options,
    }]})
}

fn message(content: &str, components: &[Value]) -> Map<String, Value> {
    Map::from_iter([
        ("content".into(), json!(content)),
        ("components".into(), json!(components)),
        ("allowed_mentions".into(), json!({"parse": []})),
    ])
}

/// One page of live sessions as Discord message data. Page numbers in button IDs are zero-based.
pub(crate) fn targets(all: &[Target], page: usize, lang: Language) -> Map<String, Value> {
    let pages = all.len().div_ceil(PICKER_MAX);
    if pages == 0 {
        return message(
            t(lang, "실행 중인 세션이 없어요.", "No sessions are running."),
            &[],
        );
    }
    let page = page.min(pages - 1);
    let options: Vec<_> = all
        .iter()
        .skip(page * PICKER_MAX)
        .take(PICKER_MAX)
        .map(|target| json!({"label": name(target, lang), "value": target.binding()}))
        .collect();
    let rows = vec![select_row(TARGET, t(lang, "세션", "Session"), &options)];
    let prompt = t(
        lang,
        "모델을 바꿀 세션을 고르세요.",
        "Choose a session to change its model.",
    );
    paged(prompt, rows, page, pages, PAGE, lang)
}

fn paged(
    prompt: &str,
    mut rows: Vec<Value>,
    page: usize,
    pages: usize,
    prefix: &str,
    lang: Language,
) -> Map<String, Value> {
    if pages <= 1 {
        return message(prompt, &rows);
    }
    let mut navigation = Vec::with_capacity(2);
    if page > 0 {
        navigation.push(button(
            t(lang, "이전", "Previous"),
            "⬅️",
            &format!("{prefix}{}", page - 1),
            SECONDARY,
        ));
    }
    if page + 1 < pages {
        navigation.push(button(
            t(lang, "다음", "Next"),
            "➡️",
            &format!("{prefix}{}", page + 1),
            SECONDARY,
        ));
    }
    rows.push(json!({"type": 1, "components": navigation}));
    message(&format!("{prompt} ({}/{pages})", page + 1), &rows)
}

/// Recovery values identify the interrupted operation, never a truncated display selector.
pub(crate) fn recovery(target: &Target, pending: &Recovery, lang: Language) -> Value {
    let prompt = t(
        lang,
        "모델 변경이 중단됐어요. 사용할 모델과 추론 강도를 선택하세요.",
        "The model change was interrupted. Choose the model and thinking level to use.",
    );
    let scope = if pending.persist {
        t(
            lang,
            "다음 시작에도 적용돼요.",
            "This will also apply at the next start.",
        )
    } else {
        t(
            lang,
            "현재 세션에만 적용돼요.",
            "This applies to the live session only.",
        )
    };
    let mut content = format!("**{}**\n{prompt} {scope}", plain(&name(target, lang)));
    let mut options = Vec::new();
    for (action, label, selector) in [
        (
            "previous",
            t(lang, "이전 모델로 복원", "Restore previous"),
            pending.previous.as_deref(),
        ),
        (
            "target",
            t(lang, "요청한 모델 적용", "Apply target model"),
            Some(pending.target.as_str()),
        ),
        (
            "current",
            t(lang, "현재 모델 유지", "Keep current"),
            pending.current.as_deref(),
        ),
    ] {
        let Some(selector) = selector else { continue };
        // Three choices, including escaping, must fit in the same private message.
        let display = plain(&cut(selector, MODEL_INPUT_MAX));
        let _ = write!(content, "\n{label} · {display}");
        options.push(json!({
            "label": label,
            "description": option_text(selector.to_owned()),
            "value": format!("recover:{}:{action}", pending.id),
        }));
    }
    let row = select_row(
        &format!("{PICK}{}", target.binding()),
        t(lang, "모델 변경 복구", "Recover model change"),
        &options,
    );
    Value::Object(message(&content, &[row]))
}

/// The selected session's current model and the owner's choices as Discord message data.
pub(crate) fn choices(
    target: &Target,
    suggestions: &[String],
    picker: &[crate::host::model::PickerModel],
    lang: Language,
) -> Value {
    let binding = target.binding();
    let mut seen = HashSet::new();
    let mut eligible = suggestions
        .iter()
        .chain(picker.iter().map(|row| &row.selector))
        .map(String::as_str)
        .filter(|selector| {
            selector.len() <= MODEL_INPUT_MAX
                && utf16_len(selector) <= OPTION_MAX
                && model_error(selector).is_none()
                && seen.insert(*selector)
        });
    let options: Vec<Value> = eligible
        .by_ref()
        .take(PICKER_MAX)
        .map(|selector| {
            if let Some(row) = picker.iter().find(|row| row.selector == selector)
                && !row.thinking.is_empty()
            {
                let label = t(lang, "추론 강도", "Thinking");
                let levels = row.thinking.join(", ");
                let description = cut(&format!("{label}: {levels}"), OPTION_MAX);
                json!({"label": selector, "value": selector, "description": description})
            } else {
                json!({"label": selector, "value": selector})
            }
        })
        .collect();
    let mut rows = Vec::with_capacity(2);
    if !options.is_empty() {
        rows.push(select_row(
            &format!("{PICK}{binding}"),
            t(lang, "추천 모델", "Suggested models"),
            &options,
        ));
    }
    rows.push(json!({"type": 1, "components": [entry_button(&format!("{TYPE}{binding}"), lang)]}));
    let name = plain(&name(target, lang));
    let current = t(lang, "현재 모델", "Current model");
    let model = if target.model.is_empty() {
        t(lang, "알 수 없음", "Unknown").into()
    } else {
        plain(&cut(&target.model, MODEL_DISPLAY_MAX))
    };
    let mut content = format!("**{name}**\n{current} · {model}");
    if eligible.next().is_some() {
        content.push_str(t(
            lang,
            "\n추천 모델은 처음 25개만 표시합니다. 다른 모델은 ‘직접 입력’으로 선택하세요.",
            "\nOnly the first 25 suggestions are shown. Use Enter model for another model.",
        ));
    }
    Value::Object(message(&content, &rows))
}

fn entry_button(id: &str, lang: Language) -> Value {
    button(t(lang, "직접 입력", "Enter model"), "⌨️", id, PRIMARY)
}

fn input_modal(id: &str, description: &str, lang: Language) -> Value {
    json!({"type": 9, "data": {
        "custom_id": id,
        "title": t(lang, "모델 변경", "Change model"),
        "components": [{
            "type": 18,
            "label": t(lang, "모델 선택자", "Model selector"),
            "description": description,
            "component": {
                "type": 4,
                "custom_id": INPUT,
                "style": 1,
                "placeholder": "provider/id",
                "required": true,
                "max_length": MODEL_INPUT_MAX,
            },
        }],
    }})
}

/// The modal response for entering a model directly for this session.
pub(crate) fn modal(target: &Target, lang: Language) -> Value {
    input_modal(
        &format!("{SUBMIT}{}", target.binding()),
        &name(target, lang),
        lang,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lead() -> Target {
        Target {
            key: LEAD.into(),
            handle: "abcd1234".into(),
            session_id: "conversation-1".into(),
            model: "openai-codex/gpt-5:high".into(),
        }
    }

    #[test]
    fn every_session_is_selectable_across_pages() {
        let all: Vec<_> = std::iter::once(lead())
            .chain((1..52).map(|n| Target {
                key: format!("test-lane-{n}"),
                handle: format!("{n:016x}"),
                model: "anthropic/claude".into(),
                session_id: format!("conversation-{n}"),
            }))
            .collect();
        let navigation: [&[&str]; 3] = [
            &["ops:model:page:1"],
            &["ops:model:page:0", "ops:model:page:2"],
            &["ops:model:page:1"],
        ];

        for (page, (sessions, expected_links)) in all.chunks(25).zip(navigation).enumerate() {
            let data = targets(&all, page, Language::English);
            let menu = &data["components"][0]["components"][0];
            let options = menu["options"].as_array().unwrap();
            let values: Vec<_> = options
                .iter()
                .map(|o| o["value"].as_str().unwrap())
                .collect();
            let bindings: Vec<_> = sessions.iter().map(Target::binding).collect();
            assert_eq!(values, bindings);
            let links: Vec<_> = data["components"][1]["components"]
                .as_array()
                .unwrap()
                .iter()
                .map(|b| b["custom_id"].as_str().unwrap())
                .collect();
            assert_eq!(links.as_slice(), expected_links);
        }
    }

    #[test]
    fn an_empty_target_list_has_localized_status_and_no_select() {
        for (lang, expected) in [
            (Language::Korean, "실행 중인 세션이 없어요."),
            (Language::English, "No sessions are running."),
        ] {
            let data = targets(&[], 0, lang);
            assert_eq!(data["content"], expected);
            assert_eq!(data["components"], json!([]));
            assert_eq!(data["allowed_mentions"], json!({"parse": []}));
            assert!(data.get("type").is_none() && data.get("flags").is_none());
        }
    }

    #[test]
    fn suggestions_keep_exact_unique_selectors_within_discord_limits() {
        let fits = format!("p/{}", "a".repeat(98));
        let suggestions = vec![
            "ollama/qwen:14b".into(),
            fits.clone(),
            "ollama/qwen:14b".into(),
            "p/id:high".into(),
            "p/*".into(),
            "alias".into(),
            "p/with space".into(),
            format!("{fits}x"),
            format!("p/{}", "마".repeat(90)),
        ];

        let data = choices(&lead(), &suggestions, &[], Language::English);
        let menu = &data["components"][0]["components"][0];
        let values: Vec<_> = menu["options"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| o["value"].as_str().unwrap())
            .collect();
        assert_eq!(values, ["ollama/qwen:14b", fits.as_str(), "p/id:high"]);
    }

    #[test]
    fn capped_suggestions_disclose_only_hidden_eligible_choices() {
        let mut inputs: Vec<_> = (0..PICKER_MAX).map(|i| format!("p/model{i}")).collect();
        inputs.extend(["p/model0".to_owned(), "p/*".to_owned()]);
        for (lang, hint) in [
            (Language::English, "Only the first 25"),
            (Language::Korean, "처음 25개만"),
        ] {
            let exact = choices(&lead(), &inputs, &[], lang);
            assert!(!exact["content"].as_str().unwrap().contains(hint));
            inputs.push("p/another".into());
            let more = choices(&lead(), &inputs, &[], lang);
            assert!(more["content"].as_str().unwrap().contains(hint));
            assert_eq!(more["components"][0], exact["components"][0]);
            inputs.pop();
        }
    }

    #[test]
    fn no_suggestions_still_show_the_current_model_and_direct_entry() {
        let mut target = lead();
        for (lang, model, current, direct) in [
            (Language::Korean, "", "현재 모델 · 알 수 없음", "직접 입력"),
            (
                Language::English,
                "openai-codex/gpt-5:high",
                "Current model · openai-codex/gpt-5:high",
                "Enter model",
            ),
        ] {
            target.model = model.into();
            let data = choices(&target, &[], &[], lang);
            assert!(data["content"].as_str().unwrap().contains(current));
            let rows = data["components"].as_array().unwrap();
            assert_eq!(rows.len(), 1);
            let button = &rows[0]["components"][0];
            assert_eq!(button["type"], 2);
            assert_eq!(button["custom_id"], format!("{TYPE}{}", target.binding()));
            assert_eq!(button["label"], direct);
        }
    }

    #[test]
    fn manual_entry_requires_a_model_and_keeps_modal_text_within_limits() {
        let mut target = lead();
        target.key = "🛠".repeat(100);

        let response = modal(&target, Language::English);
        let label = &response["data"]["components"][0];
        assert!(utf16_len(label["description"].as_str().unwrap()) <= 100);
        assert_eq!(label["component"]["required"], true);
        assert_eq!(label["component"]["max_length"], 256);
    }
}
