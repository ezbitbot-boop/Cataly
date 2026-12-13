//! Native Discord answers for forms with several fields and `ask` dialogs with several questions
//! (DISC-OUT req. 63, 72): a select menu per choice field, a modal with text inputs (five at most
//! per modal) for text fields, and a Submit button. When one message cannot hold them all (five
//! component rows), each field gets its own message and the last one carries Submit. The owner
//! never types JSON; the hub checks number ranges, text lengths and required fields on submit.

use std::sync::Arc;

use serde_json::{Map, Value, json};

use super::super::form::{Field, FieldKind, Limits};
use super::super::types::Press;
use super::typed::{self, Words};
use super::{Card, Kind, State, neutral};
use crate::host::Runtime;
use crate::host::dialogs::Question;
use crate::relay::discord::intake::Intake;
use crate::sys::secrets;

/// A select holds at most 25 options; a message at most 5 rows; a modal at most 5 inputs.
const OPTIONS_MAX: usize = 25;
const ROWS_MAX: usize = 5;
const INPUTS_MAX: usize = 5;
const LABEL_MAX: usize = 45;
const TEXT_MAX: usize = 4000;

/// One thing the owner answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Item {
    Choice {
        label: String,
        options: Vec<String>,
        multi: bool,
        required: bool,
        default: Vec<usize>,
        /// The option OMP marks recommended (an `ask` question only).
        recommended: Option<usize>,
    },
    Text {
        label: String,
        required: bool,
        limits: Limits,
        default: String,
    },
}

/// The owner's answer to one item so far.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Val {
    Unset,
    Picks(Vec<usize>),
    Text(String),
}

fn cut(text: &str, max: usize) -> String {
    text.chars().take(max).collect()
}

/// The items of a form's editable fields; `None` if a field cannot use a Discord control.
pub(super) fn of_fields(fields: &[Field]) -> Option<Vec<Item>> {
    fields
        .iter()
        .map(|f| {
            let label = if f.label.is_empty() {
                f.name.clone()
            } else {
                f.label.clone()
            };
            match f.kind {
                FieldKind::One | FieldKind::Many => {
                    let multi = f.kind == FieldKind::Many;
                    let default: Vec<usize> = f
                        .choices
                        .iter()
                        .enumerate()
                        .filter(|(_, c)| c.selected)
                        .map(|(i, _)| i)
                        .collect();
                    if !(1..=OPTIONS_MAX).contains(&f.choices.len())
                        || f.choices.iter().any(|c| c.label.is_empty())
                        || !multi && default.len() > 1
                    {
                        return None;
                    }
                    Some(Item::Choice {
                        label,
                        options: f.choices.iter().map(|c| c.label.clone()).collect(),
                        multi,
                        required: f.required,
                        default,
                        recommended: None,
                    })
                }
                FieldKind::Text | FieldKind::Hidden => {
                    let max = f.limits.max_len.unwrap_or(TEXT_MAX);
                    if !(1..=TEXT_MAX).contains(&max)
                        || f.limits.min_len.is_some_and(|min| min > max)
                        || f.value.chars().count() > max
                    {
                        return None;
                    }
                    Some(Item::Text {
                        label,
                        required: f.required,
                        limits: f.limits.clone(),
                        default: f.value.clone(),
                    })
                }
            }
        })
        .collect()
}

/// The items of an `ask` dialog: a choice per question with options, text otherwise. A question
/// without a recommended choice must be answered.
pub(super) fn of_questions(questions: &[Question]) -> Option<Vec<Item>> {
    questions
        .iter()
        .map(|q| {
            if q.options.is_empty() {
                return Some(Item::Text {
                    label: q.text.clone(),
                    required: true,
                    limits: Limits::default(),
                    default: String::new(),
                });
            }
            (q.options.len() <= OPTIONS_MAX).then(|| Item::Choice {
                label: q.text.clone(),
                options: q.options.clone(),
                multi: q.multi,
                required: q.recommended.is_none(),
                default: q.recommended.into_iter().collect(),
                recommended: q.recommended,
            })
        })
        .collect()
}

pub(super) fn draft(items: &[Item]) -> Vec<Val> {
    items
        .iter()
        .map(|i| match i {
            Item::Choice { default, .. } if !default.is_empty() => Val::Picks(default.clone()),
            Item::Text { default, .. } if !default.is_empty() => Val::Text(default.clone()),
            _ => Val::Unset,
        })
        .collect()
}

pub(super) fn label(i: &Item) -> &str {
    match i {
        Item::Choice { label, .. } | Item::Text { label, .. } => label,
    }
}

fn select(stamp: &str, n: usize, item: &Item, mark: &str) -> Value {
    let Item::Choice {
        label,
        options,
        multi,
        default,
        recommended,
        ..
    } = item
    else {
        return Value::Null;
    };
    let opts: Vec<Value> = options
        .iter()
        .enumerate()
        .map(|(i, o)| {
            let shown = secrets::mask(o);
            let shown = if Some(i) == *recommended {
                super::marked(&shown, mark, 100)
            } else {
                cut(&shown, 100)
            };
            json!({ "label": shown, "value": i.to_string(), "default": default.contains(&i) })
        })
        .collect();
    json!({ "type": 1, "components": [{
        "type": 3, "custom_id": format!("cy:{stamp}:s:{n}"), "placeholder": cut(&secrets::mask(label), 150),
        "min_values": i32::from(!*multi), "max_values": if *multi { options.len() } else { 1 },
        "options": opts }] })
}

fn button(custom_id: &str, label: &str, style: u8) -> Value {
    json!({ "type": 2, "style": style, "label": cut(label, 80), "custom_id": custom_id })
}

fn list(ids: &[usize]) -> String {
    ids.iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("-")
}

/// The components of each message: one message when it fits, else one per item (the last also
/// carries Submit). `None` when even one item per message cannot be shown. `mark` follows the
/// option OMP recommends.
pub(super) fn layout(stamp: &str, items: &[Item], mark: &str) -> Option<Vec<Value>> {
    let choices: Vec<usize> = items
        .iter()
        .enumerate()
        .filter(|(_, i)| matches!(i, Item::Choice { .. }))
        .map(|(n, _)| n)
        .collect();
    let texts: Vec<usize> = items
        .iter()
        .enumerate()
        .filter(|(_, i)| matches!(i, Item::Text { .. }))
        .map(|(n, _)| n)
        .collect();
    let groups: Vec<&[usize]> = texts.chunks(INPUTS_MAX).collect();
    let submit = button(&format!("cy:{stamp}:go"), "Submit", 3);
    if choices.len() < ROWS_MAX && groups.len() < ROWS_MAX {
        let mut rows: Vec<Value> = choices
            .iter()
            .filter_map(|n| Some(select(stamp, *n, items.get(*n)?, mark)))
            .collect();
        let mut buttons: Vec<Value> = groups
            .iter()
            .enumerate()
            .map(|(g, ids)| {
                let name = if groups.len() == 1 {
                    "Fill in".to_string()
                } else {
                    format!("Fill in, part {}", g + 1)
                };
                button(&format!("cy:{stamp}:m:{}", list(ids)), &name, 1)
            })
            .collect();
        buttons.push(submit);
        rows.push(json!({ "type": 1, "components": buttons }));
        return Some(vec![Value::Array(rows)]);
    }
    let last = items.len().checked_sub(1)?;
    let messages = items
        .iter()
        .enumerate()
        .map(|(n, item)| {
            let mut rows = match item {
                Item::Choice { .. } => vec![select(stamp, n, item, mark)],
                Item::Text { .. } => {
                    vec![json!({ "type": 1, "components": [button(&format!("cy:{stamp}:m:{n}"), "Answer", 1)] })]
                }
            };
            if n == last {
                rows.push(json!({ "type": 1, "components": [submit.clone()] }));
            }
            Value::Array(rows)
        })
        .collect();
    Some(messages)
}

/// The modal for the text items in `ids`, filled with the answers so far.
fn modal(stamp: &str, items: &[Item], ids: &[usize], draft: &[Val], words: &Words) -> Value {
    let rows: Vec<Value> = ids
        .iter()
        .filter_map(|n| {
            let Some(Item::Text {
                label,
                required,
                limits,
                ..
            }) = items.get(*n)
            else {
                return None;
            };
            let mut input = Map::new();
            input.insert("type".into(), json!(4));
            input.insert("custom_id".into(), json!(format!("i{n}")));
            input.insert("label".into(), json!(cut(&secrets::mask(label), LABEL_MAX)));
            input.insert("style".into(), json!(if limits.long { 2 } else { 1 }));
            input.insert("required".into(), json!(*required));
            input.insert(
                "max_length".into(),
                json!(limits.max_len.unwrap_or(TEXT_MAX)),
            );
            if let Some(min) = limits.min_len {
                input.insert("min_length".into(), json!(min));
            }
            if limits.number {
                input.insert("placeholder".into(), json!(cut(&words.range(limits), 100)));
            }
            if let Some(Val::Text(t)) = draft.get(*n) {
                input.insert("value".into(), json!(t));
            }
            Some(json!({ "type": 1, "components": [input] }))
        })
        .collect();
    json!({ "type": 9, "data": { "custom_id": format!("cy:{stamp}:f:{}", list(ids)), "title": "Answer for Cataly", "components": rows } })
}

/// Checks each item and the required ones (DISC-OUT req. 72); every problem is named.
fn problems(items: &[Item], draft: &[Val], words: &Words) -> Vec<String> {
    let mut out = Vec::new();
    for (item, val) in items.iter().zip(draft) {
        let name = neutral(label(item));
        match (item, val) {
            (
                Item::Choice { required: true, .. } | Item::Text { required: true, .. },
                Val::Unset,
            ) => {
                out.push(words.required(&name));
            }
            (Item::Choice { required: true, .. }, Val::Picks(p)) if p.is_empty() => {
                out.push(words.required(&name));
            }
            (
                Item::Text {
                    required, limits, ..
                },
                Val::Text(t),
            ) => {
                if *required && t.trim().is_empty() {
                    out.push(words.required(&name));
                } else if let Err(e) = words.check(&name, limits, t) {
                    out.push(e);
                }
            }
            _ => {}
        }
    }
    out
}

/// The answer OMP takes for a draft, or the problems to show the owner in `words`' language.
pub(super) fn answer(
    kind: &Kind,
    items: &[Item],
    draft: &[Val],
    words: &Words,
) -> Result<Value, Vec<String>> {
    let problems = problems(items, draft, words);
    if !problems.is_empty() {
        return Err(problems);
    }
    match kind {
        Kind::Fields { fields, hidden } => {
            let mut data: Map<String, Value> = hidden.clone();
            for ((f, item), val) in fields.iter().zip(items).zip(draft) {
                let value = match (item, val) {
                    (Item::Choice { multi, .. }, Val::Picks(p)) => {
                        let picked: Vec<Value> = p
                            .iter()
                            .filter_map(|i| f.choices.get(*i))
                            .map(|c| json!(c.value))
                            .collect();
                        if *multi {
                            Value::Array(picked)
                        } else if let Some(one) = picked.into_iter().next() {
                            one
                        } else {
                            continue;
                        }
                    }
                    (Item::Choice { multi: true, .. }, _) => json!([]),
                    // An unselected single choice is left out, as OMP does; `null` is refused.
                    (Item::Choice { .. }, _) => continue,
                    (Item::Text { .. }, Val::Text(t)) => json!(t),
                    (Item::Text { .. }, _) => json!(""),
                };
                data.insert(f.name.clone(), value);
            }
            Ok(json!({ "data": data }))
        }
        Kind::Asks { questions } => {
            let answers: Vec<Value> = questions
                .iter()
                .zip(draft)
                .map(|(q, val)| match val {
                    Val::Picks(p) => {
                        let labels: Vec<&String> =
                            p.iter().filter_map(|i| q.options.get(*i)).collect();
                        json!({ "id": q.id, "selectedOptions": labels })
                    }
                    Val::Text(t) => json!({ "id": q.id, "selectedOptions": [], "customInput": t }),
                    Val::Unset => json!({ "id": q.id, "selectedOptions": [] }),
                })
                .collect();
            Ok(json!({ "answers": answers }))
        }
        _ => Err(vec!["this question has no fields".into()]),
    }
}

fn ids(text: &str) -> Vec<usize> {
    text.split('-').filter_map(|n| n.parse().ok()).collect()
}

impl<T: Runtime> Intake<T> {
    /// Submit must never see an unconfirmed selection or part of a modal submission.
    async fn change_draft(&self, dialog: &str, press: &Press, changes: Vec<(usize, Val)>) {
        let Some(card) = self.cards.take(dialog) else {
            return;
        };
        self.acknowledge_answer(&card, press, Some(changes)).await;
    }

    /// A select, a modal button, a modal submit or Submit on a card with fields. The owner check
    /// and the card lookup are done by the caller.
    pub(super) async fn panel_press(self: Arc<Self>, card: Card, action: &str, press: Press) {
        let words = typed::words(self.language);
        let Some(items) = card.items.clone() else {
            return self.refuse(&press, words.not_part).await;
        };
        if let Some(n) = action
            .strip_prefix("s:")
            .and_then(|n| n.parse::<usize>().ok())
        {
            let picks: Option<Vec<usize>> = press.values.iter().map(|v| v.parse().ok()).collect();
            let fits = matches!(items.get(n), Some(Item::Choice { options, .. }) if picks.as_ref().is_some_and(|p| p.iter().all(|i| *i < options.len())));
            if !fits {
                return;
            }
            let changes = vec![(n, Val::Picks(picks.unwrap_or_default()))];
            return self.change_draft(&card.dialog, &press, changes).await;
        }
        if let Some(list) = action.strip_prefix("m:") {
            let wanted = ids(list);
            if wanted.is_empty()
                || wanted
                    .iter()
                    .any(|n| !matches!(items.get(*n), Some(Item::Text { .. })))
            {
                return self.refuse(&press, words.not_part).await;
            }
            let draft = self.cards.draft(&card.dialog);
            self.reply(&press, modal(&card.stamp, &items, &wanted, &draft, &words))
                .await;
            return;
        }
        if let Some(list) = action.strip_prefix("f:") {
            let wanted = ids(list);
            let mut errors = Vec::new();
            let mut changes = Vec::new();
            for n in &wanted {
                let Some(Item::Text { label, limits, .. }) = items.get(*n) else {
                    continue;
                };
                let given = press
                    .inputs
                    .iter()
                    .find(|(id, _)| *id == format!("i{n}"))
                    .map_or_default(|(_, v)| v.clone());
                match words.check(&neutral(label), limits, &given) {
                    Ok(()) => changes.push((
                        *n,
                        if given.is_empty() {
                            Val::Unset
                        } else {
                            Val::Text(given)
                        },
                    )),
                    Err(e) => errors.push(e),
                }
            }
            if errors.is_empty() {
                self.change_draft(&card.dialog, &press, changes).await;
            } else {
                self.refuse(&press, &words.not_taken(&errors)).await;
            }
            return;
        }
        if action != "go" {
            return self.refuse(&press, words.not_part).await;
        }
        let Some(card) = self.cards.take(&card.dialog) else {
            return;
        };
        match answer(&card.kind, &items, &card.draft, &words) {
            Err(problems) => {
                self.cards.reopen(&card.dialog);
                self.refuse(&press, &words.not_submitted(&problems)).await;
            }
            Ok(value) => {
                if !self.acknowledge_answer(&card, &press, None).await {
                    return;
                }
                let done = format!("{}\n\nAnswered by Master.", card.body);
                self.submit_value(card, value, done).await;
            }
        }
    }
}

impl super::Cards {
    pub(super) fn set(&self, dialog: &str, n: usize, val: Val) {
        let mut inner = self.lock();
        if let Some(slot) = inner
            .open
            .get_mut(dialog)
            .filter(|c| c.state == State::Open)
            .and_then(|c| c.draft.get_mut(n))
        {
            *slot = val;
        }
    }

    pub(super) fn draft(&self, dialog: &str) -> Vec<Val> {
        self.lock()
            .open
            .get(dialog)
            .map_or_default(|c| c.draft.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::form::Choice;
    use super::*;
    use crate::config::Language;
    use crate::host::dialogs::{Dialog, DialogKind, answer_frame};

    fn numbered_options(count: usize) -> String {
        use std::fmt::Write as _;
        let mut html = String::new();
        for n in 1..=count {
            write!(html, "<option>{n}</option>").unwrap();
        }
        html
    }

    #[test]
    fn fields_without_valid_discord_controls_stay_local() {
        let options = numbered_options(26);
        for control in [
            r#"<select name="pick"><option disabled>Unavailable</option></select>"#.into(),
            r#"<select name="pick" multiple><option disabled selected>Unavailable</option></select>"#.into(),
            format!(r#"<select name="pick">{options}</select>"#),
            r#"<select name="pick"><option value="x"></option></select>"#.into(),
            r#"<select name="pick"><option selected>A</option><option selected>B</option></select>"#.into(),
            r#"<input name="note" maxlength="0">"#.into(),
            r#"<textarea name="note" minlength="3" maxlength="2"></textarea>"#.into(),
            r#"<input name="note" minlength="4001">"#.into(),
            r#"<input name="note" maxlength="4001">"#.into(),
            r#"<input name="note" maxlength="1" value="ab">"#.into(),
            format!(r#"<textarea name="note">{}</textarea>"#, "a".repeat(TEXT_MAX + 1)),
        ] {
            let html = format!(r#"<form>{control}<input name="other"></form>"#);
            let form = super::super::super::form::read(&html).unwrap();
            assert!(of_fields(&form.fields).is_none(), "{control}");
        }
    }

    #[test]
    fn panel_control_boundaries_keep_choices_defaults_and_text_limits() {
        let options = numbered_options(OPTIONS_MAX);
        let html = format!(
            r#"<form><select name="one"><option disabled>Unavailable</option><option selected>A</option></select><select name="many" multiple>{options}</select><input name="short" minlength="0" maxlength="1" value="x"><textarea name="long" minlength="4000" maxlength="4000">{}</textarea></form>"#,
            "a".repeat(TEXT_MAX)
        );
        let form = super::super::super::form::read(&html).unwrap();
        let items = of_fields(&form.fields).unwrap();
        let pages = layout("s", &items, "").unwrap();
        let rows = pages[0].as_array().unwrap();
        let one = &rows[0]["components"][0];
        assert_eq!(one["min_values"], 1);
        assert_eq!(one["max_values"], 1);
        assert_eq!(
            one["options"],
            json!([{"label": "A", "value": "0", "default": true}])
        );
        let many = &rows[1]["components"][0];
        assert_eq!(many["min_values"], 0);
        assert_eq!(many["max_values"], OPTIONS_MAX);
        assert_eq!(many["options"].as_array().unwrap().len(), OPTIONS_MAX);
        let words = typed::words(Language::English);
        let modal = modal("s", &items, &[2, 3], &draft(&items), &words);
        let short = &modal["data"]["components"][0]["components"][0];
        assert_eq!(short["min_length"], 0);
        assert_eq!(short["max_length"], 1);
        assert_eq!(short["value"], "x");
        let long = &modal["data"]["components"][1]["components"][0];
        assert_eq!(long["min_length"], TEXT_MAX);
        assert_eq!(long["max_length"], TEXT_MAX);
        assert_eq!(long["value"], "a".repeat(TEXT_MAX));
    }

    #[test]
    fn an_unselected_optional_choice_is_left_out_and_the_answer_is_accepted() {
        let fields = vec![
            Field {
                name: "env".into(),
                label: "Env".into(),
                kind: FieldKind::One,
                choices: ["dev", "prod"]
                    .map(|v| Choice {
                        value: v.into(),
                        label: v.into(),
                        selected: false,
                    })
                    .to_vec(),
                value: String::new(),
                required: false,
                limits: Limits::default(),
            },
            Field {
                name: "note".into(),
                label: "Note".into(),
                kind: FieldKind::Text,
                choices: Vec::new(),
                value: String::new(),
                required: false,
                limits: Limits::default(),
            },
        ];
        let items = of_fields(&fields).unwrap();
        let kind = Kind::Fields {
            fields,
            hidden: Map::new(),
        };
        let words = typed::words(Language::English);
        for env in [Val::Unset, Val::Picks(Vec::new())] {
            let draft = [env, Val::Text("hi".into())];
            let answer = answer(&kind, &items, &draft, &words).unwrap();
            assert_eq!(answer, json!({ "data": { "note": "hi" } }));
            let dialog = Dialog {
                id: "d1".into(),
                title: None,
                message: None,
                kind: DialogKind::Form,
                options: None,
                secret: false,
                questions: None,
                html: None,
            };
            assert!(answer_frame(&dialog, &answer).is_some(), "{answer}");
        }
    }

    #[test]
    fn panel_labels_mask_secrets_without_changing_values() {
        let token = format!("ghp_{}", "a".repeat(36));
        let prefix = "x".repeat(70);
        let mut items = [
            Item::Choice {
                label: format!("Pick {token}"),
                options: vec![format!("{prefix} {token}")],
                multi: false,
                required: true,
                default: vec![0],
                recommended: None,
            },
            Item::Text {
                label: format!("Note for this: {token}"),
                required: false,
                limits: Limits::default(),
                default: token.clone(),
            },
        ];
        for recommendation in [None, Some(0)] {
            let Item::Choice { recommended, .. } = &mut items[0] else {
                unreachable!()
            };
            *recommended = recommendation;
            let menu = select("s", 0, &items[0], " (recommended)");
            let menu = &menu["components"][0];
            let mark = if recommendation.is_some() {
                " (recommended)"
            } else {
                ""
            };
            assert_eq!(menu["placeholder"], "Pick [masked]");
            assert_eq!(
                menu["options"][0]["label"],
                format!("{prefix} [masked]{mark}")
            );
            assert_eq!(menu["options"][0]["value"], "0");
        }
        let words = typed::words(Language::English);
        let modal = modal("s", &items, &[1], &draft(&items), &words);
        let input = &modal["data"]["components"][0]["components"][0];
        assert_eq!(input["label"], "Note for this: [masked]");
        assert_eq!(input["value"], token);
        assert_eq!(input["custom_id"], "i1");
    }
}
