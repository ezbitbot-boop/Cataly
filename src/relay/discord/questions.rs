//! Questions and approvals on Discord (DISC-OUT-15 to 18, 20; DESIGN 12.2 A17, A18, C11). An open
//! question goes to the lead's room or the asking work session's own thread: a placeholder first,
//! then edited into the question, with one button per choice when the Gateway takes buttons.
//! The owner answers by pressing a button or by replying; anyone else gets an ephemeral refusal. Whichever answer comes
//! first wins: a local answer closes the Discord question, and a press after that is refused. A
//! single recommended choice is submitted explicitly if the owner configured a quiet time;
//! its timer ends when the card is removed or intake stops. Tool approvals are posted only
//! when the owner turned remote approvals on, as a reply to the request that started the run, and
//! deny on any doubt.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use serde_json::{Value, json};

use super::form::{Field, FieldKind, Form};
use super::intake::{Intake, NAME};
use super::types::Press;
use super::{Rest, Snowflake, nonce, rooms};
use crate::config::Language;
use crate::host::dialogs::DialogKind;
use crate::host::dialogs::Question;
use crate::host::{Control, Dialog, DialogOpening, Runtime};
use crate::lanes::LaneDialog;
use crate::log;
use crate::relay::Inbound;
use crate::relay::text::DISCORD_LIMIT;
use crate::store::relay::{QueueRow, RelayWrite};
use crate::sys::secrets;

mod approval;
mod models;
mod panel;
mod proof;
mod restart;
mod typed;
mod work;
/// The longest excerpt of a waiting dialog in its local notice.
const NOTICE_DETAIL: usize = 300;
/// The question summary may be at most this long (DISC-OUT req. 63).
const SUMMARY_MAX: usize = 1500;
/// Buttons at most: 5 rows of 5 (DISC-OUT req. 67).
const BUTTONS_MAX: usize = 25;
const LABEL_MAX: usize = 80;

/// The suffix after the option OMP marks recommended, in the owner's language.
fn recommended_mark(language: Language) -> &'static str {
    match language {
        Language::Korean => " (추천)",
        Language::English => " (recommended)",
    }
}

/// `label` followed by `mark`, the label cut so the whole stays within `max` characters; the mark
/// is never cut.
fn marked(label: &str, mark: &str, max: usize) -> String {
    let room = max.saturating_sub(mark.chars().count());
    let mut out: String = label.chars().take(room).collect();
    out.push_str(mark);
    out
}

/// Finishing edits are best effort within this budget (DISC-OUT req. 75).
const EDIT_BUDGET: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, PartialEq, Eq)]
enum Kind {
    /// The `ask` tool with one question.
    Ask {
        question: String,
        multi: bool,
    },
    /// An HTML form with one editable field: its name, the values behind the choices, the hidden
    /// fields returned unchanged, and whether it takes free text or several choices.
    Form {
        field: String,
        values: Vec<String>,
        hidden: serde_json::Map<String, Value>,
        free: bool,
        multi: bool,
        limits: super::form::Limits,
    },
    /// An HTML form with several editable fields: select menus, a modal for text and Submit
    /// (`panel`); hidden fields are returned unchanged.
    Fields {
        fields: Vec<Field>,
        hidden: serde_json::Map<String, Value>,
    },
    /// The `ask` tool with several questions, answered like a form with several fields.
    Asks {
        questions: Vec<Question>,
    },
    Select,
    Confirm,
    Text,
    Approval,
    Proof {
        key: String,
        id: String,
    },
    /// The offer of a fresh conversation after a refused or filtered run of Cataly's chat
    /// (`restart`); `offer` names it.
    Restart {
        offer: String,
    },
}

impl Kind {
    fn buttons_only(&self) -> bool {
        matches!(
            self,
            Self::Approval | Self::Proof { .. } | Self::Restart { .. }
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Open,
    /// An answer is being acknowledged or submitted; other presses are ignored.
    Taking,
}

#[derive(Debug, Clone)]
struct Card {
    dialog: String,
    channel: Snowflake,
    message: Snowflake,
    kind: Kind,
    choices: Vec<String>,
    body: String,
    stamp: String,
    state: State,
    /// The fields of a `Fields` or `Asks` card and the owner's answers so far.
    items: Option<Vec<panel::Item>>,
    draft: Vec<panel::Val>,
    /// Further messages of a card that one message cannot hold.
    extra: Vec<Snowflake>,
    /// Proofs have their own identity. Every OMP card binds to one opening.
    target: Option<Target>,
}

impl Card {
    /// Reserve this card and, for a typed part, record it in the same operation.
    fn take(&mut self, part: Option<(usize, panel::Val)>) -> Option<Self> {
        if self.state != State::Open {
            return None;
        }
        if let Some((index, value)) = part {
            *self.draft.get_mut(index)? = value;
        }
        self.state = State::Taking;
        Some(self.clone())
    }
}

#[derive(Debug, Clone)]
enum Target {
    Lead(DialogOpening),
    Lane(LaneDialog),
}

/// Registry keys are separate from the IDs OMP accepts. Different children can ask the same
/// question under the same ID, even before an earlier press has been acknowledged.
struct Pending {
    key: String,
    dialog: Dialog,
    target: Target,
}

impl Pending {
    fn lane_key(&self) -> Option<&str> {
        match &self.target {
            Target::Lead(_) => None,
            Target::Lane(lane) => Some(&lane.key),
        }
    }
}

/// The open cards of this run.
#[derive(Default)]
pub(crate) struct Cards(Mutex<Inner>);

struct Timer {
    task: tokio::task::JoinHandle<()>,
    /// Set only when the quiet time expired while a press owned the card.
    resume: Option<tokio::sync::oneshot::Sender<()>>,
}

#[derive(Default)]
struct Inner {
    open: HashMap<String, Card>,
    timers: HashMap<String, Timer>,
    /// Dialogs answered locally only (not convertible, no route, or a failed post).
    skipped: HashSet<String>,
    /// Cursor for a proof's interrupted publication search, never a button target.
    proof_search: HashMap<String, Snowflake>,
}

impl Inner {
    fn remove(&mut self, dialog: &str) -> Option<Card> {
        if let Some(timer) = self.timers.remove(dialog) {
            timer.task.abort();
        }
        self.open.remove(dialog)
    }

    fn reopen(&mut self, dialog: &str) {
        if let Some(card) = self.open.get_mut(dialog) {
            card.state = State::Open;
            if let Some(resume) = self.timers.get_mut(dialog).and_then(|t| t.resume.take()) {
                let _ = resume.send(());
            }
        }
    }
}

/// Cancels card timers even when the intake future itself is dropped.
pub(super) struct RunningCards<'a>(&'a Cards);

impl Drop for RunningCards<'_> {
    fn drop(&mut self) {
        let mut inner = self.0.lock();
        for (_, timer) in inner.timers.drain() {
            timer.task.abort();
        }
        inner.open.clear();
        inner.proof_search.clear();
    }
}

impl Cards {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn running(&self) -> RunningCards<'_> {
        RunningCards(self)
    }

    fn timer(&self, dialog: &str, task: tokio::task::JoinHandle<()>) {
        let mut inner = self.lock();
        // An answer may remove the card while its messages are still being posted.
        if !inner.open.contains_key(dialog) {
            task.abort();
            return;
        }
        let timer = Timer { task, resume: None };
        if let Some(old) = inner.timers.insert(dialog.to_string(), timer) {
            old.task.abort();
        }
    }

    /// At the deadline a press has priority. Closing the card cancels this task; reopening it
    /// starts another full quiet interval, giving the owner time to retry the failed press.
    async fn take_recommended(
        &self,
        dialog: &str,
        message: Snowflake,
        quiet: Duration,
    ) -> Option<Card> {
        loop {
            let reopened = {
                let mut inner = self.lock();
                let card = inner
                    .open
                    .get_mut(dialog)
                    .filter(|c| c.message == message)?;
                if let Some(taken) = card.take(None) {
                    return Some(taken);
                }
                let (resume, reopened) = tokio::sync::oneshot::channel();
                inner.timers.get_mut(dialog)?.resume = Some(resume);
                reopened
            };
            reopened.await.ok()?;
            tokio::time::sleep(quiet).await;
        }
    }

    /// Moves a card from open to taking; `None` when it is gone or already being answered.
    fn take(&self, dialog: &str, message: Snowflake) -> Option<Card> {
        self.lock()
            .open
            .get_mut(dialog)
            .filter(|card| card.message == message)?
            .take(None)
    }

    fn reopen(&self, dialog: &str) {
        self.lock().reopen(dialog);
    }

    fn remove(&self, dialog: &str) -> Option<Card> {
        self.lock().remove(dialog)
    }

    /// An in-flight press owns its card until it submits or releases the reservation.
    fn remove_open(&self, dialog: &str, message: Snowflake) -> Option<Card> {
        let mut inner = self.lock();
        let card = inner.open.get(dialog)?;
        if card.message != message || card.state != State::Open {
            return None;
        }
        inner.remove(dialog)
    }

    /// Forgets local-only dialogs that are no longer open, so the set holds only open dialogs.
    fn keep_skipped(&self, live: &HashSet<&str>) {
        self.lock().skipped.retain(|d| live.contains(d.as_str()));
    }

    fn by_message(&self, message: Snowflake) -> Option<Card> {
        self.lock()
            .open
            .values()
            .find(|c| c.message == message || c.extra.contains(&message))
            .cloned()
    }
}

/// Masks credentials before escaping could hide their shape, then prevents mentions, code spans
/// and Markdown (OPC-86, DISC-OUT req. 63). Only displayed text goes through this, not answer values.
pub(crate) fn neutral(text: &str) -> String {
    let text = secrets::mask(text);
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\\' | '*' | '_' | '~' | '`' | '|' | '>' | '#' | '[' | ']' | '(' | ')' => {
                out.push('\\');
                out.push(c);
            }
            '@' => out.push_str("@\u{200b}"),
            _ => out.push(c),
        }
    }
    out
}

fn work_head(language: Language, key: &str) -> String {
    match language {
        Language::Korean => format!("작업 세션 `{key}`의 질문"),
        Language::English => format!("Question from work session `{key}`"),
    }
}

/// The card for a dialog, or `None` when it stays local (DISC-OUT req. 59-64). `approvals` is the
/// owner's language when remote approvals are on; an approval card is written in it. `language`
/// is the owner's language for the recommended option's mark.
fn card_of(
    dialog: &Dialog,
    language: Language,
    approvals: Option<Language>,
    lane: Option<&str>,
) -> Option<(Kind, String, Vec<String>, Option<usize>)> {
    let work = lane.map(|key| work_head(language, key));
    let head = |lead: &str| format!("**{}**", work.as_deref().unwrap_or(lead));
    let lines = |lead: &str| {
        let mut text = head(lead);
        for part in [&dialog.title, &dialog.message].into_iter().flatten() {
            text.push('\n');
            text.push_str(&neutral(part));
        }
        text
    };
    let words = typed::words(language);
    match dialog.kind {
        DialogKind::Ask => {
            let [q] = dialog.questions.as_deref()? else {
                return asks_card(
                    dialog.questions.as_deref()?,
                    language,
                    head(words.asks_head),
                );
            };
            if (lane.is_none() && q.options.is_empty()) || q.options.len() > BUTTONS_MAX {
                return None;
            }
            let text = format!("{}\n{}", head(words.ask_head), neutral(&q.text));
            Some((
                Kind::Ask {
                    question: q.id.clone(),
                    multi: q.multi,
                },
                text,
                q.options.clone(),
                q.recommended.filter(|_| !q.multi),
            ))
        }
        DialogKind::Form => {
            let form = super::form::read(dialog.html.as_deref()?).ok()?;
            fields_card(&form, head(words.ask_head))
        }
        DialogKind::Select => {
            let options = dialog.options.clone()?;
            (!options.is_empty() && options.len() <= BUTTONS_MAX)
                .then(|| (Kind::Select, lines(words.select_head), options, None))
        }
        DialogKind::Confirm => Some((
            Kind::Confirm,
            lines(words.confirm_head),
            vec!["Yes".into(), "No".into()],
            None,
        )),
        DialogKind::Input | DialogKind::Editor if lane.is_some() && !dialog.secret => {
            Some((Kind::Text, lines(words.ask_head), Vec::new(), None))
        }
        DialogKind::Approval if !dialog.secret => {
            let language = approvals?;
            let (text, buttons) = match lane {
                Some(key) if dialog.asks_eval() => approval::lane_card(dialog, language, key),
                Some(_) => return None,
                None => approval::card(dialog, language),
            };
            Some((Kind::Approval, text, buttons, None))
        }
        _ => None,
    }
}

/// The notice for a dialog that waits on the machine: what it is, why it is not here, and the
/// command that answers it there.
fn local_notice(dialog: &Dialog, remote_approvals: bool, lane: Option<&str>) -> String {
    let approval = dialog.kind == DialogKind::Approval;
    let what = if approval {
        "a permission request from Cataly"
    } else {
        "a question from Cataly"
    };
    let why = if dialog.secret {
        "it asks for a secret"
    } else if approval && !remote_approvals {
        "remote approvals are off"
    } else {
        "it cannot be answered here"
    };
    let mut raw = String::new();
    if !dialog.secret {
        let mut parts: Vec<&str> = [&dialog.title, &dialog.message]
            .into_iter()
            .flatten()
            .map(String::as_str)
            .collect();
        if let Some(questions) = &dialog.questions {
            parts.extend(questions.iter().map(|q| q.text.as_str()));
        }
        raw = parts.join(" ");
        // Never expose unparsed HTML or hidden values from a refused form.
        if raw.is_empty()
            && let Some(html) = &dialog.html
            && let Ok(form) = super::form::read(html)
        {
            raw = form.text;
        }
    }
    // Mask the full detail before a cut can hide a credential's shape.
    let raw = neutral(&raw);
    let mut detail: String = raw.chars().take(NOTICE_DETAIL).collect();
    if detail.len() < raw.len() {
        detail.push('…');
    }
    let mut text = match lane {
        Some(key) => format!("**Waiting on the machine:** work session `{key}`"),
        None => format!("**Waiting on the machine:** {what}"),
    };
    if !detail.is_empty() {
        let _ = write!(text, ": {detail}");
    }
    let _ = write!(text, " ({why}). Answer it there: ");
    let id = &dialog.id;
    let plain_id = !id.is_empty()
        && id.len() <= 200
        && !id.starts_with('-')
        && secrets::mask(id) == id.as_str()
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | ':'));
    if let Some(key) = lane {
        if plain_id {
            let _ = write!(text, "`cataly status work {key} --dialog {id}`");
            if dialog.kind != DialogKind::Unsupported {
                let _ = write!(text, "; `cataly work answer {key} {id} '<JSON answer>'`.");
            }
        } else {
            let _ = write!(
                text,
                "`cataly status work {key}` shows its ID; `cataly work answer {key} <dialog-id> '<JSON answer>'`."
            );
        }
    } else if !plain_id {
        text.push_str("`cataly chat status` shows its ID, `cataly chat answer` answers it.");
    } else if approval {
        let has = |o: &str| dialog.options.iter().flatten().any(|x| x == o);
        let approve = if has("Approve Once") {
            "Approve Once"
        } else {
            "Approve"
        };
        let _ = write!(
            text,
            "`cataly chat answer {id} '{{\"value\":\"{approve}\"}}'` or `cataly chat answer {id} '{{\"value\":\"Deny\"}}'`."
        );
    } else {
        let _ = write!(
            text,
            "`cataly chat answer {id} '<answer as JSON>'`; `cataly chat status` shows what it asks."
        );
    }
    text
}

/// A form's editable fields (DISC-OUT req. 63): a single field gets a plain question, otherwise
/// the form's text and each field's name, label, kind, requiredness, choices and default.
/// `form::read` refuses a form without an editable field, so there is at least one.
fn fields_card(
    form: &Form,
    mut text: String,
) -> Option<(Kind, String, Vec<String>, Option<usize>)> {
    let editable = form.editable();
    let mut hidden = serde_json::Map::new();
    for field in &form.fields {
        if field.kind == FieldKind::Hidden {
            hidden.insert(field.name.clone(), Value::String(field.value.clone()));
        }
    }
    let _ = write!(text, "\n{}", neutral(&form.text));
    if let [field] = editable[..] {
        if !field.label.is_empty() && !form.text.contains(&field.label) {
            text.push('\n');
            text.push_str(&neutral(&field.label));
        }
        return field_card(field, hidden, text);
    }
    let fields: Vec<Field> = editable.into_iter().cloned().collect();
    for f in &fields {
        let kind = match f.kind {
            FieldKind::One => "one choice",
            FieldKind::Many => "a list of choices",
            FieldKind::Text | FieldKind::Hidden => "text",
        };
        let need = if f.required { "required" } else { "optional" };
        let _ = write!(text, "\n- {}", neutral(&f.name));
        if !f.label.is_empty() && f.label != f.name {
            let _ = write!(text, " ({})", neutral(&f.label));
        }
        let _ = write!(text, ": {kind}, {need}");
        if !f.choices.is_empty() {
            let list: Vec<String> = f
                .choices
                .iter()
                .map(|c| format!("{} = {}", neutral(&c.value), neutral(&c.label)))
                .collect();
            let _ = write!(text, "; choices: {}", list.join(", "));
        }
        match default_of(f) {
            Value::String(s) if !s.is_empty() => {
                let _ = write!(text, "; default: {}", neutral(&s));
            }
            Value::Array(a) if !a.is_empty() => {
                let values: Vec<String> = a.iter().filter_map(Value::as_str).map(neutral).collect();
                let _ = write!(text, "; default: {}", values.join(", "));
            }
            _ => {}
        }
    }
    Some((Kind::Fields { fields, hidden }, text, Vec::new(), None))
}

/// A single field uses buttons or a nonempty typed reply, not a panel/modal.
fn field_card(
    field: &Field,
    hidden: serde_json::Map<String, Value>,
    text: String,
) -> Option<(Kind, String, Vec<String>, Option<usize>)> {
    match field.kind {
        FieldKind::One | FieldKind::Many if field.choices.is_empty() => return None,
        FieldKind::Text
            if field.limits.max_len == Some(0)
                || field.limits.min_len.is_some_and(|min| {
                    min > field
                        .limits
                        .max_len
                        .unwrap_or(DISCORD_LIMIT)
                        .min(DISCORD_LIMIT)
                }) =>
        {
            return None;
        }
        _ => {}
    }
    let selected: Vec<usize> = field
        .choices
        .iter()
        .enumerate()
        .filter(|(_, c)| c.selected)
        .map(|(i, _)| i)
        .collect();
    let multi = field.kind == FieldKind::Many;
    Some((
        Kind::Form {
            field: field.name.clone(),
            values: field.choices.iter().map(|c| c.value.clone()).collect(),
            hidden,
            free: field.kind == FieldKind::Text,
            multi,
            limits: field.limits.clone(),
        },
        text,
        field.choices.iter().map(|c| c.label.clone()).collect(),
        match selected.as_slice() {
            [one] if !multi => Some(*one),
            _ => None,
        },
    ))
}

/// A field's default as OMP takes it: the selected value of a choice, the selected values of a list,
/// or the initial text (DISC-OUT req. 62).
fn default_of(f: &Field) -> Value {
    let mut selected = f
        .choices
        .iter()
        .filter(|c| c.selected)
        .map(|c| Value::String(c.value.clone()));
    match f.kind {
        FieldKind::One => selected.next().unwrap_or(Value::Null),
        FieldKind::Many => Value::Array(selected.collect()),
        FieldKind::Text | FieldKind::Hidden => Value::String(f.value.clone()),
    }
}

/// The answer OMP takes for choice `index`.
fn answer_of(card: &Card, dialog: &Dialog, index: usize) -> Option<Value> {
    let label = card.choices.get(index)?;
    Some(match &card.kind {
        Kind::Ask { question, .. } => {
            json!({"answers": [{"id": question, "selectedOptions": [label]}]})
        }
        Kind::Fields { .. }
        | Kind::Asks { .. }
        | Kind::Proof { .. }
        | Kind::Restart { .. }
        | Kind::Text => return None,
        Kind::Form {
            field,
            values,
            hidden,
            multi,
            ..
        } => {
            let value = values.get(index)?;
            form_data(
                field,
                hidden,
                if *multi { json!([value]) } else { json!(value) },
            )
        }
        Kind::Select => json!({ "value": label }),
        Kind::Confirm => json!({ "confirmed": index == 0 }),
        Kind::Approval => {
            let has = |o: &str| dialog.options.iter().flatten().any(|x| x == o);
            let approve = if has("Approve Once") {
                "Approve Once"
            } else {
                "Approve"
            };
            json!({ "value": if index == 0 { approve } else { "Deny" } })
        }
    })
}

/// An `ask` dialog with several questions: each with its ID, choices and recommended choice.
fn asks_card(
    questions: &[Question],
    language: Language,
    mut text: String,
) -> Option<(Kind, String, Vec<String>, Option<usize>)> {
    if questions.is_empty() {
        return None;
    }
    for q in questions {
        let _ = write!(text, "\n- {}: {}", neutral(&q.id), neutral(&q.text));
        if !q.options.is_empty() {
            let list: Vec<String> = q.options.iter().map(|o| neutral(o)).collect();
            let many = if q.multi { "any of" } else { "one of" };
            let _ = write!(text, " ({many}: {})", list.join(", "));
        }
        if let Some(r) = q.recommended.and_then(|r| q.options.get(r)) {
            let _ = write!(
                text,
                "; default: {}{}",
                neutral(r),
                recommended_mark(language)
            );
        }
    }
    Some((
        Kind::Asks {
            questions: questions.to_vec(),
        },
        text,
        Vec::new(),
        None,
    ))
}

fn form_data(field: &str, hidden: &serde_json::Map<String, Value>, value: Value) -> Value {
    let mut data = hidden.clone();
    data.insert(field.to_string(), value);
    json!({ "data": data })
}

/// The index of a typed choice: an option number from 1, or a unique label in any ASCII case.
fn pick(choices: &[String], item: &str) -> Option<usize> {
    let item = item.trim();
    if let Ok(n) = item.parse::<usize>() {
        return (1..=choices.len()).contains(&n).then(|| n - 1);
    }
    let hits: Vec<usize> = choices
        .iter()
        .enumerate()
        .filter(|(_, c)| c.eq_ignore_ascii_case(item))
        .map(|(i, _)| i)
        .collect();
    match hits.as_slice() {
        [one] => Some(*one),
        _ => None,
    }
}

/// A typed answer (DISC-OUT req. 70, 72) to a card with one part: an option number, a unique
/// label, or for `ask` free text. A card with several parts takes [`typed::part_value`].
fn typed_answer(card: &Card, text: &str, words: &typed::Words) -> Result<Value, String> {
    let text = text.trim();
    if text.is_empty() || text.chars().count() > DISCORD_LIMIT {
        return Err(words.length.into());
    }
    let pick = |item: &str| pick(&card.choices, item);
    match &card.kind {
        Kind::Ask { question, multi } => {
            let items: Vec<&str> = if *multi {
                text.split(',').collect()
            } else {
                vec![text]
            };
            let picked: Option<Vec<&String>> = items
                .iter()
                .map(|i| pick(i).and_then(|n| card.choices.get(n)))
                .collect();
            Ok(match picked {
                Some(labels) => json!({"answers": [{"id": question, "selectedOptions": labels}]}),
                None => {
                    json!({"answers": [{"id": question, "selectedOptions": [], "customInput": text}]})
                }
            })
        }
        Kind::Fields { .. } | Kind::Asks { .. } => Err(words.which.into()),
        Kind::Form {
            field,
            values,
            hidden,
            free,
            multi,
            limits,
        } => {
            if *free {
                words.check(&neutral(field), limits, text)?;
                return Ok(form_data(field, hidden, json!(text)));
            }
            let items: Vec<&str> = if *multi {
                text.split(',').collect()
            } else {
                vec![text]
            };
            let picked: Option<Vec<&String>> = items
                .iter()
                .map(|i| pick(i).and_then(|n| values.get(n)))
                .collect();
            match picked {
                Some(v) if *multi => Ok(form_data(field, hidden, json!(v))),
                Some(v) => Ok(form_data(field, hidden, json!(v.first()))),
                None => Err(words.number(card.choices.len())),
            }
        }
        Kind::Select | Kind::Confirm => match pick(text) {
            Some(i) if card.kind == Kind::Select => Ok(json!({ "value": card.choices.get(i) })),
            Some(i) => Ok(json!({ "confirmed": i == 0 })),
            None => Err(words.number(card.choices.len())),
        },
        Kind::Text => Ok(json!({ "value": text })),
        Kind::Approval => Err("approvals are answered with the buttons".into()),
        Kind::Proof { .. } => Err("proof cards are answered with the buttons".into()),
        Kind::Restart { .. } => Err("a restart offer is taken with its button".into()),
    }
}

fn buttons(
    stamp: &str,
    choices: &[String],
    recommended: Option<usize>,
    approval: bool,
    mark: &str,
) -> Value {
    let row_of = |chunk: &[(usize, &String)]| {
        let components: Vec<Value> = chunk
            .iter()
            .map(|(i, label)| {
                let label = secrets::mask(label);
                let label = if !approval && Some(*i) == recommended {
                    marked(&label, mark, LABEL_MAX)
                } else if label.chars().count() > LABEL_MAX {
                    format!("Option {}", i + 1)
                } else {
                    label.into_owned()
                };
                let style = match (approval, *i) {
                    (true, 0) => 3,
                    (true, _) => 4,
                    (false, i) if Some(i) == recommended => 1,
                    _ => 2,
                };
                json!({"type": 2, "style": style, "label": label, "custom_id": format!("cy:{stamp}:{i}")})
            })
            .collect();
        json!({"type": 1, "components": components})
    };
    let indexed: Vec<(usize, &String)> = choices.iter().enumerate().collect();
    Value::Array(indexed.chunks(5).map(row_of).collect())
}

fn choice_lines(choices: &[String], recommended: Option<usize>, mark: &str) -> String {
    choices
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let tag = if Some(i) == recommended { mark } else { "" };
            format!("{}. {}{tag}", i + 1, neutral(c))
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Best-effort closing transport shared by dialogs and recorded questions.
async fn edit_closed(rest: &Rest, at: (Snowflake, Snowflake), content: &str) {
    let body = json!({ "content": content, "components": [] });
    match tokio::time::timeout(EDIT_BUDGET, rest.edit(at.0, at.1, body)).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => log::info("question not updated", &[("error", &e)]),
        Err(_) => log::info("question not updated within 3 s", &[]),
    }
}

impl<T: Runtime> Intake<T> {
    async fn edit_closing(&self, channel: Snowflake, message: Snowflake, content: &str) {
        edit_closed(&self.rest, (channel, message), content).await;
        self.mark_question(channel, message, false).await;
    }

    /// Records a posted question as open, or closes its record (DISC-OUT req. 76).
    async fn mark_question(&self, channel: Snowflake, message: Snowflake, open: bool) -> bool {
        let write = RelayWrite::Question {
            relay: NAME.into(),
            room: channel.to_string(),
            message: message.to_string(),
            open,
        };
        if let Err(e) = self.store.relay(write).await {
            let what = if open {
                "question not recorded"
            } else {
                "question record not closed"
            };
            log::warn(what, &[("error", &e)]);
            return false;
        }
        true
    }

    /// Questions left open by an earlier run are closed (DISC-OUT req. 76).
    pub(super) async fn close_left_open(&self) {
        let left = self
            .store
            .read(|r| r.open_questions(NAME))
            .await
            .unwrap_or_default();
        for (room, message) in left {
            if let (Some(c), Some(m)) = (Snowflake::parse(&room), Snowflake::parse(&message)) {
                self.edit_closing(
                    c,
                    m,
                    "Closed: Cataly restarted before this was answered here.",
                )
                .await;
            }
        }
        self.restore_proofs().await;
    }

    /// Keeps dialogs, restart offers and submitted proofs in step with their sessions.
    pub(super) async fn sync_cards(self: &Arc<Self>) {
        let mut pending = Vec::new();
        if let Some(snapshot) = self.lead.snapshot()
            && let Some(session) = &snapshot.session_id
        {
            for dialog in &snapshot.dialogs {
                let opening = DialogOpening::new(snapshot.view, session, dialog);
                pending.push(Pending {
                    key: format!("lead:{opening}"),
                    dialog: dialog.clone(),
                    target: Target::Lead(opening),
                });
            }
        }
        for (lane, dialog) in self.lanes.card_dialogs().await {
            if !dialog.asks_eval()
                && !lane
                    .thread
                    .is_some_and(|c| self.watches_command_room(c, true))
            {
                continue;
            }
            pending.push(Pending {
                key: lane.card_key(),
                dialog,
                target: Target::Lane(lane),
            });
        }
        let restart = self
            .lead
            .filter_cut()
            .filter(|_| self.can_offer_restart())
            .map(|cut| (format!("restart:{}", cut.id), cut));
        let live: HashSet<_> = pending
            .iter()
            .map(|p| p.key.as_str())
            .chain(restart.as_ref().map(|(key, _)| key.as_str()))
            .collect();
        self.cards.keep_skipped(&live);
        let gone: Vec<_> = {
            let inner = self.cards.lock();
            inner
                .open
                .values()
                .filter(|c| {
                    c.state == State::Open
                        && !matches!(c.kind, Kind::Proof { .. })
                        && (!live.contains(c.dialog.as_str())
                            || (matches!(c.kind, Kind::Restart { .. })
                                && !self.watches_restart(c.channel)))
                })
                .map(|c| (c.dialog.clone(), c.message))
                .collect()
        };
        for (dialog, message) in gone {
            if let Some(card) = self.cards.remove_open(&dialog, message) {
                self.close_superseded(&card).await;
            }
        }
        let known = |key: &str| {
            let inner = self.cards.lock();
            inner.open.contains_key(key) || inner.skipped.contains(key)
        };
        for question in pending {
            if !known(&question.key) {
                self.post_card(&question).await;
            }
        }
        self.sync_proofs().await;
        if let Some((dialog, cut)) = restart
            && !known(&dialog)
        {
            self.post_restart(cut, dialog).await;
        }
    }

    /// Read only the opening that produced the card, never a replacement under the same ID.
    fn live_dialog<V>(&self, target: &Target, read: impl FnOnce(&Dialog) -> V) -> Option<V> {
        match target {
            Target::Lead(opening) => opening.pending(self.lead.snapshot()?.as_ref()).map(read),
            Target::Lane(lane) => self.lanes.pending_dialog(lane, read),
        }
    }

    fn current_card(&self, card: &Card) -> bool {
        if let Kind::Restart { offer } = &card.kind {
            return self.current_restart(offer, card.channel);
        }
        card.target
            .as_ref()
            .is_none_or(|target| self.live_dialog(target, |_| ()).is_some())
    }

    fn choice(&self, card: &Card, index: usize) -> Option<Value> {
        self.live_dialog(card.target.as_ref()?, |d| answer_of(card, d, index))?
    }

    /// The runtime rechecks the selected opening under its session lock.
    async fn answer_live(&self, card: &Card, answer: &Value) -> Result<(), String> {
        match card.target.as_ref().ok_or("not a question")? {
            Target::Lead(opening) => self.lead.live()?.answer_at(opening, answer).await,
            Target::Lane(lane) => {
                if card.kind != Kind::Approval && !self.watches_command_room(card.channel, true) {
                    return Err("the work thread is no longer watched".into());
                }
                self.lanes.answer_card(lane, answer).await
            }
        }
    }

    /// An approval answers the request that started the run, and a question goes to that
    /// request's room (the thread it came from). A run no owner request started takes both to the
    /// room of the lane events that woke it ([`rooms::of_run`]); with none known, a question goes
    /// to the home channel and an approval nowhere.
    async fn route(&self, approval: bool) -> Option<(Snowflake, Option<Snowflake>)> {
        let open = self
            .store
            .read(|r| r.answers_open(NAME))
            .await
            .unwrap_or_default();
        let home = || self.settings().home().map(|c| (c, None));
        if let Some(h) = open.into_iter().rev().find(|h| h.answer == "waiting") {
            if !approval {
                // The room the answer goes to: the thread started from the request, if any.
                let room = match self.pipeline.core.answer_room(&h.room, &h.message).await {
                    Ok(Some(thread)) => thread,
                    Ok(None) | Err(_) => h.room.clone(),
                };
                return Snowflake::parse(&room).map(|c| (c, None)).or_else(home);
            }
            return Some((Snowflake::parse(&h.room)?, Snowflake::parse(&h.message)));
        }
        let run = rooms::of_run(&self.store).await.map(|c| (c, None));
        if approval { run } else { run.or_else(home) }
    }

    /// The question text with its choices and, for a recommended choice, when it is used.
    fn body(
        &self,
        head: &str,
        choices: &[String],
        recommended: Option<usize>,
        kind: &Kind,
    ) -> String {
        let mut body = if choices.is_empty() || kind.buttons_only() {
            // Owner decisions made with buttons do not offer a text answer.
            head.to_string()
        } else {
            format!(
                "{head}\n{}",
                choice_lines(choices, recommended, recommended_mark(self.language))
            )
        };
        let words = typed::words(self.language);
        match kind {
            Kind::Approval | Kind::Proof { .. } => {}
            Kind::Fields { .. } | Kind::Asks { .. } => {
                let _ = write!(body, "\n{}", words.panel_hint);
            }
            _ => {
                let _ = write!(body, "\n{}", words.hint);
            }
        }
        if let (Some(r), Some(after)) = (recommended, self.settings().form_default_after) {
            let _ = write!(body, "\n{}", words.default_line(after, r + 1));
        }
        body
    }

    /// Posts a card without controls: the approval reply or the question's placeholder.
    /// Returns its ID so the card can be registered before its controls are shown.
    async fn first_message(
        &self,
        pending: &Pending,
        channel: Snowflake,
        reply_to: Option<Snowflake>,
        body: &str,
        stamp: &str,
    ) -> Option<Snowflake> {
        let approval = pending.dialog.kind == DialogKind::Approval;
        let posted = if approval {
            let mut create = json!({
                "content": body,
                "nonce": nonce(&format!("approval:{}:{}:{stamp}", self.bot, pending.key), 0),
            });
            if let Some(source) = reply_to {
                super::put(
                    &mut create,
                    "message_reference",
                    json!({"message_id": source.to_string(),
                "channel_id": channel.to_string(), "fail_if_not_exists": true}),
                );
            }
            self.rest.create(channel, create).await
        } else {
            // A placeholder first, so the question's ID is known before any answer (DISC-OUT req. 66).
            let placeholder = json!({
                "content": pending.lane_key().map_or_else(
                    || typed::words(self.language).follows.to_string(),
                    |key| work_head(self.language, key),
                ),
                // Dialog IDs may repeat across sessions; the random stamp keeps each question its own.
                "nonce": nonce(&format!("question:{}:{}:{stamp}", self.bot, pending.key), 0),
            });
            self.rest.create(channel, placeholder).await
        };
        match posted {
            Ok(v) => v
                .get("id")
                .and_then(Value::as_str)
                .and_then(Snowflake::parse),
            Err(e) => {
                log::warn("question not posted; it stays local", &[("error", &e)]);
                None
            }
        }
    }

    /// Button IDs: random per question; for approvals derived from bot, message and request IDs
    /// (DISC-OUT req. 81).
    fn stamp(&self, approval: bool, reply_to: Option<Snowflake>, dialog: &str) -> String {
        if approval {
            let seed = format!(
                "{}:{}:{dialog}",
                self.bot,
                reply_to.map_or(0, Snowflake::seq)
            );
            nonce(&seed, 0).chars().take(16).collect()
        } else {
            crate::host::random_hex(6)
        }
    }

    /// Registers the message before exposing any answers. A press can arrive before the edit
    /// response, so the card must already be open when Discord applies the edit.
    async fn publish_card(&self, card: Card, components: Option<Value>) -> bool {
        let channel = card.channel;
        let message = card.message;
        let registered = self.mark_question(channel, message, true).await;
        let restart = matches!(card.kind, Kind::Restart { .. });
        // Even a commands-only offer must be recoverable at startup. A new turn may have
        // withdrawn it while Discord created the placeholder or the store recorded its ID.
        if restart && (!registered || !self.can_offer_restart() || !self.current_card(&card)) {
            self.close_superseded(&card).await;
            return false;
        }
        let dialog = card.dialog.clone();
        let edit = json!({
            "content": card.body,
            "components": components.unwrap_or(Value::Array(Vec::new())),
        });
        self.cards.lock().open.insert(dialog.clone(), card);
        let Err(e) = self.rest.edit(channel, message, edit).await else {
            return true;
        };
        log::warn("question not shown", &[("error", &e)]);
        if restart {
            // The edit may have reached Discord and the owner may already be answering it.
            if self.cards.remove_open(&dialog, message).is_none() {
                return true;
            }
        } else {
            self.cards.remove(&dialog);
        }
        self.edit_closing(
            channel,
            message,
            "Closed: this question could not be shown here.",
        )
        .await;
        false
    }

    /// A question left local without a notice would block the run with nothing said in chat.
    /// Never put a work-session prompt or its recovery command in the lead's room.
    async fn stay_local(&self, pending: &Pending) {
        if !self.cards.lock().skipped.insert(pending.key.clone()) {
            return;
        }
        let room = match &pending.target {
            Target::Lane(lane) => lane.thread.map(|thread| (thread, None)),
            Target::Lead(_) => self
                .route(true)
                .await
                .or_else(|| self.settings().home().map(|c| (c, None))),
        };
        let Some((channel, reply_to)) = room else {
            return;
        };
        let mut create = json!({
            "content": local_notice(&pending.dialog, self.settings().remote_approvals, pending.lane_key()),
            "nonce": nonce(&format!("local:{}:{}", self.bot, pending.key), 0),
        });
        if let Some(source) = reply_to {
            super::put(
                &mut create,
                "message_reference",
                json!({"message_id": source.to_string(),
                "channel_id": channel.to_string(), "fail_if_not_exists": false}),
            );
        }
        if let Err(e) = self.rest.create(channel, create).await {
            log::warn("local dialog notice not posted", &[("error", &e)]);
        }
    }

    /// Fail closed for the lead's remote approvals only. A lane's eval approval stays for
    /// `cataly work answer`; no failure here may answer it or an unrelated lead dialog.
    async fn cannot_post(&self, pending: &Pending, why: &str) {
        if pending.dialog.kind == DialogKind::Approval {
            if let Target::Lead(opening) = &pending.target {
                self.deny(opening, why).await;
            }
        } else if matches!(pending.target, Target::Lane(_)) {
            return self.stay_local(pending).await;
        }
        self.cards.lock().skipped.insert(pending.key.clone());
    }

    /// A work question has exactly one destination. Only an eval approval can use the home
    /// channel when a lane has no thread.
    async fn card_route(&self, pending: &Pending) -> Option<(Snowflake, Option<Snowflake>)> {
        let approval = pending.dialog.kind == DialogKind::Approval;
        match &pending.target {
            Target::Lane(lane) => {
                let channel = match lane.thread {
                    Some(thread) => thread,
                    None if approval => self.settings().home()?,
                    None => return None,
                };
                Some((channel, None))
            }
            Target::Lead(_) => self.route(approval).await,
        }
    }

    /// Posts one dialog, or marks it local only.
    async fn post_card(self: &Arc<Self>, pending: &Pending) {
        let lang = self.language;
        let approvals = self.settings().remote_approvals.then_some(lang);
        if matches!(pending.target, Target::Lane(_))
            && pending.dialog.asks_eval()
            && approvals.is_none()
        {
            self.cards.lock().skipped.insert(pending.key.clone());
            return;
        }
        if self.live_dialog(&pending.target, |_| ()).is_none() {
            return;
        }
        let Some((kind, head, choices, recommended)) =
            card_of(&pending.dialog, lang, approvals, pending.lane_key())
        else {
            return self.stay_local(pending).await;
        };
        let mark = recommended_mark(lang);
        let approval = kind == Kind::Approval;
        if approval && !self.buttons {
            return self
                .cannot_post(pending, "no Gateway approval buttons")
                .await;
        }
        let Some((channel, reply_to)) = self.card_route(pending).await else {
            return self
                .cannot_post(pending, "no Discord request started this run")
                .await;
        };
        let body = self.body(&head, &choices, recommended, &kind);
        if body.chars().count() > SUMMARY_MAX || body.encode_utf16().count() > DISCORD_LIMIT {
            if approval {
                return self
                    .cannot_post(pending, "the request is too long to show")
                    .await;
            }
            return self.stay_local(pending).await;
        }
        let panel = matches!(kind, Kind::Fields { .. } | Kind::Asks { .. });
        let multi = matches!(
            kind,
            Kind::Ask { multi: true, .. }
                | Kind::Form { multi: true, .. }
                | Kind::Form { free: true, .. }
                | Kind::Text
        ) || panel;
        let stamp = self.stamp(approval, reply_to, &pending.key);
        let items = match &kind {
            Kind::Fields { fields, .. } => panel::of_fields(fields),
            Kind::Asks { questions } => panel::of_questions(questions),
            _ => None,
        };
        let layout = |i: &[panel::Item]| panel::layout(&stamp, i, mark);
        let mut pages = items.as_deref().and_then(layout).unwrap_or_default();
        if panel && (!self.buttons || pages.is_empty()) {
            // Without components such a question cannot be answered on Discord; it stays local.
            return self.stay_local(pending).await;
        }
        let components = if panel {
            Some(pages.remove(0))
        } else {
            (self.buttons && !multi && choices.len() <= BUTTONS_MAX)
                .then(|| buttons(&stamp, &choices, recommended, approval, mark))
        };
        let message = self
            .first_message(pending, channel, reply_to, &body, &stamp)
            .await;
        let Some(message) = message else {
            return self
                .cannot_post(pending, "the question could not be posted")
                .await;
        };
        let card = Card {
            dialog: pending.key.clone(),
            channel,
            message,
            kind,
            choices,
            body,
            stamp: stamp.clone(),
            state: State::Open,
            draft: items.as_deref().map_or_default(panel::draft),
            items,
            extra: Vec::new(),
            target: Some(pending.target.clone()),
        };
        if !self.publish_card(card, components).await {
            return self
                .cannot_post(pending, "the question could not be shown")
                .await;
        }
        self.post_parts(pending, channel, message, &stamp, pages)
            .await;
        if let Some(index) = recommended {
            self.arm_recommended(&pending.key, message, index);
        }
    }

    /// Posts the second and later messages of a card too large for one, each with its rows.
    async fn post_parts(
        &self,
        pending: &Pending,
        channel: Snowflake,
        message: Snowflake,
        stamp: &str,
        pages: Vec<Value>,
    ) {
        let dialog = &pending.key;
        for (n, rows) in pages.into_iter().enumerate() {
            let seed = format!("question:{}:{dialog}:{stamp}:{}", self.bot, n + 1);
            let part = typed::words(self.language).part(n + 2);
            let part = json!({"content": part,
                "nonce": nonce(&seed, 0), "components": rows});
            let id = match self.rest.create(channel, part).await {
                Ok(v) => v
                    .get("id")
                    .and_then(Value::as_str)
                    .and_then(Snowflake::parse),
                Err(e) => {
                    log::warn("question part not posted", &[("error", &e)]);
                    None
                }
            };
            let Some(id) = id else {
                // Missing pages would shift the part numbers used by typed replies.
                if let Some(card) = self.cards.take(dialog, message) {
                    self.cards.remove(dialog);
                    self.close(&card, "Closed: a question part could not be shown here.")
                        .await;
                    self.stay_local(pending).await;
                }
                return;
            };
            if let Some(card) = self.cards.lock().open.get_mut(dialog) {
                card.extra.push(id);
                continue;
            }
            edit_closed(&self.rest, (channel, id), "Closed.").await;
            return;
        }
    }

    async fn deny(&self, opening: &DialogOpening, why: &str) {
        log::warn("remote approval denied", &[("reason", &why)]);
        let result = match self.lead.live() {
            Ok(session) => session.answer_at(opening, &json!({"value": "Deny"})).await,
            Err(e) => Err(e),
        };
        if let Err(e) = result {
            log::warn("approval not denied", &[("error", &e)]);
        }
    }

    /// Starts a posted card's recommended-answer timer when the owner set `form_default_after`;
    /// it ends with the card or with intake.
    fn arm_recommended(self: &Arc<Self>, dialog: &str, message: Snowflake, index: usize) {
        let Some(quiet) = self.settings().form_default_after else {
            return;
        };
        let me = Arc::clone(self);
        let id = dialog.to_string();
        let timer =
            crate::sys::spawn(
                async move { me.recommended_after(&id, message, index, quiet).await },
            );
        self.cards.timer(dialog, timer);
    }

    /// The single recommended choice after the quiet time the owner set, submitted explicitly
    /// (DESIGN 12.2 C11).
    async fn recommended_after(
        &self,
        dialog: &str,
        message: Snowflake,
        index: usize,
        quiet: Duration,
    ) {
        tokio::time::sleep(quiet).await;
        let Some(card) = self.cards.take_recommended(dialog, message, quiet).await else {
            return;
        };
        let enabled = {
            let active = self.jobs.ctx().config.borrow();
            active.discord.owners() == self.owners
                && active.discord.form_default_after == Some(quiet)
        };
        let Some(answer) = self.choice(&card, index).filter(|_| enabled) else {
            self.cards.reopen(dialog);
            return;
        };
        let label = card.choices.get(index).cloned().unwrap_or_default();
        let status = match self.answer_live(&card, &answer).await {
            Ok(()) => typed::words(self.language).default_used(quiet, &neutral(&label)),
            Err(e) => format!("Closed: {}", neutral(&e)),
        };
        {
            let mut inner = self.cards.lock();
            // This timer is finishing: detach it rather than aborting its closing edit.
            inner.timers.remove(dialog);
            inner.open.remove(dialog);
        }
        self.edit_closing(
            card.channel,
            card.message,
            &format!("{}\n\n{status}", card.body),
        )
        .await;
    }

    /// A press on the ops panel, or a choice in one of its selects: the owner's is answered by the
    /// panel, anyone else's refused. The watched-channel button and picker also refuse a press from
    /// outside `[discord] guild`.
    async fn ops_press(&self, press: &Press) {
        let (lang, guild) = {
            let config = self.jobs.ctx().config.borrow();
            (config.hub.language, config.discord.guild)
        };
        let watch = matches!(
            press.custom_id.as_str(),
            crate::jobs::ops::render::WATCH | crate::jobs::ops::render::WATCHED
        );
        if watch && (guild.is_none() || press.guild != guild) {
            return self
                .refuse(press, crate::jobs::ops::watch_refusal(lang))
                .await;
        }
        if !press.by_owner(self.application, &self.owners) {
            let refusal = if watch {
                crate::jobs::ops::watch_refusal(lang)
            } else {
                crate::jobs::ops::refusal(lang)
            };
            return self.refuse(press, refusal).await;
        }
        if press.custom_id == models::OPEN
            || press.custom_id.starts_with("ops:model:")
            || press.custom_id.starts_with(models::DESK)
        {
            return self.model_press(press, lang).await;
        }
        if press
            .custom_id
            .starts_with(crate::jobs::ops::render::work::STOP)
            || press
                .custom_id
                .starts_with(crate::jobs::ops::render::work::LIST)
        {
            return self.work_press(press, lang).await;
        }
        let body = if press.custom_id == crate::jobs::ops::render::WATCHED {
            self.jobs.watch_channels(&press.values).await
        } else {
            self.jobs
                .ops_press(&press.custom_id, &press.values, press.channel)
                .await
        };
        self.reply(press, body).await;
    }

    async fn refuse(&self, press: &Press, text: &str) {
        let body = json!({"type": 4, "data": {"content": text, "flags": 64}});
        self.reply(press, body).await;
    }

    async fn reply(&self, press: &Press, body: Value) {
        if let Err(e) = self.rest.callback(press, body).await {
            log::info("interaction not answered", &[("error", &e)]);
        }
    }

    /// A button press (DISC-OUT req. 69, 82): the owner's press on an open card answers it; anyone
    /// else's gets an ephemeral refusal; presses while one is being taken are ignored. Presses on
    /// the ops panel go to the panel.
    pub(super) async fn press(self: Arc<Self>, press: Press) {
        if press.custom_id.starts_with("ops:") {
            return self.ops_press(&press).await;
        }
        let words = typed::words(self.language);
        let Some(card) = self.cards.by_message(press.message) else {
            return self.refuse(&press, words.closed).await;
        };
        if !press.by_owner(self.application, &self.owners) || press.channel != card.channel {
            return self.refuse(&press, words.owner_only).await;
        }
        if !self.current_card(&card) {
            return self.refuse(&press, words.closed).await;
        }
        let Some(action) = press
            .custom_id
            .strip_prefix(&format!("cy:{}:", card.stamp))
            .map(str::to_string)
        else {
            return self.refuse(&press, words.not_part).await;
        };
        if matches!(card.kind, Kind::Restart { .. }) && (!self.buttons || action != "0") {
            return self.refuse(&press, words.not_part).await;
        }
        let Some(index) = action
            .parse::<usize>()
            .ok()
            .filter(|i| *i < card.choices.len())
        else {
            return self.panel_press(card, &action, press).await;
        };
        let Some(card) = self.cards.take(&card.dialog, card.message) else {
            return;
        };
        if !self.acknowledge_answer(&card, &press, None).await {
            return;
        }
        if let Kind::Proof { key, id } = &card.kind {
            return self.submit_proof(&card, key, id, index == 0, &press).await;
        }
        if let Kind::Restart { offer } = &card.kind {
            return self.take_restart(&card, offer, &press).await;
        }
        let label = card.choices.get(index).cloned().unwrap_or_default();
        let done = if card.kind == Kind::Approval {
            let [approved, denied] = approval::words(self.language).answered;
            format!(
                "{}\n\n{}",
                card.body,
                if index == 0 { approved } else { denied }
            )
        } else {
            format!("{}\n\nAnswered by Master: {}", card.body, neutral(&label))
        };
        self.submit(card, index, done).await;
    }

    /// A deferred update leaves the buttons usable even if Discord took it but its answer was
    /// lost. Only the closing edit after submission removes them.
    async fn acknowledge_answer(
        &self,
        card: &Card,
        press: &Press,
        changes: Option<Vec<(usize, panel::Val)>>,
    ) -> bool {
        let result = self.rest.callback(press, json!({"type": 6})).await;
        let current_card = self.current_card(card);
        // A delayed answer must not outlive the intake or grant a former owner permission.
        let authorized = {
            let active = self.jobs.ctx().config.borrow();
            active.discord.owners() == self.owners
                && (card.kind != Kind::Approval || active.discord.remote_approvals)
        };
        {
            let mut inner = self.cards.lock();
            let Some(current) = inner.open.get_mut(&card.dialog) else {
                return false;
            };
            if current.message != card.message || current.state != State::Taking {
                return false;
            }
            if result.is_ok() && authorized && current_card {
                // Commit an entire draft edit while we still hold the reservation. A final
                // answer instead keeps it until submission closes the card.
                if let Some(changes) = changes {
                    for (index, value) in changes {
                        if let Some(slot) = current.draft.get_mut(index) {
                            *slot = value;
                        }
                    }
                    inner.reopen(&card.dialog);
                }
                return true;
            }
            if current_card {
                inner.reopen(&card.dialog);
            } else {
                // Sync skips a reserved card. Its opening may have ended during the
                // callback, and there need not be another event to wake sync.
                inner.remove(&card.dialog);
            }
        }
        if !current_card {
            self.close_superseded(card).await;
            return false;
        }
        if let Err(error) = result {
            log::info("press not acknowledged", &[("error", &error)]);
            // A replay of an already acknowledged interaction says nothing about the first
            // press's outcome. Do not contradict its result.
            if authorized && error.code != Some(40060) {
                let seed = format!("unconfirmed:{}:{}", self.bot, press.id);
                self.question_notice(
                    card.channel,
                    Some(press.message),
                    typed::words(self.language).unconfirmed,
                    &seed,
                )
                .await;
            }
        }
        false
    }

    /// Submits choice `index` of a taken card and closes the card.
    async fn submit(&self, card: Card, index: usize, done: String) {
        if let Some(answer) = self.choice(&card, index) {
            self.submit_value(card, answer, done).await;
        } else {
            self.cards.remove(&card.dialog);
            let content = format!("{}\n\nClosed: the question was already answered", card.body);
            self.close(&card, &content).await;
        }
    }

    /// Submits an answer of a taken card and closes the card.
    async fn submit_value(&self, card: Card, answer: Value, done: String) {
        let outcome = if self.current_card(&card) {
            self.answer_live(&card, &answer).await
        } else {
            Err("the question was already answered".into())
        };
        self.cards.remove(&card.dialog);
        let content = match outcome {
            Ok(()) => done,
            Err(e) => format!("{}\n\nClosed: {}", card.body, neutral(&e)),
        };
        self.close(&card, &content).await;
    }

    async fn close_superseded(&self, card: &Card) {
        if matches!(card.kind, Kind::Restart { .. }) {
            return self.close(card, restart::withdrawn(self.language)).await;
        }
        let status = if card.kind == Kind::Approval {
            approval::words(self.language).run_ended
        } else {
            "Closed: answered elsewhere."
        };
        self.close(card, &format!("{}\n\n{status}", card.body))
            .await;
    }

    /// Edits a card's question into its final text and clears the components of its other parts.
    async fn close(&self, card: &Card, content: &str) {
        self.edit_closing(card.channel, card.message, content).await;
        for part in &card.extra {
            let body = json!({ "content": "Closed.", "components": [] });
            if let Err(e) =
                tokio::time::timeout(EDIT_BUDGET, self.rest.edit(card.channel, *part, body)).await
            {
                log::info("question part not updated within 3 s", &[("error", &e)]);
            }
        }
    }

    /// An owner message that answers an open question (DISC-OUT req. 70-73): a reply to the question
    /// (or to one part of it), or a plain message in its channel when exactly one question is open
    /// there. On a card with several parts it answers one part; the others stay open. A plain
    /// message that does not parse as an answer is not one: it goes to normal intake, uncorrected.
    pub(super) async fn answer_by_text(&self, row: &QueueRow, inbound: &Inbound) -> bool {
        let target = {
            let inner = self.cards.lock();
            let here: Vec<&Card> = inner
                .open
                .values()
                .filter(|c| !c.kind.buttons_only() && c.channel.to_string() == row.room)
                .collect();
            let to = inbound.reply_to.as_deref();
            let replied = here.iter().find_map(|c| {
                let to = to?;
                let parts = c.items.as_ref().map_or(0, Vec::len);
                if c.message.to_string() == to {
                    // A card split into one message per part starts with part 1.
                    let split = !c.extra.is_empty() && c.extra.len() + 1 == parts;
                    return Some((*c, split.then_some(0)));
                }
                let k = c.extra.iter().position(|m| m.to_string() == to)?;
                Some((*c, (c.extra.len() + 1 == parts).then_some(k + 1)))
            });
            match (replied, here.as_slice()) {
                (Some((c, part)), _) => Some(((*c).clone(), part, true)),
                (None, [one]) if inbound.plain && row.seq > one.message.seq() => {
                    Some(((*one).clone(), None, false))
                }
                _ => None,
            }
        };
        let Some((card, part, reply)) = target else {
            return false;
        };
        if !inbound.authenticated_owner
            || self.jobs.ctx().config.borrow().discord.owners() != self.owners
        {
            return false;
        }
        let words = typed::words(self.language);
        if card.items.is_some() {
            return self
                .answer_part(row, inbound, &card, part, reply, &words)
                .await;
        }
        let answer = match typed_answer(&card, &inbound.text, &words) {
            Ok(a) => a,
            Err(problem) => {
                if reply {
                    self.correct(&card, row, &words.retry(&problem)).await;
                }
                return reply;
            }
        };
        // A valid answer that lost to a press still belongs to this question, not the inbox.
        let Some(card) = self.cards.take(&card.dialog, card.message) else {
            self.correct(&card, row, words.busy).await;
            return true;
        };
        let done = format!("{}\n\n{}", card.body, words.answered);
        self.submit_value(card, answer, done).await;
        true
    }

    /// A typed answer to one part of a card with several questions or fields: the part replied to,
    /// or the only part still open. The card is submitted once every part has an answer that
    /// checks; otherwise the owner hears which part was taken. A plain message that names no part
    /// is not an answer.
    async fn answer_part(
        &self,
        row: &QueueRow,
        inbound: &Inbound,
        card: &Card,
        part: Option<usize>,
        reply: bool,
        words: &typed::Words,
    ) -> bool {
        let Some(n) = typed::part_of(card, part) else {
            if reply {
                self.correct(card, row, &words.retry(words.which)).await;
            }
            return reply;
        };
        let val = match typed::part_value(card, n, &inbound.text, words) {
            Ok(v) => v,
            Err(problem) => {
                if reply {
                    self.correct(card, row, &words.retry(&problem)).await;
                }
                return reply;
            }
        };
        // A select or modal ACK can change which field is the only one left to answer.
        let taken = self
            .cards
            .lock()
            .open
            .get_mut(&card.dialog)
            .filter(|current| current.message == card.message && current.draft == card.draft)
            .and_then(|current| current.take(Some((n, val))));
        let Some(card) = taken else {
            self.correct(card, row, words.busy).await;
            return true;
        };
        let items = card.items.as_deref().unwrap_or_default();
        if !card.draft.contains(&panel::Val::Unset)
            && let Ok(value) = panel::answer(&card.kind, items, &card.draft, words)
        {
            let done = format!("{}\n\n{}", card.body, words.answered);
            self.submit_value(card, value, done).await;
        } else {
            self.cards.reopen(&card.dialog);
            let name = items.get(n).map_or("", panel::label);
            self.correct(&card, row, &words.recorded(name)).await;
        }
        true
    }

    /// Replies to the owner's message about a typed answer (not taken, or one part taken).
    async fn correct(&self, card: &Card, row: &QueueRow, text: &str) {
        let seed = format!("correction:{}:{}", self.bot, row.message);
        self.question_notice(card.channel, Snowflake::parse(&row.message), text, &seed)
            .await;
    }

    async fn question_notice(
        &self,
        channel: Snowflake,
        message: Option<Snowflake>,
        text: &str,
        seed: &str,
    ) {
        if let crate::relay::PartOutcome::Rejected(e)
        | crate::relay::PartOutcome::Closed(e)
        | crate::relay::PartOutcome::Uncertain(e) = self
            .rest
            .reply_part(channel, message, text, &nonce(seed, 0), &[])
            .await
        {
            log::info("question notice not posted", &[("error", &e)]);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host::dialogs::dialog_of;

    fn typed_answer(card: &Card, text: &str) -> Result<Value, String> {
        super::typed_answer(card, text, &typed::words(Language::English))
    }

    /// Local-only dialogs are remembered while open and forgotten once gone.
    #[test]
    fn local_only_dialogs_are_forgotten_when_gone() {
        let cards = Cards::default();
        for n in 0..1000 {
            cards.lock().skipped.insert(format!("d{n}"));
            cards.keep_skipped(&HashSet::from([format!("d{n}").as_str()]));
        }
        assert_eq!(cards.lock().skipped.len(), 1);
        assert!(cards.lock().skipped.contains("d999"));
        cards.keep_skipped(&HashSet::new());
        assert!(cards.lock().skipped.is_empty());
    }

    /// A recommended timer retains the same cards as its intake and claims the card before
    /// producing the answer. The channel observes either that answer or cancellation of the task.
    fn recommended_timer(
        cards: &Arc<Cards>,
        quiet: Duration,
    ) -> tokio::sync::oneshot::Receiver<Option<Value>> {
        let dialog = ask(Some(1), false);
        let posted = card(&dialog);
        let message = posted.message;
        cards.lock().open.insert(dialog.id.clone(), posted);
        let old = Arc::clone(cards);
        let id = dialog.id.clone();
        let deadline = tokio::time::Instant::now() + quiet;
        let (sent, received) = tokio::sync::oneshot::channel();
        let timer = tokio::spawn(async move {
            tokio::time::sleep_until(deadline).await;
            let answer = old
                .take_recommended(&dialog.id, message, quiet)
                .await
                .and_then(|card| answer_of(&card, &dialog, 1));
            let _ = sent.send(answer);
        });
        cards.timer(&id, timer);
        received
    }

    #[tokio::test(start_paused = true)]
    async fn a_recommended_timer_waits_for_a_failed_press_then_a_full_quiet_interval() {
        let cards = Arc::new(Cards::default());
        let _running = cards.running();
        let quiet = Duration::from_secs(3);
        let mut answer = recommended_timer(&cards, quiet);
        cards.take("d1", Snowflake::parse("9").unwrap()).unwrap();
        // The press is still unconfirmed well past the deadline. Neither default nor give up.
        assert!(
            tokio::time::timeout(Duration::from_secs(7), &mut answer)
                .await
                .is_err()
        );
        cards.reopen("d1");
        assert!(
            tokio::time::timeout(Duration::from_secs(2), &mut answer)
                .await
                .is_err()
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), answer)
                .await
                .unwrap()
                .unwrap(),
            Some(json!({"answers": [{"id": "q1", "selectedOptions": ["Blue"]}]}))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn recommended_timers_stop_when_intake_ends() {
        let old = Arc::new(Cards::default());
        let retained = Arc::downgrade(&old);
        let running = old.running();
        let answer = recommended_timer(&old, Duration::from_secs(180));
        tokio::time::advance(Duration::from_secs(30)).await;

        // `serve` drops this guard on config reload, shutdown, failure or task cancellation.
        drop(running);
        drop(old);
        let current = Arc::new(Cards::default());
        let _running = current.running();
        let mut later = recommended_timer(&current, Duration::from_secs(3600));
        tokio::time::advance(Duration::from_secs(150)).await;
        let old_answer = answer.await;
        assert!(
            old_answer.is_err(),
            "the old intake's recommended timer must be cancelled, not answer at three minutes: {old_answer:?}"
        );
        assert!(retained.upgrade().is_none(), "the old intake is released");
        assert_eq!(
            later.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        );
        tokio::time::advance(Duration::from_secs(3450)).await;
        assert_eq!(
            later.await.unwrap(),
            Some(json!({"answers": [{"id": "q1", "selectedOptions": ["Blue"]}]})),
            "only the current intake's one-hour timer may answer"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn removing_a_card_cancels_its_recommended_timer() {
        let cards = Arc::new(Cards::default());
        let _running = cards.running();
        let answer = recommended_timer(&cards, Duration::from_secs(180));
        tokio::time::advance(Duration::from_secs(30)).await;
        cards.remove("d1");
        tokio::time::advance(Duration::from_secs(150)).await;
        assert!(answer.await.is_err(), "a removed card's timer must end");
        // A reused dialog ID can still get its own timer.
        let later = recommended_timer(&cards, Duration::from_secs(3600));
        tokio::time::advance(Duration::from_secs(3600)).await;
        assert!(later.await.unwrap().is_some());

        // A card can also disappear while its post is still awaiting Discord.
        let (sent, received) = tokio::sync::oneshot::channel();
        cards.timer(
            "gone",
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(180)).await;
                let _ = sent.send(());
            }),
        );
        assert!(
            received.await.is_err(),
            "do not attach a timer to a gone card"
        );
    }

    fn ask(recommended: Option<u64>, multi: bool) -> Dialog {
        let mut q = json!({"id": "q1", "question": "Pick @everyone `x`", "multi": multi,
            "options": [{"label": "Red"}, {"label": "Blue"}]});
        if let Some(r) = recommended {
            q["recommended"] = json!(r);
        }
        dialog_of(
            &json!({"type": "extension_ui_request", "id": "d1", "method": "ask", "questions": [q]}),
        )
        .unwrap()
    }

    fn card(dialog: &Dialog) -> Card {
        let (kind, body, choices, _) = card_of(dialog, Language::English, None, None).unwrap();
        let items = match &kind {
            Kind::Fields { fields, .. } => panel::of_fields(fields),
            Kind::Asks { questions } => panel::of_questions(questions),
            _ => None,
        };
        Card {
            dialog: dialog.id.clone(),
            channel: Snowflake::parse("7").unwrap(),
            message: Snowflake::parse("9").unwrap(),
            kind,
            choices,
            body,
            stamp: "s".into(),
            state: State::Open,
            draft: items.as_deref().map_or_default(panel::draft),
            items,
            extra: Vec::new(),
            target: None,
        }
    }

    #[test]
    fn question_secrets_are_masked_without_changing_answers() {
        let body_token = format!("ghp_{}", "a".repeat(36));
        let label_token = format!("ghp_{}", "b".repeat(36));
        let value = format!("ghp_{}", "c".repeat(36));
        let prefix = "x".repeat(50);
        let label = format!("{prefix} {label_token}");
        let html = format!(
            r#"<form><p>Use {body_token}?</p><label><input type="radio" name="color" value="{value}" checked> {label}</label><label><input type="radio" name="color" value="no"> No</label></form>"#
        );
        let dialog = dialog_of(&json!({"id": "f", "method": "form", "html": html})).unwrap();
        let card = card(&dialog);
        assert!(card.body.contains(r"Use \[masked\]?"), "{}", card.body);
        let choices = choice_lines(&card.choices, Some(0), " (recommended)");
        assert!(
            choices.contains(&format!(r"1. {prefix} \[masked\]")),
            "{choices}"
        );
        for recommended in [None, Some(0)] {
            let buttons = buttons("s", &card.choices, recommended, false, " (recommended)");
            let mark = if recommended.is_some() {
                " (recommended)"
            } else {
                ""
            };
            assert_eq!(
                buttons[0]["components"][0]["label"],
                format!("{prefix} [masked]{mark}")
            );
            assert_eq!(buttons[0]["components"][0]["custom_id"], "cy:s:0");
        }
        assert_eq!(card.choices[0], label);
        let expected = json!({"data": {"color": value}});
        assert_eq!(answer_of(&card, &dialog, 0).unwrap(), expected);
        assert_eq!(typed_answer(&card, "1").unwrap(), expected);
        assert_eq!(neutral("token: 3"), "token: 3");
    }

    #[test]
    fn omp_forms_become_questions() {
        let html = r#"<form><fieldset><legend>Pick a color</legend><label><input type="radio" name="color" value="r"> Red</label><label><input type="radio" name="color" value="b" checked> Blue</label></fieldset><input type="hidden" name="k" value="v"></form>"#;
        let d = dialog_of(&json!({"id": "f", "method": "form", "html": html})).unwrap();
        let c = card(&d);
        assert_eq!(c.choices, vec!["Red", "Blue"]);
        assert_eq!(
            card_of(&d, Language::English, None, None).unwrap().3,
            Some(1)
        );
        assert_eq!(
            answer_of(&c, &d, 1).unwrap(),
            json!({"data": {"color": "b", "k": "v"}})
        );
        assert_eq!(
            typed_answer(&c, "red").unwrap(),
            json!({"data": {"color": "r", "k": "v"}})
        );
        assert!(typed_answer(&c, "green").is_err());
    }

    #[test]
    fn single_field_forms_require_a_possible_remote_answer() {
        for field in [
            r#"<select name="color"><option disabled>Red</option></select>"#,
            r#"<select name="color" multiple><option disabled selected>Red</option></select>"#,
            r#"<input name="note" maxlength="0">"#,
            r#"<textarea name="note" minlength="2" maxlength="1"></textarea>"#,
            r#"<input name="note" minlength="2001">"#,
        ] {
            let html = format!("<form>{field}</form>");
            let d = dialog_of(&json!({"id": "f", "method": "form", "html": html})).unwrap();
            assert!(
                card_of(&d, Language::English, None, None).is_none(),
                "{field}"
            );
        }
        let html = r#"<form><input name="note" minlength="1" maxlength="1"></form>"#;
        let d = dialog_of(&json!({"id": "f", "method": "form", "html": html})).unwrap();
        assert_eq!(
            typed_answer(&card(&d), "x").unwrap(),
            json!({"data": {"note": "x"}})
        );
        assert!(typed_answer(&card(&d), "xx").is_err());
    }

    /// DISC-OUT req. 63, 72: a form with several fields gets a select per choice field, a modal for
    /// its text fields and Submit; ranges, lengths and required fields are checked; the owner never
    /// types JSON.
    #[test]
    fn forms_with_several_fields_use_menus_and_a_modal() {
        let html = r#"<form><p>Release details</p><fieldset><legend>Channel</legend><label><input type="radio" name="channel" value="s" checked> Stable</label><label><input type="radio" name="channel" value="b"> Beta</label></fieldset><label>Note <input type="text" name="note" required maxlength="5"></label><label>Count <input type="number" name="count" min="1" max="3"></label><input type="hidden" name="k" value="v"></form>"#;
        let d = dialog_of(&json!({"id": "f", "method": "form", "html": html})).unwrap();
        let mut c = card(&d);
        assert!(matches!(c.kind, Kind::Fields { .. }), "{:?}", c.kind);
        assert!(
            typed_answer(&c, r#"{"note": "x"}"#).is_err(),
            "no JSON answers"
        );
        let items = c.items.clone().unwrap();
        let pages = panel::layout("s", &items, " (recommended)").unwrap();
        assert_eq!(
            pages.len(),
            1,
            "one message holds one select and one button row"
        );
        let rows = pages[0].as_array().unwrap();
        assert_eq!(rows[0]["components"][0]["type"], 3);
        assert_eq!(rows[0]["components"][0]["custom_id"], "cy:s:s:0");
        assert_eq!(rows[1]["components"][0]["custom_id"], "cy:s:m:1-2");
        assert_eq!(rows[1]["components"][1]["custom_id"], "cy:s:go");
        let (en, ko) = (
            typed::words(Language::English),
            typed::words(Language::Korean),
        );
        let both =
            |c: &Card| [&en, &ko].map(|w| panel::answer(&c.kind, &items, &c.draft, w).unwrap_err());
        assert_eq!(
            both(&c),
            [vec!["Note is required"], vec!["Note: 꼭 답해 주세요"]]
        );
        c.draft[1] = panel::Val::Text("toolong".into());
        assert_eq!(
            both(&c),
            [
                vec!["Note takes 0 to 5 characters"],
                vec!["Note: 0자에서 5자까지 써 주세요"]
            ]
        );
        c.draft[1] = panel::Val::Text("ship".into());
        c.draft[2] = panel::Val::Text("9".into());
        assert_eq!(
            both(&c),
            [
                vec!["Count takes a number from 1 to 3"],
                vec!["Count: 1부터 3까지의 숫자로 답해 주세요"]
            ]
        );
        c.draft[2] = panel::Val::Text("x".into());
        let [en_problems, ko_problems] = both(&c);
        assert_eq!(
            [
                en.not_submitted(&en_problems),
                ko.not_submitted(&ko_problems)
            ],
            [
                "Not submitted: Count takes a number.",
                "제출하지 못했어요: Count: 숫자로 답해 주세요."
            ]
        );
        c.draft[2] = panel::Val::Text("2".into());
        c.draft[0] = panel::Val::Picks(vec![1]);
        assert_eq!(
            panel::answer(&c.kind, &items, &c.draft, &ko).unwrap(),
            json!({"data": {"channel": "b", "note": "ship", "count": "2", "k": "v"}})
        );
    }

    /// The modal's number placeholder and a refused Fill in follow `[hub] language`, open bounds
    /// included.
    #[test]
    fn field_limit_texts_follow_the_owners_language() {
        let (en, ko) = (
            typed::words(Language::English),
            typed::words(Language::Korean),
        );
        let limits = |min: Option<&str>, max: Option<&str>| super::super::form::Limits {
            number: true,
            min: min.map(String::from),
            max: max.map(String::from),
            ..Default::default()
        };
        let ranges = |w: &typed::Words| {
            [
                w.range(&limits(Some("1"), Some("3"))),
                w.range(&limits(Some("2"), None)),
                w.range(&limits(None, Some("9"))),
                w.range(&limits(None, None)),
            ]
        };
        assert_eq!(
            ranges(&en),
            [
                "a number from 1 to 3",
                "a number from 2 to any",
                "a number from any to 9",
                "a number from any to any"
            ]
        );
        assert_eq!(
            ranges(&ko),
            [
                "1부터 3까지의 숫자",
                "2 이상의 숫자",
                "9 이하의 숫자",
                "숫자"
            ]
        );
        let text = super::super::form::Limits {
            min_len: Some(2),
            ..Default::default()
        };
        assert_eq!(
            en.check("Name", &text, "a"),
            Err("Name takes 2 to any number of characters".into())
        );
        assert_eq!(
            ko.check("Name", &text, "a"),
            Err("Name: 2자 이상 써 주세요".into())
        );
        assert_eq!(ko.check("Name", &text, "ab"), Ok(()));
        let problems = vec!["a".to_string(), "b".to_string()];
        assert_eq!(
            en.not_taken(&problems),
            "Not taken: a; b. Use Fill in again."
        );
        assert_eq!(
            ko.not_taken(&problems),
            "받지 못했어요: a; b. Fill in을 다시 눌러 주세요."
        );
    }

    /// An `ask` with several questions: one select per question, one message per question when one
    /// message cannot hold them, Submit on the last.
    #[test]
    fn ask_with_several_questions_uses_menus() {
        let q = |id: &str| json!({"id": id, "question": id, "options": [{"label": "A"}, {"label": "B"}]});
        let d = dialog_of(&json!({"type": "extension_ui_request", "id": "d2", "method": "ask",
            "questions": [q("a"), q("b"), q("c"), q("d"), q("e"), {"id": "f", "question": "Why?", "options": []}]}))
        .unwrap();
        let mut c = card(&d);
        assert!(matches!(c.kind, Kind::Asks { .. }), "{:?}", c.kind);
        let items = c.items.clone().unwrap();
        let pages = panel::layout("s", &items, " (recommended)").unwrap();
        assert_eq!(pages.len(), 6, "one message per question");
        assert_eq!(pages[5][0]["components"][0]["custom_id"], "cy:s:m:5");
        assert_eq!(pages[5][1]["components"][0]["custom_id"], "cy:s:go");
        for (n, slot) in c.draft.iter_mut().take(5).enumerate() {
            *slot = panel::Val::Picks(vec![n % 2]);
        }
        assert!(
            panel::answer(&c.kind, &items, &c.draft, &typed::words(Language::English)).is_err(),
            "f unanswered"
        );
        c.draft[5] = panel::Val::Text("because".into());
        let a = panel::answer(&c.kind, &items, &c.draft, &typed::words(Language::English)).unwrap();
        assert_eq!(
            a["answers"][1],
            json!({"id": "b", "selectedOptions": ["B"]})
        );
        assert_eq!(a["answers"][5]["customInput"], "because");
    }

    /// The texts around typed answers follow `[hub] language`.
    #[test]
    fn typed_answer_texts_follow_the_owners_language() {
        let ko = typed::words(Language::Korean);
        assert_eq!(
            ko.hint,
            "번호를 누르거나, 원하는 답을 채팅으로 보내 주세요."
        );
        assert_eq!(ko.answered, "주인님이 채팅으로 답했습니다.");
        assert_eq!(
            ko.retry("x"),
            "그 답은 받을 수 없어요: x. 다시 보내 주세요."
        );
        assert_eq!(ko.number(3), "1부터 3까지의 번호로 답해 주세요");
        let en = typed::words(Language::English);
        assert_eq!(
            en.hint,
            "Reply to this message with a number or your answer."
        );
        assert_eq!(
            en.retry("x"),
            "That answer was not taken: x. Please try again."
        );
        let confirm = dialog_of(&json!({"id": "c", "method": "confirm", "title": "Go?"})).unwrap();
        let mut cc = card(&confirm);
        cc.kind = Kind::Confirm;
        assert_eq!(super::typed_answer(&cc, "maybe", &ko), Err(ko.number(2)));
        assert_eq!(
            super::typed_answer(&cc, " ", &ko),
            Err(ko.length.to_string())
        );
    }

    /// A typed reply to one part of a card with several questions or fields answers that part; the
    /// others stay open. Without a part named, only the single open part can be answered.
    #[test]
    fn a_typed_reply_answers_one_part() {
        let en = typed::words(Language::English);
        let question = |id: &str| json!({"id": id, "question": id, "options": [{"label": "A"}, {"label": "B"}]});
        let dialog = dialog_of(&json!({"id": "d3", "method": "ask", "questions": [question("a"), question("b"), {"id": "c", "question": "Why?", "options": []}]}))
        .unwrap();
        let mut c = card(&dialog);
        assert_eq!(typed::part_of(&c, None), None, "three parts open");
        assert_eq!(typed::part_of(&c, Some(1)), Some(1));
        assert_eq!(
            typed::part_value(&c, 1, "2", &en),
            Ok(panel::Val::Picks(vec![1]))
        );
        assert_eq!(
            typed::part_value(&c, 0, "b", &en),
            Ok(panel::Val::Picks(vec![1]))
        );
        // OMP takes custom input for an `ask` question.
        assert_eq!(
            typed::part_value(&c, 0, "neither", &en),
            Ok(panel::Val::Text("neither".into()))
        );
        assert_eq!(
            typed::part_value(&c, 2, "because", &en),
            Ok(panel::Val::Text("because".into()))
        );
        c.draft[0] = panel::Val::Picks(vec![0]);
        c.draft[1] = panel::Val::Picks(vec![1]);
        assert_eq!(typed::part_of(&c, None), Some(2), "the only open part");
        c.draft[2] = panel::Val::Text("because".into());
        let a = panel::answer(&c.kind, c.items.as_deref().unwrap(), &c.draft, &en).unwrap();
        assert_eq!(a["answers"][2]["customInput"], "because");
        // A form's choice field takes only its options.
        let html = r#"<form><p>Release</p><fieldset><legend>Channel</legend><label><input type="radio" name="channel" value="s"> Stable</label><label><input type="radio" name="channel" value="b"> Beta</label></fieldset><label>Note <input type="text" name="note" maxlength="5"></label></form>"#;
        let f = card(&dialog_of(&json!({"id": "f", "method": "form", "html": html})).unwrap());
        assert_eq!(
            typed::part_value(&f, 0, "beta", &en),
            Ok(panel::Val::Picks(vec![1]))
        );
        assert_eq!(typed::part_value(&f, 0, "gamma", &en), Err(en.number(2)));
        assert!(typed::part_value(&f, 1, "too long", &en).is_err());
        assert_eq!(
            en.recorded("Channel"),
            "Taken for Channel; fill in the rest, then press Submit."
        );
    }

    #[test]
    fn questions_convert_and_answers_validate() {
        let d = ask(Some(1), false);
        let c = card(&d);
        assert_eq!(
            card_of(&d, Language::English, None, None).unwrap().3,
            Some(1)
        );
        assert!(c.body.contains("@\u{200b}everyone") && c.body.contains("\\`x\\`"));
        assert_eq!(
            answer_of(&c, &d, 1).unwrap(),
            json!({"answers": [{"id": "q1", "selectedOptions": ["Blue"]}]})
        );
        assert_eq!(
            typed_answer(&c, "1").unwrap()["answers"][0]["selectedOptions"][0],
            "Red"
        );
        assert_eq!(
            typed_answer(&c, "blue").unwrap()["answers"][0]["selectedOptions"][0],
            "Blue"
        );
        assert_eq!(
            typed_answer(&c, "green please").unwrap()["answers"][0]["customInput"],
            "green please"
        );
        // A multi-select question has no recommended default.
        assert_eq!(
            card_of(&ask(Some(1), true), Language::English, None, None)
                .unwrap()
                .3,
            None
        );
        let b = buttons("s", &c.choices, Some(1), false, " (recommended)");
        assert_eq!(b[0]["components"][1]["style"], 1);
        assert_eq!(b[0]["components"][1]["label"], "Blue (recommended)");
        assert_eq!(b[0]["components"][0]["label"], "Red");
        assert_eq!(b[0]["components"][0]["custom_id"], "cy:s:0");
        // Approvals stay local unless remote approvals are on.
        let approval = dialog_of(&json!({"id": "a", "method": "select", "title": "Run bash?",
            "options": ["Approve Once", "Deny"]}))
        .unwrap();
        assert!(card_of(&approval, Language::English, None, None).is_none());
        let (kind, body, choices, _) =
            card_of(&approval, Language::Korean, Some(Language::Korean), None).unwrap();
        assert_eq!(kind, Kind::Approval);
        assert_eq!(body, "**권한 요청**\nRun bash?");
        assert_eq!(choices, ["이번만 허용", "거부"]);
        let confirm = dialog_of(&json!({"id": "c", "method": "confirm", "title": "Go?"})).unwrap();
        let mut cc = card(&confirm);
        cc.kind = Kind::Confirm;
        assert_eq!(typed_answer(&cc, "2").unwrap(), json!({"confirmed": false}));
        assert!(typed_answer(&cc, "maybe").is_err());
    }

    /// The option OMP recommends carries the owner's language's mark on buttons, menu options and
    /// the card text; a long label is cut, never the mark; nothing is added without a recommended
    /// option.
    #[test]
    fn the_recommended_option_is_marked_in_the_owners_language() {
        let ko = recommended_mark(Language::Korean);
        let en = recommended_mark(Language::English);
        assert_eq!(ko, " (추천)");
        assert_eq!(en, " (recommended)");
        let choices = vec!["Red".to_string(), "가".repeat(120)];
        for mark in [ko, en] {
            let b = buttons("s", &choices, Some(1), false, mark);
            let label = b[0]["components"][1]["label"].as_str().unwrap();
            assert!(label.ends_with(mark), "{label}");
            assert_eq!(label.chars().count(), LABEL_MAX, "{label}");
            assert!(label.starts_with("가가"), "{label}");
            assert_eq!(b[0]["components"][0]["label"], "Red");
            let lines = choice_lines(&choices[..1], Some(0), mark);
            assert_eq!(lines, format!("1. Red{mark}"));
        }
        assert_eq!(marked("Blue", ko, 80), "Blue (추천)");
        // No recommended option: no mark anywhere.
        let plain = buttons("s", &choices, None, false, ko);
        assert!(!plain.to_string().contains("추천"));
        assert!(!choice_lines(&choices, None, ko).contains("추천"));
        // Several questions: the recommended option of a menu carries the mark, cut to fit.
        let q = json!({"id": "a", "question": "a", "options": [{"label": "A"}, {"label": "나".repeat(150)}], "recommended": 1});
        let d =
            dialog_of(&json!({"id": "m", "method": "ask", "questions": [q.clone(), q]})).unwrap();
        let (kind, text, ..) = card_of(&d, Language::Korean, None, None).unwrap();
        assert!(text.contains(" (추천)"), "{text}");
        let Kind::Asks { questions } = kind else {
            panic!("{kind:?}")
        };
        let items = panel::of_questions(&questions).unwrap();
        let pages = panel::layout("s", &items, ko).unwrap();
        let options = &pages[0][0]["components"][0]["options"];
        assert_eq!(options[0]["label"], "A");
        let long = options[1]["label"].as_str().unwrap();
        assert!(
            long.ends_with(" (추천)") && long.chars().count() == 100,
            "{long}"
        );
    }

    #[test]
    fn local_notices_mask_secrets_before_shortening() {
        // A raw cut would leave fewer than the 30 characters needed to recognise this token.
        let padding = "界".repeat(NOTICE_DETAIL - 20);
        let token = format!("ghp_{}", "a".repeat(36));
        let dialog = dialog_of(&json!({
            "id": "a-1", "method": "select", "title": padding, "message": token,
            "options": ["Approve Once", "Deny"]
        }))
        .unwrap();
        let text = local_notice(&dialog, false, None);
        assert!(
            text.contains(&format!(
                r": {padding} \[masked\] (remote approvals are off)."
            )),
            "{text}"
        );
        assert_eq!(dialog.message.as_deref(), Some(token.as_str()));
    }

    #[test]
    fn a_local_dialog_notice_names_what_waits_and_the_command() {
        let approval = dialog_of(&json!({"id": "a-1", "method": "select",
            "title": "Run bash: rm -rf @everyone *now*", "options": ["Approve Once", "Deny"]}))
        .unwrap();
        let text = local_notice(&approval, false, None);
        assert!(
            text.starts_with("**Waiting on the machine:** a permission request"),
            "{text}"
        );
        assert!(text.contains("@\u{200b}everyone \\*now\\*"), "{text}");
        assert!(text.contains("(remote approvals are off)"), "{text}");
        assert!(
            text.contains(r#"`cataly chat answer a-1 '{"value":"Approve Once"}'`"#),
            "{text}"
        );
        assert!(text.contains(r#"'{"value":"Deny"}'"#), "{text}");
        assert!(text.encode_utf16().count() <= DISCORD_LIMIT);
        let long =
            dialog_of(&json!({"id": "we`ird", "method": "confirm", "title": "x".repeat(5000)}))
                .unwrap();
        let text = local_notice(&long, true, None);
        assert!(text.contains("…"), "{text}");
        assert!(text.contains("(it cannot be answered here)"), "{text}");
        assert!(!text.contains("we`ird"), "{text}");
        assert!(text.encode_utf16().count() <= DISCORD_LIMIT);
    }
}
