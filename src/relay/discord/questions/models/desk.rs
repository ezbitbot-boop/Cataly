//! Assignment controls use the Models room check, plus the configured guild and config snapshot.

use super::{Arc, Config, Intake, Language, Press, Runtime, Snowflake, json, line, secrets, ui};
use crate::relay::discord::nonce;

pub(super) fn retry(lang: Language) -> &'static str {
    match lang {
        Language::Korean => "현재 설정된 상황판 채널에서 ‘담당자’를 다시 눌러 주세요.",
        Language::English => "Reopen Assignments in the currently configured ops channel.",
    }
}

enum Action<'a> {
    Page(Option<Snowflake>, usize),
    Pick(Snowflake, &'a str),
    Set(Snowflake, Option<&'a str>),
}

impl<T: Runtime> Intake<T> {
    pub(super) async fn desk_press(&self, press: &Press, config: &Arc<Config>, lang: Language) {
        // Bind every follow-up (including modal submission) to the version the owner saw.
        let digest = config.source_digest.as_deref().unwrap_or_default();
        let stamp = nonce(&format!("{}:{digest}", config.applied_ms), 0);
        let current = || Arc::ptr_eq(config, &self.jobs.ctx().config.borrow());
        let retry = retry(lang);
        let parts: Vec<_> = press.custom_id.split(':').collect();
        let action = match parts.as_slice() {
            ["ops", "desk"] => Some(Action::Page(None, 0)),
            ["ops", "desk", op, tag, rest @ ..] if *tag == stamp && current() => {
                let id = Snowflake::parse;
                match (*op, rest, press.values.as_slice(), press.inputs.as_slice()) {
                    ("page", [page], [], []) => page.parse().ok().map(|n| Action::Page(None, n)),
                    ("category", [], [value], []) => id(value).map(|i| Action::Page(Some(i), 0)),
                    ("models", [category, page], [], []) => id(category)
                        .zip(page.parse().ok())
                        .map(|(i, n)| Action::Page(Some(i), n)),
                    ("pick", [category], [value], []) => {
                        id(category).map(|i| Action::Pick(i, value))
                    }
                    ("clear", [category], [], []) => id(category)
                        .filter(|i| config.answer_work(*i).is_some())
                        .map(|i| Action::Set(i, None)),
                    ("type", [category], [], []) => {
                        if let Some(id) = id(category) {
                            return self.reply(press, ui::desk::modal(&stamp, id, lang)).await;
                        }
                        None
                    }
                    ("submit", [category], [], [(key, value)]) if key == ui::INPUT => {
                        id(category).map(|i| Action::Set(i, Some(value.trim())))
                    }
                    _ => None,
                }
            }
            _ => None,
        };
        let Some(action) = action else {
            return self.refuse(press, retry).await;
        };
        let deferred = json!({"type": 5, "data": {"flags": 64}});
        if !self.model_reply(press, deferred, retry).await {
            return;
        }
        let result = async {
            if !current() {
                return Err(retry.to_string());
            }
            let (id, model) = match action {
                Action::Page(category, page) => {
                    let desks = self.jobs.category_desks(&self.lanes).await?;
                    let data = if let Some(id) = category {
                        let desk = desks.iter().find(|d| d.id == id).ok_or(retry)?;
                        let models = if desk.watched > 0 {
                            self.jobs.desk_models().await
                        } else {
                            Vec::new()
                        };
                        ui::desk::choices(desk, &models, page, &stamp, lang)
                    } else {
                        ui::desk::categories(&desks, page, &stamp, lang)
                    };
                    return current().then_some(data).ok_or_else(|| retry.into());
                }
                Action::Pick(id, value) => {
                    let selected = self
                        .jobs
                        .desk_models()
                        .await
                        .into_iter()
                        .find(|m| ui::desk::model_value(m) == value)
                        .ok_or(retry)?;
                    (id, Some(selected))
                }
                Action::Set(id, model) => {
                    if let Some(selector) = model {
                        super::check_selector(selector, lang)?;
                    }
                    (id, model.map(str::to_owned))
                }
            };
            let text = self
                .jobs
                .set_desk(&self.lanes, config, id, model.as_deref(), None)
                .await?;
            Ok(line(&text))
        }
        .await;
        let data = result.unwrap_or_else(|why| line(&secrets::mask(&why)));
        self.edit_model_result(press, data).await;
    }
}
