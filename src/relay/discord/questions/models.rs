//! Owner model controls on the ops panel, for a live conversation or a category.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use super::super::{ChannelRef, Snowflake, intake::Intake, types::Press};
use crate::config::{Config, Destination, Language};
use crate::host::{Runtime, Snapshot, inbox::LEAD};
use crate::jobs::ops::render::{self, models as ui};
use crate::{log, sys::secrets};

mod choices;
mod desk;

pub(super) use ui::{OPEN, desk::OPEN as DESK};

enum Action<'a> {
    Open,
    Page(usize),
    Session(&'a str, SessionAction<'a>),
}

enum SessionAction<'a> {
    Choose,
    Type,
    Apply(&'a str),
}

impl<'a> Action<'a> {
    fn parse(press: &'a Press) -> Option<Self> {
        let id = press.custom_id.as_str();
        let selected = || match press.values.as_slice() {
            [value] => Some(value.as_str()),
            _ => None,
        };
        if id == OPEN {
            Some(Self::Open)
        } else if id == ui::TARGET {
            Some(Self::Session(selected()?, SessionAction::Choose))
        } else if let Some(page) = id.strip_prefix(ui::PAGE) {
            Some(Self::Page(page.parse().ok()?))
        } else if let Some(handle) = id.strip_prefix(ui::TYPE) {
            Some(Self::Session(handle, SessionAction::Type))
        } else if let Some(handle) = id.strip_prefix(ui::PICK) {
            Some(Self::Session(handle, SessionAction::Apply(selected()?)))
        } else {
            let handle = id.strip_prefix(ui::SUBMIT)?;
            let (_, value) = press.inputs.iter().find(|(name, _)| name == ui::INPUT)?;
            Some(Self::Session(handle, SessionAction::Apply(value.trim())))
        }
    }
}

fn target(key: String, snapshot: &Snapshot) -> Option<ui::Target> {
    let session_id = snapshot.session_id.as_ref()?;
    let model = match (snapshot.routed_model(), snapshot.thinking.as_deref()) {
        (Some(model), Some(level)) => format!("{model}:{level}"),
        (model, _) => model.unwrap_or_default(),
    };
    Some(ui::Target {
        key,
        handle: snapshot.handle.clone(),
        session_id: session_id.clone(),
        model,
    })
}

fn ops_destination(config: &Config) -> Option<Destination> {
    config
        .ops
        .destination
        .as_deref()
        .and_then(|name| config.destination(name))
}

fn channel_refusal(room: &Result<bool, String>, lang: Language) -> Option<&'static str> {
    match room {
        Ok(true) => None,
        Ok(false) => Some(match lang {
            Language::Korean => "현재 설정된 상황판 채널에서 모델 버튼을 다시 열어 주세요.",
            Language::English => "Open Models in the currently configured ops channel.",
        }),
        Err(error) => {
            log::warn(
                "could not verify the configured ops channel",
                &[("error", error)],
            );
            Some(match lang {
                Language::Korean => {
                    "상황판 채널을 확인하지 못했어요. 잠시 후 모델 버튼을 다시 눌러 주세요."
                }
                Language::English => {
                    "Could not verify the configured ops channel. Try Models again in a moment."
                }
            })
        }
    }
}

fn line(content: &str) -> Value {
    // At most two UTF-16 units per scalar, including the ellipsis added by cut.
    let text = render::cut(content, crate::relay::text::DISCORD_LIMIT / 2);
    json!({"content": text, "components": [], "allowed_mentions": {"parse": []}})
}

fn check_selector(selector: &str, lang: Language) -> Result<(), &'static str> {
    if selector.len() > 256 || crate::lanes::record::model_error(selector).is_some() {
        return Err(match lang {
            Language::Korean => "정확한 provider/id를 입력해 주세요 (최대 256바이트).",
            Language::English => "Enter an exact provider/id, up to 256 bytes.",
        });
    }
    Ok(())
}

impl<T: Runtime> Intake<T> {
    fn model_targets(&self) -> Vec<ui::Target> {
        let mut lanes = self.lanes.live_model_sessions();
        lanes.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        self.lead
            .snapshot()
            .filter(|s| s.stop.is_none())
            .and_then(|s| target(LEAD.into(), &s))
            .into_iter()
            .chain(lanes.into_iter().filter_map(|(key, s)| target(key, &s)))
            .collect()
    }

    async fn is_model_channel(
        &self,
        press: &Press,
        destination: Option<&Destination>,
        guild: Option<Snowflake>,
    ) -> Result<bool, String> {
        let Some(Destination::Discord { channel }) = destination else {
            return Ok(false);
        };
        let channel = match channel {
            ChannelRef::Id(id) => *id,
            ChannelRef::Name(name) => {
                let Some(guild) = guild.filter(|id| press.guild == Some(*id)) else {
                    return Ok(false);
                };
                // Leave time for the callback, including when the action opens a modal.
                tokio::time::timeout(Duration::from_secs(1), self.rest.resolve_name(guild, name))
                    .await
                    .map_err(|_| "ops channel lookup timed out".to_string())??
            }
        };
        Ok(press.channel == channel)
    }

    fn authorized_model_press(
        &self,
        press: &Press,
        config: &Config,
        destination: Option<&Destination>,
    ) -> bool {
        let active = self.jobs.ctx().config.borrow();
        active
            .discord
            .owner
            .is_some_and(|owner| press.by_owner(self.application, owner))
            && (!press.custom_id.starts_with(DESK)
                || (press.guild.is_some() && press.guild == active.discord.guild))
            && active.discord.guild == config.discord.guild
            && active.ops.destination == config.ops.destination
            && ops_destination(&active).as_ref() == destination
    }

    /// Called after the application and owner check, including for a modal submission.
    pub(super) async fn model_press(&self, press: &Press, lang: Language) {
        let reply = |body| self.reply(press, body);
        let refuse = |text: &str| reply(render::private(text));
        let config = Arc::clone(&self.jobs.ctx().config.borrow());
        let destination = ops_destination(&config);
        let desk = press.custom_id.starts_with(DESK);
        let authorized = || self.authorized_model_press(press, &config, destination.as_ref());
        let room = if authorized() {
            self.is_model_channel(press, destination.as_ref(), config.discord.guild)
                .await
        } else {
            Ok(false)
        };
        let room = room.map(|allowed| allowed && authorized());
        if let Some(text) = channel_refusal(&room, lang) {
            refuse(if desk { desk::retry(lang) } else { text }).await;
            return;
        }
        if desk {
            return self.desk_press(press, &config, lang).await;
        }
        let targets = self.model_targets();
        let Some(action) = Action::parse(press) else {
            let text = match lang {
                Language::Korean => "모델 또는 세션을 다시 선택해 주세요.",
                Language::English => "Choose the session or model again.",
            };
            refuse(text).await;
            return;
        };
        let (handle, requested) = match action {
            Action::Open => {
                let mut data = ui::targets(&targets, 0, lang);
                data.insert("flags".into(), json!(64));
                reply(json!({"type": 4, "data": data})).await;
                return;
            }
            Action::Page(page) => {
                reply(json!({"type": 7, "data": ui::targets(&targets, page, lang)})).await;
                return;
            }
            Action::Session(handle, requested) => (handle, requested),
        };
        let Some(chosen) = targets.iter().find(|t| t.binding() == handle) else {
            let text = match lang {
                Language::Korean => {
                    "선택한 세션이 종료되었거나 다시 시작됐어요. 모델 버튼에서 다시 선택해 주세요."
                }
                Language::English => {
                    "This session has stopped or restarted. Choose it again from Models."
                }
            };
            refuse(text).await;
            return;
        };
        let data = match requested {
            SessionAction::Choose => {
                // A deferred channel message gives this selection its own private original.
                let deferred = json!({"type": 5, "data": {"flags": 64}});
                let retry = match lang {
                    Language::Korean => {
                        "Discord의 접수 확인이 오지 않았어요. 세션을 다시 선택해 주세요."
                    }
                    Language::English => {
                        "Discord did not confirm the selection. Select the session again."
                    }
                };
                if !self.model_reply(press, deferred, retry).await {
                    return;
                }
                if !authorized() {
                    let text = crate::jobs::ops::refusal(lang);
                    return self.edit_model_result(press, line(text)).await;
                }
                match self
                    .choices_for_target(&config, &targets, chosen, lang)
                    .await
                {
                    Ok(data) => data,
                    Err(why) => line(&secrets::mask(&why)),
                }
            }
            SessionAction::Type => {
                reply(ui::modal(chosen, lang)).await;
                return;
            }
            SessionAction::Apply(selector) => {
                if !self.acknowledge_model_change(press, lang).await {
                    return;
                }
                self.apply_panel_model(chosen, selector, lang, authorized)
                    .await
            }
        };
        self.edit_model_result(press, data).await;
    }

    async fn acknowledge_model_change(&self, press: &Press, lang: Language) -> bool {
        let working = match lang {
            Language::Korean => "세션의 모델을 변경하고 확인하는 중입니다.",
            Language::English => "Changing the session model and checking the result…",
        };
        let retry = match lang {
            Language::Korean => {
                "Discord의 접수 확인이 오지 않아 모델 변경을 실행하지 않았어요. 다시 선택해 주세요."
            }
            Language::English => {
                "Discord did not confirm the submission. The model switch was not attempted. Select it again."
            }
        };
        self.model_reply(press, render::private(working), retry)
            .await
    }

    /// Only callbacks that create a separate private message may recover by editing @original.
    /// A page update would overwrite the picker itself.
    async fn model_reply(&self, press: &Press, body: Value, retry: &str) -> bool {
        let Err(error) = self.rest.callback(press, body).await else {
            return true;
        };
        log::info(
            "model interaction acknowledgement failed",
            &[("error", &error)],
        );
        if error.uncertain {
            self.edit_model_result(press, line(retry)).await;
        }
        false
    }

    async fn edit_model_result(&self, press: &Press, data: Value) {
        if let Err(why) = self
            .rest
            .edit_original(self.application, &press.token, data)
            .await
        {
            log::warn(
                "could not update the private model picker",
                &[("error", &why)],
            );
        }
    }

    async fn apply_panel_model(
        &self,
        target: &ui::Target,
        selector: &str,
        lang: Language,
        authorized: impl Fn() -> bool + Send + Sync,
    ) -> Value {
        let persist = if crate::host::model::Recovery::parse(selector).is_some() {
            let Some(persist) = self.recovery_for_target(target, selector) else {
                return line(match lang {
                    Language::Korean => {
                        "복구 선택지가 변경됐어요. 모델 버튼에서 다시 선택해 주세요."
                    }
                    Language::English => "This recovery has changed. Choose again from Models.",
                });
            };
            persist
        } else {
            if let Err(why) = check_selector(selector, lang) {
                return line(&format!("{} · {why}", target.key));
            }
            true
        };
        let changed = if target.key == LEAD {
            self.jobs
                .change_panel_lead(
                    &self.lead,
                    &target.handle,
                    &target.session_id,
                    selector,
                    authorized,
                )
                .await
        } else {
            self.lanes
                .change_panel_model(
                    &target.key,
                    &target.handle,
                    &target.session_id,
                    selector,
                    authorized,
                )
                .await
        };
        let text = match changed {
            Ok(model) => {
                self.jobs.wake_ops_panel();
                match (lang, persist) {
                    (Language::Korean, false) => format!(
                        "{} 세션의 모델을 {model}로 변경했어요. 현재 세션에만 적용돼요.",
                        target.key
                    ),
                    (Language::English, false) => format!(
                        "{} now uses {model}. This applies to the live session only.",
                        target.key
                    ),
                    (Language::Korean, true) => format!(
                        "{} 세션의 모델을 {model}로 변경했어요. 다음 시작에도 적용돼요.",
                        target.key
                    ),
                    (Language::English, true) => format!(
                        "{} now uses {model}. It is saved for the next start.",
                        target.key
                    ),
                }
            }
            Err(why) => format!("{} · {}", target.key, secrets::mask(&why)),
        };
        line(&text)
    }
}
