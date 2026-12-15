//! The owner can manage the same category routes from the lead and from Discord's Ops panel.
//! A category is not permission to read its children: count only channels already in scope.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use serde_json::Value;

use super::{Config, Destination, Jobs, Language, Runtime, Snowflake, file};
use crate::hub::owner;
use crate::lanes::Lanes;
use crate::relay::discord::ChannelRef;

pub(crate) struct Desk {
    pub(crate) id: Snowflake,
    pub(crate) name: String,
    pub(crate) key: Option<String>,
    pub(crate) model: Option<String>,
    pub(crate) watched: usize,
}

fn snowflake(value: &Value) -> Option<Snowflake> {
    Snowflake::parse(value.as_str()?)
}

fn categories(config: &Config, channels: &[Value]) -> Vec<Desk> {
    let mut counts = BTreeMap::new();
    for channel in channels {
        if let Some(id) = snowflake(&channel["id"])
            && Some(id) != config.discord.home()
            && config.discord.channels.contains(&id)
            && let Some(parent) = snowflake(&channel["parent_id"])
        {
            *counts.entry(parent).or_insert(0) += 1;
        }
    }
    let mut desks = Vec::new();
    for channel in channels.iter().filter(|c| c["type"] == 4) {
        let (Some(id), Some(name)) = (snowflake(&channel["id"]), channel["name"].as_str()) else {
            continue;
        };
        desks.push(Desk {
            id,
            name: name.to_owned(),
            watched: counts.remove(&id).unwrap_or(0),
            key: config.answer_work(id).map(str::to_owned),
            model: None,
        });
    }
    // A deleted or now hidden category must still be removable, but never assignable.
    if let Some(lead) = &config.lead {
        for (&id, route) in &lead.categories {
            if let Some(key) = &route.answer_work
                && !desks.iter().any(|d| d.id == id)
            {
                desks.push(Desk {
                    id,
                    name: id.to_string(),
                    key: Some(key.clone()),
                    model: None,
                    watched: 0,
                });
            }
        }
    }
    desks.sort_unstable_by(|a, b| a.name.cmp(&b.name).then(a.id.cmp(&b.id)));
    desks
}

impl Jobs {
    async fn guild_rooms(&self, config: &Config) -> Result<Vec<Value>, String> {
        let guild = config
            .discord
            .guild
            .ok_or("Discord server not configured")?;
        self.ctx
            .discord(config)?
            .guild_channels(guild)
            .await
            .map_err(|e| e.why)
    }

    pub(crate) async fn category_desks<T: Runtime>(
        &self,
        lanes: &Arc<Lanes<T>>,
    ) -> Result<Vec<Desk>, String> {
        let config = self.ctx.config();
        let mut desks = categories(&config, &self.guild_rooms(&config).await?);
        for desk in &mut desks {
            if let Some(key) = &desk.key {
                desk.model = lanes.desk_model(key).await;
            }
        }
        Ok(desks)
    }

    /// Preserve provider-qualified choices, putting already configured models first.
    pub(crate) async fn desk_models(&self) -> Vec<String> {
        let config = self.ctx.config();
        let mut models = Vec::new();
        models.extend(config.lead.as_ref().map(|l| l.model.clone()));
        models.extend(config.lanes.model.iter().cloned());
        if let Ok(omp) = self.ctx.omp.session_path(&config.omp.path) {
            models.extend(crate::omp::usage::chat_models(&omp).await);
        }
        let mut seen = HashSet::new();
        models.retain(|m| crate::lanes::record::model_error(m).is_none() && seen.insert(m.clone()));
        models
    }

    async fn prepare_watches(
        &self,
        config: &Config,
        id: Snowflake,
        watch: bool,
    ) -> Result<Vec<Snowflake>, String> {
        let rooms = self.guild_rooms(config).await?;
        if !rooms
            .iter()
            .any(|c| c["type"] == 4 && snowflake(&c["id"]) == Some(id))
        {
            return Err("Discord category no longer available".into());
        }
        let mut added = Vec::new();
        if watch {
            added = new_watches(config, id, &rooms);
            if config.discord.channels.len() + added.len() > 256 {
                return Err("Discord: at most 256 watched channels".into());
            }
            self.readable(config, &added).await?;
        }
        if added.is_empty()
            && !categories(config, &rooms)
                .iter()
                .any(|d| d.id == id && d.watched > 0)
        {
            return Err(match config.hub.language {
                Language::Korean => {
                    "감시 채널에서 먼저 채널을 추가하세요. 기본 대화방은 카탈리가 맡아요."
                }
                Language::English => {
                    "Choose a channel under Watched channels first. Cataly keeps the home channel."
                }
            }
            .into());
        }
        Ok(added)
    }

    /// The panel has already acknowledged the owner's interaction. A lead call instead
    /// presents a citation, and can include permission to watch the category's rooms.
    pub(crate) async fn set_desk<T: Runtime>(
        &self,
        lanes: &Arc<Lanes<T>>,
        config: &Arc<Config>,
        id: Snowflake,
        model: Option<&str>,
        request: Option<(&owner::Word, bool)>,
    ) -> Result<String, String> {
        let ko = config.hub.language == Language::Korean;
        let retry = if ko {
            "설정이 변경됐거나 변경 중이에요. 담당자를 다시 선택해 주세요."
        } else {
            "Settings changed or are busy. Select the assignment again."
        };
        let _edit = self.ctx.ops.config_edit.try_lock().map_err(|_| retry)?;
        let path = &self.ctx.config_file;
        let current = || Arc::ptr_eq(config, &self.ctx.config());
        let old = config.answer_work(id);
        let snapshot = file::snapshot(path)?;
        if !current() || config.source_digest.as_deref() != Some(snapshot.digest().as_str()) {
            return Err(retry.into());
        }
        if config.lead.is_none() || !config.discord.intake() {
            return Err("Set up Cataly chat and Discord first".into());
        }
        let action = format!("category:{id}");
        if let Some((word, _)) = request {
            owner::preflight(&self.ctx.store, word, &action).await?;
        }
        let added = if model.is_some() {
            self.prepare_watches(config, id, matches!(request, Some((_, true))))
                .await?
        } else {
            Vec::new()
        };
        let _change = lanes.desk_change.try_lock().map_err(|_| retry)?;
        if !current() {
            return Err(retry.into());
        }
        let key = if let Some(model) = model {
            Some(Box::pin(lanes.ensure_desk(id, model)).await.map_err(|e| {
                crate::log::warn(
                    "category session not ready",
                    &[("error", &crate::sys::secrets::mask_all(&e))],
                );
                if ko {
                    "담당 세션을 열지 못했어요. 모델과 세션 한도를 확인해 주세요."
                } else {
                    "Could not open the assignment. Check the model and session limit."
                }
            })?)
        } else {
            None
        };
        let target = key.as_deref();
        let changed = target != old || !added.is_empty();
        let saved = async {
            if !current() {
                return Err(retry.into());
            }
            let text =
                std::str::from_utf8(snapshot.bytes.as_deref().ok_or(retry)?).map_err(|_| retry)?;
            let edited = changed
                .then(|| edit_route(config, text, id, target, &added))
                .transpose()?;
            file::check_unchanged(path, &snapshot)?;
            if let Some((word, _)) = request {
                owner::once(&self.ctx.store, word, &action).await?;
            }
            if let Some(text) = edited {
                file::publish(path, &snapshot, text.as_bytes())?;
            }
            Ok::<(), String>(())
        }
        .await;
        if let Err(e) = saved {
            if let Some(key) = target.filter(|_| target != old) {
                Box::pin(lanes.retire_desk(key)).await;
            }
            return Err(e);
        }
        if changed {
            self.reload().await?;
            if self.ctx.config().answer_work(id) != target {
                return Err(retry.into());
            }
            if let Some(key) = old.filter(|_| target != old) {
                Box::pin(lanes.retire_desk(key)).await;
            }
        }
        let who = model.unwrap_or("Cataly");
        Ok(if ko {
            format!(
                "카테고리 {id}의 새 메시지는 {who} 담당입니다. 진행 중인 요청은 기존 담당자가 마무리해요."
            )
        } else {
            format!(
                "New messages in category {id} go to {who}. Requests already handed off stay with their original session."
            )
        })
    }
}

fn edit_route(
    config: &Config,
    text: &str,
    id: Snowflake,
    target: Option<&str>,
    added: &[Snowflake],
) -> Result<String, String> {
    let mut edited = file::category_answer(text, id, target)?;
    let mut watched = config.discord.channels.clone();
    if !added.is_empty() {
        watched.extend_from_slice(added);
        edited = file::watched_channels(&edited, &watched, config.discord.home())?;
    }
    let parsed = crate::config::parse(&edited).map_err(|e| crate::config::describe(&e))?;
    if parsed.answer_work(id) != target
        || parsed.discord.home() != config.discord.home()
        || parsed.discord.channels != watched
    {
        return Err("Could not verify the category edit; nothing saved".into());
    }
    Ok(edited)
}

fn new_watches(config: &Config, id: Snowflake, rooms: &[Value]) -> Vec<Snowflake> {
    let ops = config
        .ops
        .destination
        .as_deref()
        .and_then(|d| config.destination(d));
    rooms
        .iter()
        .filter(|c| {
            matches!(c["type"].as_u64(), Some(0 | 15)) && snowflake(&c["parent_id"]) == Some(id)
        })
        .filter_map(|c| {
            let channel = snowflake(&c["id"])?;
            let panel = match &ops {
                Some(Destination::Discord {
                    channel: ChannelRef::Id(room),
                }) => *room == channel,
                Some(Destination::Discord {
                    channel: ChannelRef::Name(name),
                }) => c["name"] == name.as_str(),
                _ => false,
            };
            (!panel && !config.discord.channels.contains(&channel)).then_some(channel)
        })
        .collect()
}
