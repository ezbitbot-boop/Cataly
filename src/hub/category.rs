//! Discord category assignments through the lead. Only Jobs changes routes or sessions.

use std::fmt::Write as _;

use super::{Hub, owner};
use crate::jobs::event::one_line;
use crate::lanes::record::model_error;
use crate::relay::discord::Snowflake;
use crate::sys::secrets::mask_all;

fn brief(text: &str) -> String {
    one_line(&mask_all(text), 512)
}

/// Bound what the lead sees, never the catalog used to check uniqueness.
fn choices(models: &[String]) -> String {
    let mut out = String::new();
    for model in models {
        if out.len() >= 2048 {
            out.push_str(" … filter category.list by model");
            break;
        }
        if model.chars().count() <= 256 {
            let _ = write!(out, " {model}");
        }
    }
    if out.is_empty() {
        out.push_str(" no suggestions; ask for an exact provider/id");
    }
    mask_all(&out)
}

pub(super) async fn list(
    hub: &Hub,
    name: Option<&str>,
    model: Option<&str>,
) -> Result<String, String> {
    let desks = hub
        .jobs
        .category_desks(&hub.lanes)
        .await
        .map_err(|e| brief(&e))?;
    let mut out = String::new();
    for desk in desks {
        if name.is_some_and(|s| !desk.name.contains(s) && !desk.id.to_string().contains(s)) {
            continue;
        }
        if out.len() >= 16 * 1024 {
            out.push_str("More categories; filter category.list by name or ID.\n");
            break;
        }
        let status = match (&desk.key, &desk.model) {
            (None, _) => "unassigned",
            (Some(_), None) => "inactive",
            (Some(_), Some(model)) => model.as_str(),
        };
        let _ = writeln!(
            out,
            "[data] {} {:?}: {}, {} watched",
            desk.id,
            one_line(&mask_all(&desk.name), 100),
            brief(status),
            desk.watched
        );
    }
    if out.is_empty() {
        out.push_str("No matching Discord categories.\n");
    }
    let mut models = hub.jobs.desk_models().await;
    if let Some(filter) = model {
        models.retain(|m| m.contains(filter));
    }
    let _ = write!(out, "[data] Models:{}", choices(&models));
    Ok(out)
}

/// A qualified selector is checked at launch, even when OMP's catalog is unavailable.
/// A bare ID must identify exactly one provider; never guess from a partial name.
async fn resolve(hub: &Hub, model: &str) -> Result<String, String> {
    if model.contains('/') {
        if model_error(model).is_some() || model.contains("://") || mask_all(model) != model {
            return Err("model: give one exact provider/id from category.list".into());
        }
        return Ok(model.into());
    }
    let mut models = hub.jobs.desk_models().await;
    models.retain(|m| m.split_once('/').is_some_and(|(_, id)| id == model));
    match models.as_slice() {
        [] => Err("model not found; use category.list or ask for the exact provider/id".into()),
        [only] => Ok(only.clone()),
        _ => Err(format!(
            "Ambiguous model; ask which provider/id:{}",
            choices(&models)
        )),
    }
}

pub(super) async fn change(
    hub: &Hub,
    word: &owner::Word,
    name: &str,
    model: Option<&str>,
    watch: bool,
) -> Result<String, String> {
    let config = hub.config();
    let desks = hub
        .jobs
        .category_desks(&hub.lanes)
        .await
        .map_err(|e| brief(&e))?;
    let id = Snowflake::parse(name);
    let mut matches = desks.iter().filter(|d| id == Some(d.id) || d.name == name);
    let desk = matches
        .next()
        .ok_or("Category not found; check category.list")?;
    if matches.next().is_some() {
        return Err("Ambiguous category; ask which decimal ID from category.list".into());
    }
    let selector = if let Some(model) = model {
        if !watch && desk.watched == 0 {
            return Err(
                "No watched channels. Ask the owner whether to watch this category's \
                 current text and forum channels; only then use all: true."
                    .into(),
            );
        }
        Some(resolve(hub, model).await?)
    } else {
        if desk.key.is_none() {
            return Err("Category already unassigned; check category.list".into());
        }
        None
    };
    let result = hub
        .jobs
        .set_desk(
            &hub.lanes,
            &config,
            desk.id,
            selector.as_deref(),
            Some((word, watch)),
        )
        .await;
    result.map(|s| brief(&s)).map_err(|e| brief(&e))
}
