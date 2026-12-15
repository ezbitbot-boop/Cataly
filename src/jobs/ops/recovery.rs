//! Find the bot's existing panel before creating another after a lost acknowledgement.

use serde_json::Value;

use super::{Messages, channel_id, render};
use crate::lanes::board::Found;
use crate::relay::discord::Snowflake;

impl Messages<'_> {
    pub(super) async fn find_panel(
        &self,
        channel: &str,
        before: Option<&str>,
    ) -> Result<Found, String> {
        find_panel(
            &self.rest,
            channel_id(channel)?,
            before.map(channel_id).transpose()?,
        )
        .await
    }
}

/// The first page (or continuation) of verified panels posted by this bot.
pub(crate) async fn find_panel(
    rest: &crate::relay::discord::Rest,
    channel: Snowflake,
    before: Option<Snowflake>,
) -> Result<Found, String> {
    let bot = rest.bot_id().await?;
    let page = rest
        .messages(channel, before, 100)
        .await
        .map_err(|error| error.to_string())?;
    let mut oldest = before;
    for message in &page {
        let id = message
            .get("id")
            .and_then(Value::as_str)
            .and_then(Snowflake::parse)
            .filter(|id| oldest.is_none_or(|oldest| *id < oldest))
            .ok_or("invalid panel history order")?;
        oldest = Some(id);
        let author = message
            .pointer("/author/id")
            .and_then(Value::as_str)
            .and_then(Snowflake::parse)
            .ok_or("panel history did not identify an author")?;
        if author != bot {
            continue;
        }
        let mut components = vec![message];
        while let Some(component) = components.pop() {
            if component.get("custom_id").and_then(Value::as_str) == Some(render::REFRESH) {
                return Ok(Found::Message(id.to_string()));
            }
            if let Some(children) = component.get("components").and_then(Value::as_array) {
                components.extend(children);
            }
            if let Some(accessory) = component.get("accessory").filter(|v| v.is_object()) {
                components.push(accessory);
            }
        }
    }
    if page.is_empty() {
        rest.history_readable(channel)
            .await
            .map_err(|e| e.to_string())?;
    }
    if page.len() < 100 {
        Ok(Found::Absent)
    } else {
        oldest
            .map(|id| Found::More(id.to_string()))
            .ok_or_else(|| "panel history has no cursor".into())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::*;
    use crate::jobs::ops::media::Media;
    use crate::relay::discord::Rest;
    use crate::relay::http::tests::{Seen, canned};

    fn answer(status: &str, body: &Value) -> String {
        let body = body.to_string();
        format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    fn panel(id: u64, author: &str) -> Value {
        json!({
            "id": id.to_string(),
            "author": { "id": author },
            "components": [{ "components": [{ "custom_id": render::REFRESH }] }]
        })
    }

    fn requests(seen: &Seen) -> Vec<String> {
        seen.lock()
            .unwrap()
            .iter()
            .map(|raw| raw.lines().next().unwrap().to_string())
            .collect()
    }

    #[tokio::test]
    async fn panel_recovery_reuses_only_the_id_and_retries_failed_reads() {
        let first_page = (101..=200).rev().map(|id| panel(id, "99")).collect();
        let (base, seen) = canned(vec![
            answer("403 Forbidden", &json!({})),
            answer("200 OK", &json!({ "id": "01" })),
            answer("200 OK", &json!({ "id": "1", "avatar": "old" })),
            answer("200 OK", &Value::Array(first_page)),
            answer("403 Forbidden", &json!({})),
            answer("200 OK", &json!([panel(100, "1")])),
            answer("200 OK", &json!({ "id": "1", "avatar": "new" })),
        ])
        .await;
        let media = Media::default();
        let first = Messages {
            rest: Arc::new(Rest::new(base, "token", None).unwrap()),
            now: 0,
            media: &media,
        };
        assert_eq!(
            first.find_panel("10", None).await.err().as_deref(),
            Some("HTTP 403")
        );
        assert_eq!(
            first.find_panel("10", None).await.err().as_deref(),
            Some("Discord did not identify the bot")
        );
        assert!(matches!(
            first.find_panel("10", None).await,
            Ok(Found::More(cursor)) if cursor == "101"
        ));

        // The next pass builds a new messenger, sharing the same REST client.
        let next = Messages { now: 1, ..first };
        assert_eq!(
            next.find_panel("10", Some("101")).await.err().as_deref(),
            Some("HTTP 403")
        );
        assert!(matches!(
            next.find_panel("10", Some("101")).await,
            Ok(Found::Message(id)) if id == "100"
        ));
        assert_eq!(next.rest.me().await.unwrap()["avatar"], "new");
        assert_eq!(
            requests(&seen),
            [
                "GET /api/users/@me HTTP/1.1",
                "GET /api/users/@me HTTP/1.1",
                "GET /api/users/@me HTTP/1.1",
                "GET /api/channels/10/messages?limit=100 HTTP/1.1",
                "GET /api/channels/10/messages?limit=100&before=101 HTTP/1.1",
                "GET /api/channels/10/messages?limit=100&before=101 HTTP/1.1",
                "GET /api/users/@me HTTP/1.1",
            ]
        );
    }

    #[tokio::test]
    async fn panel_recovery_uses_the_new_client_identity_after_rotation() {
        let (base, seen) = canned(vec![
            answer("200 OK", &json!({ "id": "1" })),
            answer("200 OK", &json!([panel(100, "1")])),
            answer("200 OK", &json!({ "id": "2" })),
            answer("200 OK", &json!([panel(100, "2")])),
        ])
        .await;
        let (other_base, other_seen) = canned(vec![
            answer("200 OK", &json!({ "id": "3" })),
            answer("200 OK", &json!([panel(100, "3")])),
        ])
        .await;
        let media = Media::default();
        for (base, token) in [
            (base.clone(), "token"),
            (base, "new-token"),
            (other_base, "new-token"),
        ] {
            let messages = Messages {
                rest: Arc::new(Rest::new(base, token, None).unwrap()),
                now: 0,
                media: &media,
            };
            assert!(matches!(
                messages.find_panel("10", None).await,
                Ok(Found::Message(id)) if id == "100"
            ));
        }
        let expected = [
            "GET /api/users/@me HTTP/1.1",
            "GET /api/channels/10/messages?limit=100 HTTP/1.1",
        ];
        assert_eq!(requests(&seen), expected.repeat(2));
        assert_eq!(requests(&other_seen), expected);
    }

    #[tokio::test]
    async fn panel_recovery_finds_refresh_inside_section_accessory() {
        let message = json!({
            "id": "100",
            "author": { "id": "1" },
            "components": [{
                "type": 17,
                "components": [{
                    "type": 9,
                    "components": [{ "type": 10, "content": "status" }],
                    "accessory": { "type": 2, "custom_id": render::REFRESH }
                }]
            }]
        });
        let (base, _seen) = canned(vec![
            answer("200 OK", &json!({ "id": "1" })),
            answer("200 OK", &json!([message])),
        ])
        .await;
        let media = Media::default();
        let messages = Messages {
            rest: Arc::new(Rest::new(base, "token", None).unwrap()),
            now: 0,
            media: &media,
        };
        assert!(matches!(
            messages.find_panel("10", None).await,
            Ok(Found::Message(id)) if id == "100"
        ));
    }
}
