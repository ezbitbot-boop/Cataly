//! Drives the Models panel through the Gateway and the private REST responses.

use std::time::Duration;

use serde_json::{Value, json};

use super::discord::{APP, FakeDiscord, Seen};

const WAIT: Duration = Duration::from_secs(30);
const EPHEMERAL: u64 = 1 << 6;

/// The owner and channel used by the model panel interactions.
pub struct ModelPanel<'a> {
    fake: &'a FakeDiscord,
    channel: &'a str,
    owner: &'a str,
}

impl<'a> ModelPanel<'a> {
    pub const fn new(fake: &'a FakeDiscord, channel: &'a str, owner: &'a str) -> Self {
        Self {
            fake,
            channel,
            owner,
        }
    }

    pub fn targets(&self, panel: &str) -> Value {
        let opened = callback(self.fake, || {
            self.fake
                .press(self.owner, self.channel, panel, "ops:model");
        });
        assert_eq!(opened.body["type"], 4, "{opened:?}");
        assert_private(&opened.body["data"]);
        let menu = self.fake.original(interaction_token(&opened)).unwrap();
        assert_eq!(component(&menu, "ops:model:target")["type"], 3);
        menu
    }

    pub fn choices(&self, menu: &Value, binding: &str) -> Value {
        let message = menu["id"].as_str().unwrap();
        let deferred = callback(self.fake, || {
            self.fake.interact(
                self.owner,
                self.channel,
                message,
                3,
                &target_selection(binding),
            );
        });
        choice_result(self.fake, menu, binding, &deferred)
    }

    pub fn manual_model(&self, choices: &Value, binding: &str, selector: &str) -> Value {
        let message = choices["id"].as_str().unwrap();
        let modal = callback(self.fake, || {
            self.fake.press(
                self.owner,
                self.channel,
                message,
                &format!("ops:model:type:{binding}"),
            );
        })
        .body;
        assert_eq!(modal["type"], 9, "{modal}");
        let data = &modal["data"];
        assert_eq!(data["custom_id"], format!("ops:model:submit:{binding}"));
        let label = &data["components"][0];
        assert_eq!(label["type"], 18);
        let input = &label["component"];
        assert_eq!(input["type"], 4);
        assert_eq!(input["custom_id"], "model");
        json!({"custom_id": data["custom_id"], "components": [{"type": 18,
            "component": {"type": 4, "custom_id": input["custom_id"], "value": selector}}]})
    }
}

/// Selects a session, opens its manual entry form, and returns the final private submission result.
pub fn apply_manual(
    fake: &FakeDiscord,
    ops_channel: &str,
    owner: &str,
    panel_id: &str,
    target_label: &str,
    selector: &str,
) -> Value {
    let panel = ModelPanel::new(fake, ops_channel, owner);
    let menu = panel.targets(panel_id);
    let binding = target_binding(&menu, target_label);
    let choices = panel.choices(&menu, binding);
    let data = panel.manual_model(&choices, binding, selector);
    let answer = callback(fake, || {
        fake.interact(
            owner,
            ops_channel,
            choices["id"].as_str().unwrap(),
            5,
            &data,
        );
    });
    submission_result(fake, &choices, &answer)
}

pub fn callback(fake: &FakeDiscord, send: impl FnOnce()) -> Seen {
    let before = fake.calls("POST", "/callback").len();
    send();
    fake.wait(WAIT, |f| {
        f.calls("POST", "/callback").into_iter().nth(before)
    })
}

pub fn component<'a>(message: &'a Value, custom_id: &str) -> &'a Value {
    message["components"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|row| row["components"].as_array().into_iter().flatten())
        .find(|part| part["custom_id"] == custom_id)
        .unwrap_or_else(|| panic!("missing {custom_id} in {message}"))
}

fn interaction_token(answer: &Seen) -> &str {
    answer.path.rsplit('/').nth(1).unwrap()
}

pub fn assert_private(message: &Value) {
    let flags = message["flags"].as_u64().unwrap_or_default();
    assert_ne!(flags & EPHEMERAL, 0, "message is not private: {message}");
}

pub fn target_binding<'a>(menu: &'a Value, label: &str) -> &'a str {
    component(menu, "ops:model:target")["options"]
        .as_array()
        .unwrap()
        .iter()
        .find(|option| option["label"] == label)
        .unwrap_or_else(|| panic!("missing session {label}: {menu}"))["value"]
        .as_str()
        .unwrap()
}

pub fn target_selection(binding: &str) -> Value {
    json!({"component_type": 3, "custom_id": "ops:model:target", "values": [binding]})
}

pub fn original_path(token: &str) -> String {
    format!("/webhooks/{APP}/{token}/messages/@original")
}

pub fn original_edit(fake: &FakeDiscord, answer: &Seen) -> Value {
    let token = interaction_token(answer);
    let path = original_path(token);
    let (edit, original) = fake.wait(WAIT, |f| {
        let edit = f
            .calls("PATCH", &path)
            .into_iter()
            .rev()
            .find(|request| request.path == path)?;
        let original = f.original(token)?;
        (original["content"] == edit.body["content"]
            && original["components"] == edit.body["components"])
            .then_some((edit, original))
    });
    assert!(
        edit.authorization.is_none(),
        "webhook uses its interaction token"
    );
    assert_private(&original);
    original
}

/// The result of a deferred target choice, with an unchanged source menu.
pub fn choice_result(fake: &FakeDiscord, menu: &Value, binding: &str, deferred: &Seen) -> Value {
    assert_eq!(deferred.body["type"], 5, "{deferred:?}");
    assert_eq!(deferred.body["data"]["flags"], EPHEMERAL, "{deferred:?}");
    let choices = original_edit(fake, deferred);
    assert_ne!(
        choices["id"], menu["id"],
        "the choices have their own message"
    );
    assert_eq!(
        component(&choices, &format!("ops:model:type:{binding}"))["type"],
        2
    );
    assert_eq!(
        fake.interaction_message(menu["id"].as_str().unwrap())
            .as_ref(),
        Some(menu)
    );
    choices
}

pub fn working_reply(answer: &Seen) {
    assert_eq!(answer.body["type"], 4, "{answer:?}");
    assert_eq!(answer.body["data"]["flags"], EPHEMERAL, "{answer:?}");
    assert!(
        answer.body["data"]["content"]
            .as_str()
            .is_some_and(|content| !content.is_empty()),
        "{answer:?}"
    );
}

/// The final submission result, with a separate acknowledgement and unchanged source choices.
pub fn submission_result(fake: &FakeDiscord, picker: &Value, answer: &Seen) -> Value {
    let picker_id = picker["id"].as_str().unwrap();
    working_reply(answer);
    let result = original_edit(fake, answer);
    assert_ne!(result["id"], picker["id"], "the reply has its own message");
    assert_ne!(result["content"], answer.body["data"]["content"]);
    assert_eq!(result["components"], json!([]));
    assert_eq!(
        fake.interaction_message(picker_id).as_ref(),
        Some(picker),
        "the source picker is still available"
    );
    result
}
