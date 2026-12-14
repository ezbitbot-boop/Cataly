//! Validate that the broker's current account and its unrefreshed token agree.

use std::fmt;
use std::marker::PhantomData;

use serde::de::{MapAccess, Visitor, value::MapAccessDeserializer};
use serde::{Deserialize, Deserializer};

const MAX_TOKEN_BYTES: usize = 32 * 1024;
const INVALID_LOGIN: &str = "Invalid Codex managed login";

// Intentionally not Debug. These strings go only into sensitive headers and the voice
// parser's reflection filter, never into errors or diagnostics.
pub(super) struct Login {
    pub(super) token: String,
    pub(super) account: String,
}

impl Login {
    pub(super) fn reflected_in(&self, value: &str) -> bool {
        value.contains(self.token.as_str()) || value.contains(self.account.as_str())
    }
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Account {
    // Only an explicit null means signed out. A missing field is a malformed response.
    #[serde(rename = "account", deserialize_with = "Deserialize::deserialize")]
    managed: Option<Object<ManagedAccount>>,
    requires_openai_auth: bool,
    workspace_routing: Option<Object<WorkspaceRouting>>,
    user_id: Option<String>,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ManagedAccount {
    #[serde(rename = "type")]
    _kind: ChatGpt,
    plan_type: String,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    email: Option<String>,
    workspace_name: Option<String>,
}

#[derive(Deserialize, PartialEq, Eq)]
enum ChatGpt {
    #[serde(rename = "chatgpt")]
    Managed,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct WorkspaceRouting {
    backend_origin: String,
    account_routing_override: Option<String>,
    chatgpt_account_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AuthStatus {
    #[serde(rename = "authMethod")]
    _method: ChatGpt,
    auth_token: String,
    requires_openai_auth: bool,
}

impl AuthStatus {
    pub(super) fn into_token(self) -> Result<String, &'static str> {
        if self.requires_openai_auth {
            Ok(self.auth_token)
        } else {
            Err(INVALID_LOGIN)
        }
    }
}

#[derive(Deserialize)]
struct Claims {
    exp: u64,
    #[serde(rename = "https://api.openai.com/auth")]
    auth: Object<AccountClaim>,
    #[serde(rename = "https://api.openai.com/profile")]
    profile: Option<Object<ProfileClaim>>,
}

#[derive(Deserialize)]
struct AccountClaim {
    chatgpt_account_id: String,
    chatgpt_user_id: Option<String>,
}

#[derive(Deserialize)]
struct ProfileClaim {
    email: Option<String>,
}

impl Account {
    pub(super) fn signed_in(&self) -> Result<bool, &'static str> {
        if !self.requires_openai_auth {
            return Err(INVALID_LOGIN);
        }
        let Some(Object(managed)) = &self.managed else {
            if self.workspace_routing.is_some() || self.user_id.is_some() {
                return Err(INVALID_LOGIN);
            }
            return Ok(false);
        };
        if !matches!(
            managed.plan_type.as_str(),
            "go" | "plus"
                | "pro"
                | "prolite"
                | "promax"
                | "team"
                | "business"
                | "enterprise"
                | "edu"
                | "edu_plus"
                | "edu_pro"
                | "ent26"
                | "self_serve_business_prolite"
                | "enterprise_cbp_automation"
                | "sci"
                | "sci_plus"
        ) {
            return Err("A ChatGPT subscription is required");
        }
        if let Some(Object(route)) = &self.workspace_routing {
            if !matches!(
                route.account_routing_override.as_deref(),
                None | Some("NO_CONSTRAINT")
            ) {
                return Err("The Codex workspace requires account routing");
            }
            if !route
                .backend_origin
                .split_once("://")
                .is_some_and(|(scheme, host)| {
                    scheme.eq_ignore_ascii_case("https")
                        && matches!(host, "chatgpt.com" | "chatgpt.com/")
                })
            {
                return Err("The Codex workspace requires a different backend origin");
            }
        }
        Ok(true)
    }

    pub(super) fn login(&self, token: String, now: u64) -> Result<Login, &'static str> {
        let Object(managed) = self.managed.as_ref().ok_or(INVALID_LOGIN)?;
        let claims = token_claims(&token).ok_or(INVALID_LOGIN)?;
        let Object(identity) = claims.auth;
        let account = identity.chatgpt_account_id;
        let routed = self
            .workspace_routing
            .as_ref()
            .is_none_or(|route| route.0.chatgpt_account_id == account);
        let same_user = agrees(
            self.user_id.as_deref(),
            identity.chatgpt_user_id.as_deref(),
            str::eq,
        );
        let same_email = agrees(
            managed.email.as_deref(),
            claims
                .profile
                .as_ref()
                .and_then(|profile| profile.0.email.as_deref()),
            |a, b| a.to_lowercase() == b.to_lowercase(),
        );
        if claims.exp <= now
            || account.len() > 128
            || !valid_identifier(&account)
            || !routed
            || !same_user
            || !same_email
        {
            return Err("The Codex managed login is expired or does not match the active account");
        }
        // This is a local consistency check, not JWT verification or entitlement. The provider
        // still validates both when Cataly makes the subscription offer.
        Ok(Login { token, account })
    }
}

fn agrees(a: Option<&str>, b: Option<&str>, equal: impl FnOnce(&str, &str) -> bool) -> bool {
    a.zip(b)
        .is_none_or(|(a, b)| a.is_empty() || b.is_empty() || equal(a, b))
}

fn token_claims(token: &str) -> Option<Claims> {
    if token.len() > MAX_TOKEN_BYTES {
        return None;
    }
    let mut parts = token.split('.');
    let (Some(header), Some(payload), Some(signature), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    if ![header, payload, signature]
        .into_iter()
        .all(valid_identifier)
    {
        return None;
    }
    // Adapt base64url without padding to Cataly's strict standard decoder.
    let padding = (4 - payload.len() % 4) % 4;
    if padding == 3 {
        return None;
    }
    let mut standard = String::with_capacity(payload.len() + padding);
    standard.extend(payload.chars().map(|c| match c {
        '-' => '+',
        '_' => '/',
        c => c,
    }));
    standard.extend(std::iter::repeat_n('=', padding));
    let bytes = crate::sys::base64::decode(&standard)?;
    let Object(claims) = serde_json::from_slice(&bytes).ok()?;
    Some(claims)
}

pub(super) fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

/// A named JSON object (derived structs alone also accept positional arrays).
#[derive(PartialEq, Eq)]
pub(super) struct Object<T>(pub(super) T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct OnlyObject<T>(PhantomData<T>);

        impl<'de, T: Deserialize<'de>> Visitor<'de> for OnlyObject<T> {
            type Value = Object<T>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a named JSON object")
            }

            fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<Self::Value, M::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(Object)
            }
        }

        deserializer.deserialize_map(OnlyObject(PhantomData))
    }
}
