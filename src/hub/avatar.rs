//! `avatar.set`: the bot's avatar and the application's icon from an image the owner attached to
//! his own Discord message (issue #278).
//!
//! Cataly names no address. It names the owner's message ([`super::owner::word`]); the hub reads
//! that message from Discord, accepts it only as the owner's own (the relay's owner gate, applied to
//! Discord's answer), takes the one image attachment from that answer and downloads it only from
//! Discord's CDN, checking the address of the first request and of every redirect. The whole
//! operation has one deadline, which the bridge's wait for this op exceeds; a late finish cancels
//! the download. The images go through setup's [`set_images`] and `discord-profile.json`, marked as
//! the owner's choice so `cataly setup` keeps them.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde_json::Value;

use super::Hub;
use super::owner::Word;
use crate::cli::setup_discord::{Image, Stopped, set_images};
use crate::relay::discord::Snowflake;
use crate::relay::discord::types::{Gate, gate};
use crate::relay::http::{self, Base};

/// The hosts Discord serves attachments from.
const CDN_HOSTS: [&str; 2] = ["cdn.discordapp.com", "media.discordapp.net"];
/// The largest image taken.
const IMAGE_MAX: usize = 10 * 1024 * 1024;
/// How long the whole operation may take: reading the message, downloading, setting the images.
pub(crate) const WAIT: Duration = Duration::from_secs(90);
/// How long the bridge waits for the op: past [`WAIT`], so the hub's own answer arrives first.
pub(crate) const BRIDGE_WAIT_MS: u64 = 100_000;

/// Sets the avatar and icon from the image attached to the owner's message `word`.
pub(crate) async fn set(hub: &Hub, word: &Word) -> Result<String, String> {
    if word.relay != "discord" {
        return Err(
            "the avatar comes from a Discord message; ask the owner to attach the image there"
                .into(),
        );
    }
    let writing = AtomicBool::new(false);
    within(WAIT, &writing, run(hub, word, &writing)).await
}

/// `work` under one deadline. Past it the work is dropped, which cancels its download or request;
/// `writing` says whether a change at Discord had begun, which leaves its outcome unknown.
async fn within<T>(
    wait: Duration,
    writing: &AtomicBool,
    work: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    match tokio::time::timeout(wait, work).await {
        Ok(done) => done,
        Err(_) if writing.load(Ordering::SeqCst) => Err(format!(
            "no answer within {} s once the change at Discord had begun, so the avatar and the icon \
             may or may not be set. Do not repeat this op: ask the owner to look at the bot's profile \
             first (`cataly setup` shows what is set).",
            wait.as_secs()
        )),
        Err(_) => Err(format!(
            "no answer within {} s before anything was changed; nothing changed. Ask the owner \
             whether to try again.",
            wait.as_secs()
        )),
    }
}

async fn run(hub: &Hub, word: &Word, writing: &AtomicBool) -> Result<String, String> {
    let config = hub.config();
    let owner = config
        .discord
        .owner
        .ok_or("no [discord] owner is configured")?;
    let rest = hub
        .discord_rest()
        .ok_or("the avatar needs the Discord intake, which is not working")?;
    let (room, message) = (
        Snowflake::parse(&word.room),
        Snowflake::parse(&word.message),
    );
    let (Some(room), Some(message)) = (room, message) else {
        return Err(format!("{} is not a Discord message", word.tag()));
    };
    let raw = rest
        .message(room, message)
        .await
        .map_err(|e| format!("reading the owner's message from Discord failed: {e}"))?;
    let url = attachment(&raw, owner, message)?;
    let api = config.discord.api_base.clone();
    let bytes = http::download_from(&url, IMAGE_MAX, |base| from_discord(base, api.as_ref()))
        .await
        .map_err(|e| format!("downloading the attachment failed: {e}"))?;
    let mime = sniff(&bytes)?;
    let me = rest
        .me()
        .await
        .map_err(|e| format!("Discord did not answer for the bot account: {e}"))?;
    let images = [
        Image {
            field: "avatar",
            bytes: &bytes,
            mime,
        },
        Image {
            field: "icon",
            bytes: &bytes,
            mime,
        },
    ];
    super::owner::once(&hub.store, word, "avatar.set").await?;
    writing.store(true, Ordering::SeqCst);
    match set_images(&rest, &me, &hub.paths.state_dir, &images, true).await {
        Ok(()) => Ok(
            "the avatar and the application icon are set from the owner's image and \
                      recorded, so `cataly setup` keeps them"
                .into(),
        ),
        Err(stopped) => Err(failure(&stopped)),
    }
}

/// An attachment address Discord's own answer gave: Discord's CDN over TLS, or, under the test
/// override `[discord] api_base`, that one address.
fn from_discord(base: &Base, api: Option<&Base>) -> bool {
    (base.is_tls()
        && base.port() == 443
        && CDN_HOSTS
            .iter()
            .any(|h| base.host().eq_ignore_ascii_case(h)))
        || api.is_some_and(|api| api.same_origin(base))
}

/// The address of the one image attached to `raw`, which must be the owner's own message `message`
/// as Discord answered for it.
fn attachment(raw: &Value, owner: Snowflake, message: Snowflake) -> Result<String, String> {
    let shown = message.to_string();
    if raw.get("id").and_then(Value::as_str) != Some(shown.as_str())
        || gate(raw, owner) != Gate::Owner
    {
        return Err("Discord does not show that as a message the owner wrote".into());
    }
    let images: Vec<&Value> = raw
        .get("attachments")
        .and_then(Value::as_array)
        .map_or_default(|list| list.iter().filter(|a| is_image(a)).collect());
    let [one] = images.as_slice() else {
        return Err(format!(
            "the message has {} image attachments: ask the owner to attach exactly one JPEG, PNG or \
             GIF image to a message with words of his own",
            images.len()
        ));
    };
    if one
        .get("size")
        .and_then(Value::as_u64)
        .is_none_or(|n| n > IMAGE_MAX as u64)
    {
        return Err("the image is larger than 10 MiB or has no size".into());
    }
    one.get("url")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| "the attachment has no address".into())
}

/// Whether the attachment was uploaded as a JPEG, PNG or GIF: by the type it was uploaded with
/// (`original_content_type`; Discord's web client labels `content_type` with its WebP preview), else
/// its type, else its file name.
fn is_image(attachment: &Value) -> bool {
    let kind = ["original_content_type", "content_type"]
        .iter()
        .find_map(|k| {
            attachment
                .get(*k)
                .and_then(Value::as_str)
                .and_then(|v| v.split(';').next())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
    let name = attachment
        .get("filename")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_lowercase();
    match kind {
        Some(kind) => ["image/jpeg", "image/png", "image/gif"]
            .iter()
            .any(|expected| kind.eq_ignore_ascii_case(expected)),
        None => [".jpg", ".jpeg", ".png", ".gif"]
            .iter()
            .any(|ext| name.ends_with(ext)),
    }
}

/// The type of an image by its first bytes: JPEG, PNG or GIF; anything else is refused and named by
/// what it looks like.
fn sniff(bytes: &[u8]) -> Result<&'static str, String> {
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Ok("image/jpeg");
    }
    if bytes.starts_with(&[0x89, 0x50, 0x4E, 0x47]) {
        return Ok("image/png");
    }
    if bytes.starts_with(b"GIF8") {
        return Ok("image/gif");
    }
    let looks = if bytes.get(..4) == Some(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        "a WebP image"
    } else if bytes.starts_with(b"BM") {
        "a BMP image"
    } else if bytes.starts_with(b"%PDF") {
        "a PDF document"
    } else if bytes.is_empty() {
        "an empty file"
    } else {
        "data that is not a JPEG, PNG or GIF image"
    };
    Err(format!(
        "the attachment looks like {looks}; the avatar must be a JPEG, PNG or GIF image"
    ))
}

/// What Cataly tells the owner when setting the images stopped. An uncertain answer is told as
/// uncertain: the change may have happened, so nothing says "nothing changed" and nothing invites a
/// blind retry.
fn failure(stopped: &Stopped) -> String {
    let (field, done, error, unrecorded) = match stopped {
        Stopped::Record(why) => {
            return format!(
                "the avatar and the icon are set, but recording them failed ({why}); `cataly setup` \
                 may replace them with Cataly's own until it is fixed"
            );
        }
        Stopped::Discord {
            field,
            done,
            error,
            unrecorded,
        } => (field, done, error, unrecorded),
    };
    let what = if *field == "icon" {
        "the application icon"
    } else {
        "the bot's avatar"
    };
    let kept = if done.is_empty() {
        String::new()
    } else {
        format!(
            " {} {} set and recorded.",
            done.join(" and "),
            if done.len() == 1 { "is" } else { "are" }
        )
    };
    let record = unrecorded.as_ref().map_or_default(|why| {
        format!(" It could not be recorded ({why}), so `cataly setup` may replace it.")
    });
    if error.uncertain {
        format!(
            "Discord did not confirm the change of {what} ({error}): it may or may not have \
             happened.{kept}{record} Do not repeat this op; ask the owner to look at the bot's \
             profile first (`cataly setup` shows what is set)."
        )
    } else if done.is_empty() {
        format!("Discord refused the change of {what}, so nothing changed: {error}")
    } else {
        format!(
            "Partly applied:{kept}{record} Discord refused the change of {what} ({error}). Tell \
             the owner; the application icon can also be set in the developer portal."
        )
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;
    use crate::relay::discord::RestError;

    const OWNER: &str = "100000000000000001";

    fn owner() -> Snowflake {
        Snowflake::parse(OWNER).unwrap()
    }

    fn message(author: &str, attachments: &Value) -> Value {
        json!({ "id": "200000000000000002", "type": 0, "content": "use this", "author": { "id": author },
                "attachments": attachments })
    }

    fn png(name: &str, url: &str) -> Value {
        json!({ "filename": name, "url": url, "size": 10, "content_type": "image/png" })
    }

    #[test]
    fn only_the_owners_own_message_with_one_image_gives_an_address() {
        let id = Snowflake::parse("200000000000000002").unwrap();
        let one = json!([png("a.png", "https://cdn.discordapp.com/a.png")]);
        assert_eq!(
            attachment(&message(OWNER, &one), owner(), id).unwrap(),
            "https://cdn.discordapp.com/a.png"
        );
        let stranger = attachment(&message("400000000000000077", &one), owner(), id).unwrap_err();
        assert!(stranger.contains("owner wrote"), "{stranger}");
        let other = Snowflake::parse("200000000000000009").unwrap();
        assert!(attachment(&message(OWNER, &one), owner(), other).is_err());
        let mut bot = message(OWNER, &one);
        bot["author"]["bot"] = json!(true);
        assert!(attachment(&bot, owner(), id).is_err());
        let two = json!([png("a.png", "https://x/a"), png("b.png", "https://x/b")]);
        assert!(
            attachment(&message(OWNER, &two), owner(), id)
                .unwrap_err()
                .contains("2 image")
        );
        let none = json!([{ "filename": "a.txt", "url": "https://x/a", "size": 1, "content_type": "text/plain" }]);
        assert!(
            attachment(&message(OWNER, &none), owner(), id)
                .unwrap_err()
                .contains("0 image")
        );
        let big = json!([{ "filename": "a.png", "url": "https://x/a", "size": 11 * 1024 * 1024, "content_type": "image/png" }]);
        assert!(
            attachment(&message(OWNER, &big), owner(), id)
                .unwrap_err()
                .contains("10 MiB")
        );
    }

    /// Discord's web client now labels an uploaded PNG `image/webp` in `content_type` (its preview
    /// format) and keeps the uploaded type in `original_content_type`; the CDN serves the original
    /// bytes. Seen on real Discord, 2026-12-02.
    #[test]
    fn the_uploaded_type_counts_over_discords_preview_type() {
        let id = Snowflake::parse("200000000000000002").unwrap();
        let relabelled = json!([{ "filename": "a.png", "url": "https://cdn.discordapp.com/a.png", "size": 518,
            "content_type": "image/webp", "original_content_type": "image/png" }]);
        assert_eq!(
            attachment(&message(OWNER, &relabelled), owner(), id).unwrap(),
            "https://cdn.discordapp.com/a.png"
        );
        let webp = json!([{ "filename": "a.webp", "url": "https://x/a", "size": 518,
            "content_type": "image/webp", "original_content_type": "image/webp" }]);
        assert!(
            attachment(&message(OWNER, &webp), owner(), id)
                .unwrap_err()
                .contains("0 image")
        );
    }

    #[test]
    fn only_discords_cdn_over_tls_or_the_test_address_may_be_fetched() {
        let base = |url: &str| Base::parse(url).unwrap();
        for url in [
            "https://cdn.discordapp.com",
            "https://media.discordapp.net",
            "https://CDN.discordapp.com:443",
        ] {
            assert!(from_discord(&base(url), None), "{url}");
        }
        for url in [
            "https://example.com",
            "https://cdn.discordapp.com.evil.test",
            "https://evil.cdn.discordapp.com",
            "http://127.0.0.1:9",
            "http://localhost:9",
        ] {
            assert!(!from_discord(&base(url), None), "{url}");
        }
        let api = base("http://127.0.0.1:4000");
        assert!(from_discord(&base("http://127.0.0.1:4000"), Some(&api)));
        assert!(!from_discord(&base("http://127.0.0.1:4001"), Some(&api)));
        assert!(!from_discord(&base("http://localhost:4000"), Some(&api)));
    }

    #[test]
    fn from_discord_requires_port_443_on_cdn_hosts() {
        let base = |url: &str| Base::parse(url).unwrap();
        assert!(from_discord(&base("https://cdn.discordapp.com"), None));
        assert!(!from_discord(
            &base("https://cdn.discordapp.com:8443"),
            None
        ));
    }

    #[test]
    fn is_image_normalizes_mime_parameters_whitespace_and_case() {
        assert!(is_image(&serde_json::json!({
            "content_type": " Image/PNG; charset=utf-8 "
        })));
        assert!(is_image(&serde_json::json!({
            "original_content_type": "  ",
            "content_type": "image/jpeg"
        })));
        assert!(is_image(&serde_json::json!({
            "original_content_type": "",
            "filename": "avatar.jpg"
        })));
        assert!(!is_image(&serde_json::json!({
            "content_type": "text/plain; charset=utf-8",
            "filename": "avatar.png"
        })));
    }

    #[test]
    fn the_bridge_waits_for_the_op_past_the_hubs_own_deadline() {
        let bridge = crate::hub::tool::definition(crate::omp::tools::LEAD_BRIDGE.name)["op_timeout_ms"]
            ["avatar.set"]
            .as_u64()
            .unwrap();
        assert_eq!(bridge, BRIDGE_WAIT_MS);
        assert!(Duration::from_millis(bridge) > WAIT);
    }

    #[test]
    fn images_are_told_by_their_first_bytes() {
        assert_eq!(sniff(&[0xFF, 0xD8, 0xFF, 0xE0]), Ok("image/jpeg"));
        assert_eq!(sniff(&[0x89, 0x50, 0x4E, 0x47, 0x0D]), Ok("image/png"));
        assert_eq!(sniff(b"GIF89a.."), Ok("image/gif"));
        for (bytes, named) in [
            (&b"RIFF\0\0\0\0WEBPVP8 "[..], "WebP"),
            (b"%PDF-1.7", "PDF"),
            (b"", "empty"),
            (b"<html>sign in</html>", "not a JPEG"),
        ] {
            let why = sniff(bytes).unwrap_err();
            assert!(
                why.contains(named) && why.contains("JPEG, PNG or GIF"),
                "{why}"
            );
        }
    }

    fn refused(status: Option<u16>, uncertain: bool) -> RestError {
        RestError {
            status,
            code: None,
            why: "scripted".into(),
            uncertain,
        }
    }

    /// An uncertain answer is told as uncertain: never "nothing changed", never a retry.
    #[test]
    fn an_uncertain_change_is_not_called_unchanged_and_no_retry_is_suggested() {
        let uncertain = failure(&Stopped::Discord {
            field: "avatar",
            done: Vec::new(),
            error: refused(Some(503), true),
            unrecorded: None,
        });
        assert!(uncertain.contains("may or may not"), "{uncertain}");
        assert!(uncertain.contains("Do not repeat"), "{uncertain}");
        assert!(!uncertain.contains("nothing changed"), "{uncertain}");
        let late = failure(&Stopped::Discord {
            field: "icon",
            done: vec!["avatar"],
            error: refused(None, true),
            unrecorded: None,
        });
        assert!(late.contains("avatar is set and recorded"), "{late}");
        assert!(
            late.contains("may or may not") && late.contains("application icon"),
            "{late}"
        );
        let plain = failure(&Stopped::Discord {
            field: "avatar",
            done: Vec::new(),
            error: refused(Some(400), false),
            unrecorded: None,
        });
        assert!(plain.contains("nothing changed"), "{plain}");
        let partly = failure(&Stopped::Discord {
            field: "icon",
            done: vec!["avatar"],
            error: refused(Some(400), false),
            unrecorded: None,
        });
        assert!(partly.contains("Partly applied"), "{partly}");
    }

    /// A server that answers the headers and then stops mid-body is cut off at the deadline: the
    /// download is dropped, so the server sees its connection closed, and the op says whether a
    /// change at Discord had begun.
    #[tokio::test]
    async fn a_stalled_download_ends_at_the_deadline_and_its_connection_is_closed() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 1024];
            let _ = socket.read(&mut request).await.unwrap();
            socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 1000\r\n\r\nGIF89a")
                .await
                .unwrap();
            // The client never gets the other 994 bytes; it must hang up at its deadline.
            let mut rest = Vec::new();
            socket.read_to_end(&mut rest).await.unwrap();
        });
        let api = Base::parse(&format!("http://127.0.0.1:{port}")).unwrap();
        let url = format!("http://127.0.0.1:{port}/stall.gif");
        let writing = AtomicBool::new(false);
        let started = std::time::Instant::now();
        let why = within(Duration::from_millis(400), &writing, async {
            http::download_from(&url, IMAGE_MAX, |b| from_discord(b, Some(&api))).await
        })
        .await
        .unwrap_err();
        assert!(why.contains("nothing changed"), "{why}");
        assert!(started.elapsed() < Duration::from_secs(5));
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("the download was cancelled, so the server saw its connection close")
            .unwrap();

        writing.store(true, Ordering::SeqCst);
        let why = within(Duration::from_millis(50), &writing, async {
            std::future::pending::<Result<(), String>>().await
        })
        .await
        .unwrap_err();
        assert!(
            why.contains("may or may not be set") && why.contains("Do not repeat"),
            "{why}"
        );
    }

    /// A redirect that leaves the allowed address is refused before any request to it.
    #[tokio::test]
    async fn a_redirect_off_discord_is_refused_without_a_request_to_it() {
        let elsewhere = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let elsewhere_port = elsewhere.local_addr().unwrap().port();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 1024];
            let _ = socket.read(&mut request).await.unwrap();
            let redirect = format!(
                "HTTP/1.1 302 Found\r\nlocation: http://127.0.0.1:{elsewhere_port}/inside\r\ncontent-length: 0\r\n\r\n"
            );
            socket.write_all(redirect.as_bytes()).await.unwrap();
        });
        let api = Base::parse(&format!("http://127.0.0.1:{port}")).unwrap();
        let url = format!("http://127.0.0.1:{port}/a.png");
        let why = http::download_from(&url, IMAGE_MAX, |b| from_discord(b, Some(&api)))
            .await
            .unwrap_err();
        assert!(why.contains("download may reach"), "{why}");
        let reached = tokio::time::timeout(Duration::from_millis(300), elsewhere.accept()).await;
        assert!(reached.is_err(), "nothing connected to the redirect target");
    }
}
