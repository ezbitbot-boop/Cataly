//! Setup records its successful completion even if the hub is not running. The hub owns both
//! external effects: waking the existing ops panel and posting the greeting through the outbox.

use std::path::Path;
use std::sync::Arc;

use tokio::sync::Mutex;

use crate::config::Language;
use crate::jobs::Jobs;
use crate::jobs::event::{self, Emit, EventKind, Severity};
use crate::store::{Apply, MemoryWrite};
use crate::sys::fs::{read_private, write_atomic};
use crate::sys::now_ms;

const MARKER: &str = "setup-complete";
const SIGNAL: &[u8] = b"discord\n";
// Job names cannot begin with '@'. This is not the former onboarding consent record.
const JOB: &str = "@setup";

/// Whether a completed Discord setup has already asked the hub to greet.
pub(crate) fn registered(state_dir: &Path) -> Result<bool, String> {
    let marker = state_dir.join(MARKER);
    match read_private(&marker, 16).map_err(|e| e.to_string())? {
        None => Ok(false),
        Some(bytes) if bytes.as_slice() == SIGNAL => Ok(true),
        Some(_) => Err(format!(
            "{} is not a setup completion signal",
            marker.display()
        )),
    }
}

/// Records a confirmed setup for the current hub or its next start. Kept so a later setup does
/// not ask the owner to approve another greeting.
pub(crate) fn register(state_dir: &Path) -> Result<(), String> {
    write_atomic(&state_dir.join(MARKER), SIGNAL).map_err(|e| e.to_string())
}

#[derive(Default)]
pub(super) struct Completion(Mutex<bool>);

impl Completion {
    /// Startup and concurrent reloads serialize admission. A crash leaves either neither effect
    /// or both the dedup record and its outbox entry committed; only the router delivers it.
    pub(super) async fn apply(&self, jobs: &Jobs, state_dir: &Path) -> Result<(), String> {
        let mut committed = self.0.lock().await;
        if *committed || !registered(state_dir)? {
            return Ok(());
        }
        let ctx = jobs.ctx();
        let config = Arc::clone(&ctx.config.borrow());
        let Some(home) = config.discord.home() else {
            return Ok(());
        };
        let recorded = ctx
            .store
            .read(|r| r.memory(JOB, false))
            .await
            .map_err(|e| e.to_string())?;
        if recorded.is_empty() {
            let kind = EventKind::SetupCompleted;
            let notice = match (config.hub.language, config.lead.is_some()) {
                (Language::Korean, true) => "설정 완료, 여기에 말하면 됩니다",
                (Language::English, true) => "Setup complete. You can talk to me here.",
                (Language::Korean, false) => {
                    "Discord 연결 완료. 대화 모델이 없어 메시지는 대기합니다. OMP에서 로그인하고 기본 모델을 선택한 뒤 Cataly 설정을 다시 실행하세요."
                }
                (Language::English, false) => {
                    "Discord connected. Messages will wait until you set a chat model. Sign in to OMP, choose a default model, then run Cataly Setup again."
                }
            };
            let greeting = event::owner_post(
                Emit::new(kind, Severity::Info, false, "setup").with("notice", notice),
                &kind.default_wording(),
                Some(vec![format!(
                    "{}{home}",
                    crate::config::DISCORD_DESTINATION_PREFIX
                )]),
                &config,
                now_ms(),
            );
            jobs.stream()
                .apply(Apply {
                    memory: vec![MemoryWrite {
                        job: JOB.into(),
                        subject: "discord".into(),
                        condition: "greeting".into(),
                        dry: false,
                        value: Some("queued".into()),
                    }],
                    events: vec![greeting],
                    ..Apply::default()
                })
                .await
                .map_err(|e| e.to_string())?;
            jobs.wake_ops_panel();
        }
        *committed = true;
        Ok(())
    }
}
