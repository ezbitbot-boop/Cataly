//! The owner's stop word (`[cataly] stop_words`, DISC-IN req. 43a): what a stop aims at, when it
//! may act, and the reply that says what came of it. The pipeline records the message and acts.

use crate::sys::secrets;

/// A stop word acts only within this long of its sending, in milliseconds.
const FRESH_MS: u64 = 60_000;

/// Whether a stop word sent at `sent_ms` (the platform's own time; `None`: unknown) may still act
/// at `now_ms`. However it arrives (live, caught up after a lost connection, redelivered), a stop
/// carries its sending time; [`meant`] then holds it to a turn already running when it was sent.
pub(crate) fn fresh(sent_ms: Option<i64>, now_ms: i64) -> bool {
    sent_ms.is_some_and(|sent| now_ms.abs_diff(sent) <= FRESH_MS)
}

/// What a stop word sent at `sent_ms` does to a session whose turn started at `turn` (`None`:
/// none runs): it stops only a turn that was already running when the owner sent it. A turn that
/// started later (after a restart, behind a held message) is not the one he meant. No slack is
/// given for the platform's clock against this machine's: a turn that began just as the stop was
/// sent may be refused, and the reply asks to send it again, but a later turn is never stopped.
pub(crate) fn meant(turn: Option<i64>, sent_ms: i64) -> Result<i64, Refusal> {
    match turn {
        Some(started) if started <= sent_ms => Ok(started),
        Some(_) => Err(Refusal::Newer),
        None => Err(Refusal::Idle),
    }
}

/// The turn a stop word aims at, fixed when it is taken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Aim {
    /// Cataly's turn that started at this time.
    Lead(i64),
    /// The work session's turn that started at this time.
    Work(String, i64),
    /// Nothing is stopped; the reply says why.
    None(Option<String>, Refusal),
}

/// Why a stop word stopped nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// Sent more than a minute ago, or when is unknown.
    Late,
    /// No turn was running (or the one it meant ended), or the session is not live.
    Idle,
    /// The turn running started after the stop was sent.
    Newer,
    /// The abort went out but OMP did not confirm the turn ended.
    Unconfirmed,
    /// The session refused, or the room's owner could not be read: in its own words.
    Session(String),
}

impl Refusal {
    pub(crate) fn why(&self) -> String {
        match self {
            Self::Late => "read late".into(),
            Self::Idle => "nothing running".into(),
            Self::Newer => "the turn running started after the stop was sent".into(),
            Self::Unconfirmed => "stop unconfirmed".into(),
            Self::Session(why) => secrets::mask_all(why),
        }
    }
}

/// What an interrupt's answer means for the stop: the terminal runtime answers `idle` when it had
/// nothing to stop, headless OMP a refusal; an abort sent but not confirmed is neither.
pub(crate) fn outcome(result: Result<String, String>) -> Result<(), Refusal> {
    match result {
        Ok(said) if said.trim().eq_ignore_ascii_case("idle") => Err(Refusal::Idle),
        Ok(_) => Ok(()),
        Err(why) => {
            let trimmed = why.trim();
            if trimmed == crate::host::NOTHING_TO_INTERRUPT
                || trimmed == "no Cataly session is running"
                || trimmed == "the work session is not live"
            {
                Err(Refusal::Idle)
            } else if trimmed.starts_with("abort sent") {
                Err(Refusal::Unconfirmed)
            } else {
                Err(Refusal::Session(why))
            }
        }
    }
}

/// The reply to a stop word, in the owner's language: what was stopped, or why nothing was.
pub(crate) fn reply(work: Option<&str>, outcome: &Result<(), Refusal>, english: bool) -> String {
    let who = match (work, english) {
        (Some(key), true) => format!("work session {key}"),
        (Some(key), false) => format!("작업 세션 {key}"),
        (None, _) => "Cataly".into(),
    };
    match (outcome, english) {
        (Ok(()), true) => format!("⏹ Stopped {who}'s current turn."),
        (Ok(()), false) => format!("⏹ {who}의 지금 턴을 멈췄습니다."),
        (Err(Refusal::Late), true) => {
            "Nothing stopped: this message reached me over a minute after you sent it. Send it again to stop now."
                .into()
        }
        (Err(Refusal::Late), false) => {
            "멈추지 않았습니다: 이 메시지를 보낸 지 1분이 넘어서야 받았습니다. 지금 멈추려면 다시 보내 주세요."
                .into()
        }
        (Err(Refusal::Idle), true) => format!("Nothing to stop: {who} is not in a turn."),
        (Err(Refusal::Idle), false) => format!("멈출 것이 없습니다: {who}는 지금 턴이 없습니다."),
        (Err(Refusal::Newer), true) => format!(
            "Nothing stopped: {who}'s current turn started after this message. Send it again to stop it."
        ),
        (Err(Refusal::Newer), false) => format!(
            "멈추지 않았습니다: {who}의 지금 턴은 이 메시지 뒤에 시작됐습니다. 멈추려면 다시 보내 주세요."
        ),
        (Err(Refusal::Unconfirmed), true) => {
            format!("Asked {who} to stop; OMP has not confirmed the turn ended.")
        }
        (Err(Refusal::Unconfirmed), false) => {
            format!("{who}에 멈춤을 보냈지만 턴이 끝났는지 OMP가 확인해 주지 않았습니다.")
        }
        (Err(reason @ Refusal::Session(_)), true) => {
            format!("Nothing stopped ({who}): {}", reason.why())
        }
        (Err(reason @ Refusal::Session(_)), false) => {
            format!("멈추지 않았습니다({who}): {}", reason.why())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_stop_sent_just_now_acts() {
        let now = 1_800_000_000_000;
        assert!(fresh(Some(now - 5_000), now));
        assert!(!fresh(None, now), "no sending time");
        assert!(
            !fresh(Some(now - 3_600_000), now),
            "redelivered an hour later"
        );
        assert!(!fresh(Some(now + 3_600_000), now), "a clock far off");
    }

    #[test]
    fn a_stop_aims_only_at_a_turn_already_running_when_sent() {
        let sent = 1_800_000_000_000;
        assert_eq!(meant(Some(sent - 60_000), sent), Ok(sent - 60_000));
        assert_eq!(meant(Some(sent), sent), Ok(sent));
        assert_eq!(
            meant(Some(sent + 1), sent),
            Err(Refusal::Newer),
            "a turn after the stop"
        );
        assert_eq!(meant(Some(sent + 10_000), sent), Err(Refusal::Newer));
        assert_eq!(meant(None, sent), Err(Refusal::Idle));
    }

    #[test]
    fn interrupt_answers_are_told_apart() {
        assert_eq!(outcome(Ok("interrupted".into())), Ok(()));
        assert_eq!(outcome(Ok("idle".into())), Err(Refusal::Idle));
        assert_eq!(
            outcome(Err(crate::host::NOTHING_TO_INTERRUPT.into())),
            Err(Refusal::Idle)
        );
        assert_eq!(
            outcome(Err("abort sent, stop unconfirmed".into())),
            Err(Refusal::Unconfirmed)
        );
        assert_eq!(
            outcome(Err("abort sent, outcome unknown".into())),
            Err(Refusal::Unconfirmed)
        );
        assert_eq!(
            outcome(Err("busy".into())),
            Err(Refusal::Session("busy".into()))
        );
        assert!(
            reply(Some("w-1"), &Ok(()), false).contains("작업 세션 w-1의 지금 턴을 멈췄습니다")
        );
        assert!(reply(None, &Err(Refusal::Unconfirmed), true).contains("not confirmed"));
    }

    #[test]
    fn stop_handles_extreme_timestamps_masks_why_and_trims_outcomes() {
        assert!(!fresh(Some(i64::MIN), 1_800_000_000_000));
        assert!(!fresh(Some(i64::MAX), -1_000));

        crate::sys::secrets::learn("stop-unit-secret-token");
        let why = Refusal::Session("failed: stop-unit-secret-token".into()).why();
        assert!(!why.contains("stop-unit-secret-token"), "{why}");
        assert!(why.contains(crate::sys::secrets::MASK), "{why}");

        assert_eq!(outcome(Ok(" IDLE \n".into())), Err(Refusal::Idle));
        assert_eq!(
            outcome(Err(" abort sent, waiting ".into())),
            Err(Refusal::Unconfirmed)
        );
    }
}
