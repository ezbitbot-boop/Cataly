//! The setup timer paints observations only; no disk, network or child waits on this thread.
use std::sync::mpsc::Receiver;
use std::time::Instant;

use super::{
    ARGUMENTS, CONTENT, FIXTURE, HIDDEN, KOREAN, LEFT, Label, Mode, Session, Stage, Wizard, button,
    co, gui, label, newer_setup, point, show, surface, tr, win,
};
use crate::status::{Action, Progress, Report};
use winsafe::prelude::*;

pub(super) struct Monitor {
    pub(super) prepare: gui::CheckBox,
    again: gui::Button,
    configure: gui::Button,
    headline: gui::Label,
    explanation: gui::Label,
    footnote: gui::Label,
    pub(super) updates: Option<Receiver<Progress>>,
    pub(super) version: Option<String>,
    pub(super) report: Option<Report>,
    pub(super) fresh: Option<bool>,
    pub(super) prepared: bool,
    pub(super) completed: bool,
    stage: Option<Progress>,
    pub(super) since: Instant,
    last: Instant,
    seconds: Option<u64>,
}

impl Monitor {
    pub(super) fn new(window: &gui::WindowMain) -> Self {
        let now = Instant::now();
        Self {
            prepare: gui::CheckBox::new(
                window,
                gui::CheckBoxOpts {
                    text: tr(
                        "Check OMP first and install a verified copy if needed (331 MB)",
                        "채팅용 OMP를 먼저 확인하고 필요하면 설치하기 (331 MB)",
                    ),
                    position: point(LEFT, 441),
                    size: point(CONTENT, 32),
                    window_style: HIDDEN | co::WS::GROUP | co::WS::TABSTOP,
                    ..Default::default()
                },
            ),
            headline: label(window, Label::Heading, "", (LEFT, 214), (CONTENT, 44)),
            explanation: label(window, Label::Hint, "", (LEFT, 269), (CONTENT, 78)),
            footnote: label(window, Label::Caption, "", (LEFT, 405), (CONTENT, 32)),
            again: button(window, LEFT, 351, 181, 38, false),
            configure: button(window, 229, 351, 206, 38, false),
            updates: None,
            version: None,
            report: None,
            fresh: None,
            prepared: false,
            completed: false,
            stage: None,
            since: now,
            last: now,
            seconds: None,
        }
    }

    pub(super) fn activity(&mut self) {
        self.last = Instant::now();
    }

    pub(super) fn reset(&mut self) {
        self.since = Instant::now();
        self.last = self.since;
        self.seconds = None;
        self.stage = None;
        for hwnd in [
            self.prepare.hwnd(),
            self.headline.hwnd(),
            self.explanation.hwnd(),
            self.footnote.hwnd(),
            self.again.hwnd(),
            self.configure.hwnd(),
        ] {
            show(hwnd, false);
        }
    }

    fn info(&self, heading: &str, explanation: &str) -> win::SysResult<()> {
        surface::set(&self.headline, heading)?;
        surface::set(&self.explanation, explanation)?;
        show(self.headline.hwnd(), true);
        show(self.explanation.hwnd(), true);
        Ok(())
    }

    fn note(&self, value: &str) -> win::SysResult<()> {
        surface::set(&self.footnote, value)?;
        show(self.footnote.hwnd(), true);
        Ok(())
    }

    pub(super) fn bind(&self, wizard: &super::Rc<super::RefCell<Wizard>>) {
        self.again.on().bn_clicked({
            let wizard = wizard.clone();
            move || {
                let mut wizard = wizard.borrow_mut();
                if matches!(wizard.stage, Stage::Report(_)) {
                    wizard.check(false)?;
                }
                Ok(())
            }
        });
        self.configure.on().bn_clicked({
            let wizard = wizard.clone();
            move || wizard.borrow_mut().offer_connection()
        });
    }
}

impl Wizard {
    pub(super) fn record_check(&mut self, event: super::Event) {
        use super::Event;
        match event {
            Event::Fresh { omp_found } => self.monitor.fresh = Some(omp_found),
            Event::Installed(version) => self.monitor.version = Some(version),
            Event::Report(report) if self.monitor.report.is_none() => {
                self.monitor.report = Some(report);
            }
            Event::Log(_) => {}
            _ => {
                self.fault = Some("Unexpected response from the health check.");
                if let Some(session) = &self.session {
                    session.stop();
                }
            }
        }
    }
    pub(super) fn check(&mut self, recover: bool) -> win::AnyResult<()> {
        self.monitor.report = None;
        self.monitor.fresh = None;
        if !recover {
            self.monitor.version = None;
        }
        self.guide = None;
        self.completion = None;
        self.fault = None;
        self.log.clear();
        self.screen(Stage::Checking { recover })?;
        self.heading.hwnd().GetParent()?.SetFocus();
        match Session::start(if recover {
            Mode::Recover
        } else {
            Mode::Diagnose
        }) {
            Ok(session) => self.session = Some(session),
            Err(_) => self.screen(Stage::Report(Report::Failed))?,
        }
        Ok(())
    }

    pub(super) fn checked(&mut self, success: bool) -> win::AnyResult<()> {
        self.session = None;
        let state = &self.monitor;
        let result = if !success {
            if state.version.is_none() {
                Report::Damaged
            } else {
                Report::Failed
            }
        } else if state.fresh.is_some() && !state.completed {
            self.sign_in.set_check(true);
            self.monitor.prepare.set_check(true);
            self.screen(Stage::Install)?;
            self.action.hwnd().SetFocus();
            return Ok(());
        } else {
            state.report.unwrap_or(Report::Failed)
        };
        if self.monitor.version.is_some() {
            self.installed = Some(Ok(String::new()));
        }
        self.screen(Stage::Report(result))?;
        self.action.hwnd().SetFocus();
        Ok(())
    }

    pub(super) fn offer_install(&mut self) -> win::AnyResult<()> {
        self.monitor.prepare.set_check(false);
        self.screen(Stage::Install)?;
        self.action.hwnd().SetFocus();
        Ok(())
    }

    pub(super) fn present_monitor(&self) -> win::AnyResult<()> {
        let m = &self.monitor;
        match self.stage {
            Stage::Install | Stage::InstallFailed if !FIXTURE => {
                show(m.prepare.hwnd(), true);
                if self.stage == Stage::InstallFailed
                    && self.log.starts_with("OMP preparation failed")
                {
                    surface::set(
                        &self.heading,
                        tr("OMP wasn’t ready", "OMP를 준비하지 못했어요"),
                    )?;
                    surface::set(
                        &self.status,
                        tr(
                            "Try again, or clear the OMP checkbox to install Cataly only.\nYou can add OMP when connecting Discord.",
                            "다시 시도하거나 아래 체크를 해제하고 Cataly만 설치하세요.\nDiscord를 연결할 때도 OMP를 준비할 수 있어요.",
                        ),
                    )?;
                } else if let Some(found) = m.fresh {
                    m.note(if found {
                        tr(
                            "OMP found on this PC. Setup can check its version.",
                            "이 PC에서 OMP를 찾았어요. 설치할 때 버전을 확인할 수 있어요.",
                        )
                    } else {
                        tr(
                            "No OMP found in the usual folders. Chat needs OMP.",
                            "기본 위치에서 OMP를 찾지 못했어요. 채팅하려면 OMP가 필요해요.",
                        )
                    })?;
                } else if self.stage == Stage::Install {
                    surface::set(
                        &self.heading,
                        tr("Update or repair Cataly", "Cataly 업데이트 및 설치 복구"),
                    )?;
                    surface::set(
                        &self.status,
                        tr(
                            "Keep your settings and sign-ins. A running hub may restart.\nFinish active work before continuing.",
                            "기존 설정과 로그인은 유지돼요. 실행 중인 Cataly가 다시 시작될 수 있어요.\n작업을 마친 뒤 진행하세요.",
                        ),
                    )?;
                    self.action
                        .hwnd()
                        .SetWindowText(tr("&Install / Update", "설치 복구 / 업데이트"))?;
                }
            }
            Stage::Installing => {
                self.progress.set_position(0);
                m.info(
                    tr("Installation progress · 0%", "설치 진행률 · 0%"),
                    tr(
                        "Preparing the signed installer…",
                        "서명된 설치 파일을 준비하고 있어요.",
                    ),
                )?;
            }
            Stage::Connect if m.completed => {
                surface::set(
                    &self.heading,
                    tr("Installation complete · 100%", "설치 완료 · 100%"),
                )?;
            }
            Stage::Report(report) => self.present_report(report)?,
            _ => {}
        }
        Ok(())
    }

    fn present_report(&self, report: Report) -> win::AnyResult<()> {
        let m = &self.monitor;
        let newer = m
            .version
            .as_deref()
            .is_some_and(|version| ARGUMENTS.is_some_and(|args| newer_setup(version, args)));
        let label = match report.action() {
            Action::Configure => tr("&Connect Discord", "Discord 연결"),
            Action::Recover => tr("&Recover", "복구하고 시작"),
            Action::Install if newer => tr("&Update", "업데이트"),
            Action::Install => tr("&Repair install", "설치 복구"),
            Action::Recheck => tr("&Check again", "다시 검사"),
        };
        let (title, hint) = report.message(*KOREAN);
        surface::set(&self.heading, title)?;
        surface::set(&self.status, hint)?;
        let (reason, next) = match report.action() {
            Action::Recover => (
                tr("What recovery does", "복구하기 전에 확인해 주세요"),
                tr(
                    "Restore the missing bridge, apply settings and resume chat as needed.\nWaiting messages may use your account. We’ll ask first.",
                    "필요한 연결 파일을 복원하고 설정을 적용한 뒤 채팅을 다시 시작해요.\n쌓인 메시지에 답하면서 계정 사용량을 쓸 수 있어요.",
                ),
            ),
            Action::Configure => (
                tr("Set up your connection", "계정과 Discord 연결"),
                tr(
                    "Use the saved OMP account or pick another model.\nSetup asks before saving any changes.",
                    "OMP에 연결한 계정을 쓰거나 다른 모델을 고를 수 있어요.\n저장하기 전에 선택한 설정을 확인할 수 있어요.",
                ),
            ),
            Action::Install => (
                tr("Keep your settings", "설정과 로그인은 유지돼요"),
                tr(
                    "Verify the signed release and repair the installation.\nDo not delete CatalyData.",
                    "서명이 확인된 파일로 설치를 복구할 수 있어요.\n설정과 로그인 정보가 든 CatalyData를 지우지 마세요.",
                ),
            ),
            Action::Recheck => (
                tr("Connection options", "연결 관리"),
                tr(
                    "Check again without changes. Use Connection setup to review Discord,\nAI or Windows sign-in startup.",
                    "다시 검사는 설정을 바꾸지 않아요. AI 계정, Discord 서버, Windows 로그인 시\n자동 실행은 ‘연결 설정’에서 확인하세요.",
                ),
            ),
        };
        m.info(reason, next)?;
        self.action.hwnd().SetWindowText(label)?;
        self.update.hwnd().SetWindowText(if newer {
            tr("&Update", "업데이트")
        } else {
            tr("&Install / Update", "설치 복구 / 업데이트")
        })?;
        show(self.update.hwnd(), report.action() != Action::Install);
        m.again
            .hwnd()
            .SetWindowText(tr("Check again", "다시 검사"))?;
        m.configure
            .hwnd()
            .SetWindowText(tr("Connection setup", "연결 설정"))?;
        show(m.again.hwnd(), report.action() != Action::Recheck);
        show(
            m.configure.hwnd(),
            report.action() != Action::Configure && m.version.is_some(),
        );
        if let Some(version) = &m.version {
            let state = if m.completed {
                tr("Install complete · 100%", "설치 완료 · 100%")
            } else {
                tr("Installed version", "설치된 버전")
            };
            m.note(&format!("{state}   ·   Cataly {version}"))?;
        }
        Ok(())
    }

    pub(super) fn milestone(&mut self, value: Progress) -> win::AnyResult<()> {
        let m = &mut self.monitor;
        if m.stage == Some(value) {
            return Ok(());
        }
        let caption = value.caption(*KOREAN);
        if self.stage == Stage::Installing {
            let Some(percent) = value.installation(m.prepared) else {
                return Ok(());
            };
            if m.stage
                .and_then(|p| p.installation(m.prepared))
                .is_some_and(|n| n > percent)
            {
                return Ok(());
            }
            self.progress.set_position(percent);
            let detail = if let Progress::Download(percent) = value {
                format!("{caption} · {percent}%")
            } else {
                caption.to_owned()
            };
            m.info(
                &format!(
                    "{} · {percent}%",
                    tr("Installation progress", "설치 진행률")
                ),
                &detail,
            )?;
        } else if self.stage == Stage::Connecting {
            if let Progress::Download(n) = value {
                if !matches!(m.stage, Some(Progress::Download(_))) {
                    self.progress.set_marquee(false);
                }
                self.progress.set_position(n);
                surface::set(&self.heading, &format!("{caption} · {n}%"))?;
            } else {
                self.progress.set_marquee(true);
                surface::set(&self.heading, caption)?;
            }
        } else if matches!(self.stage, Stage::Checking { .. }) {
            surface::set(&self.status, caption)?;
        } else {
            return Ok(());
        }
        m.stage = Some(value);
        m.last = Instant::now();
        m.seconds = None;
        Ok(())
    }

    pub(super) fn refresh_time(&mut self) -> win::AnyResult<()> {
        if !matches!(
            self.stage,
            Stage::Installing | Stage::Checking { .. } | Stage::Connecting | Stage::Stopping
        ) {
            return Ok(());
        }
        let m = &mut self.monitor;
        let elapsed = m.since.elapsed().as_secs();
        if m.seconds == Some(elapsed) {
            return Ok(());
        }
        m.seconds = Some(elapsed);
        let idle = m.last.elapsed().as_secs();
        let mut line = format!(
            "{} {:02}:{:02}",
            tr("Elapsed", "경과 시간"),
            elapsed / 60,
            elapsed % 60
        );
        if idle >= 30 {
            use std::fmt::Write as _;
            if *KOREAN {
                write!(
                    line,
                    "   ·   {idle}초 동안 새 진행 정보 없음 · 연결 상태를 확인하세요"
                )?;
            } else {
                write!(
                    line,
                    "   ·   No progress update for {idle}s. Check your connection."
                )?;
            }
        }
        m.note(&line)?;
        Ok(())
    }
}
