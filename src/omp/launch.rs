//! The hosted OMP launch (DESIGN 4.2; HOST req. 17-22): the command line built from structured
//! config, the child environment allow-list and the settings overlay.
//!
//! The overlays (one for the lead, one for lanes) are written once per hub run, owner-only. They pin
//! `ask.timeout: 0` (questions never time out), goal mode on with continuation in rpc mode for lanes
//! and off for the lead, every per-window saved-reset auto-redeem key to `no` (OJ-13; the five keys
//! OMP 19.1.1 defines, see [`NO_REDEEM`]). Retry and fallback follow the owner's OMP settings; a
//! 0.2.10 `[fallback]` still in Cataly's file is written as OMP's `retry.*` for this one version
//! ([`FallbackSettings`]), so an update does not drop a working fallback.
//! Approvals also follow the owner's OMP settings: no approval mode and no shell patterns are set
//! here (decision 19, DESIGN 12.2 A13). Every hidden tool comes from the policy table
//! ([`tools::STOCK`]). Eval follows the role's `eval` setting ([`tools::Eval`]): `on`, the default,
//! turns both kernels on and leaves its approval to the owner's OMP settings; `ask` also asks for
//! every call (`tools.approval.eval: prompt`); `deny` hides it by `eval.py: false` and
//! `eval.js: false` and denies its approval. Each way `archive.enabled: false` keeps its archive
//! prelude off. OMP ranks a setting's own environment variable (`PI_PY`, `PI_JS`)
//! above `--config` and fills an unset one from `.env` files. Every launch therefore sets each bound
//! variable to the value of the overlay file it names ([`policy_env`], [`tools::ENV`]), last in its
//! environment. Normal sessions keep the OMP profile's memory settings unless the owner selects
//! `mnemopi` or `off` through `[sessions] memory_backend`. The look-only
//! tool policy still turns memory off. An explicitly opted-in lead instead writes to a separate
//! private lexical store; ordinary OMP profile and embedding settings are untouched.
//! JSON is valid YAML, so the overlay is written as JSON.

use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};

use super::tools::{self, Class, Eval, Role};
use crate::config::session::{FallbackSettings, MemoryBackend};
use crate::sys::fs::{FsError, check_private_dir, ensure_private_dir, write_atomic};

/// Fresh session in a known directory, or an exact resume of a session file (HOST req. 9).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Target {
    Fresh(PathBuf),
    Resume(PathBuf),
}

/// One hosted OMP launch.
#[derive(Debug, Clone)]
pub(crate) struct Launch<'a> {
    pub(crate) exe: &'a Path,
    /// `provider/id`.
    pub(crate) model: &'a str,
    pub(crate) thinking: Option<&'a str>,
    pub(crate) target: &'a Target,
    pub(crate) overlay: &'a Path,
    /// Role instructions file (`--append-system-prompt`).
    pub(crate) instructions: Option<&'a Path>,
    /// The verified managed extension directory, when selected for this process.
    pub(crate) superkit: Option<&'a Path>,
    /// Owner-approved extra flags, already validated by the config.
    pub(crate) extra: &'a [String],
    /// Tool policy role; transport does not alter the policy.
    pub(crate) role: Role,
}

impl Launch<'_> {
    /// The argument vector: the executable, the owner's extra flags, then the flags the hub always
    /// sets, so a later hub flag wins over anything before it.
    pub(crate) fn argv(&self) -> Vec<String> {
        self.build(true)
    }

    /// The terminal runtime's argument vector: the same flags without the rpc-ui mode, so OMP runs
    /// its TUI (HOST req. 93).
    pub(crate) fn tui_argv(&self) -> Vec<String> {
        self.build(false)
    }

    fn build(&self, rpc: bool) -> Vec<String> {
        let mut argv = vec![self.exe.display().to_string()];
        argv.extend(self.extra.iter().cloned());
        if rpc {
            argv.extend(["--mode", "rpc-ui"].map(String::from));
        }
        // Keep the cwd picked by the hub even when it is home. OMP would otherwise move
        // before writing the session header, leaving the recorded cwd wrong for exact resume.
        argv.push("--allow-home".into());
        argv.extend([
            format!("--config={}", self.overlay.display()),
            format!("--model={}", self.model),
        ]);
        if let Some(level) = self.thinking {
            argv.push(format!("--thinking={level}"));
        }
        match self.target {
            Target::Fresh(dir) => argv.push(format!("--session-dir={}", dir.display())),
            Target::Resume(file) => argv.push(format!("--resume={}", file.display())),
        }
        if let Some(file) = self.instructions {
            argv.push(format!("--append-system-prompt={}", file.display()));
        }
        if let Some(directory) = self.superkit.filter(|_| self.role != Role::LookOnly) {
            argv.extend(["-e".into(), directory.display().to_string()]);
        }
        if let Some(tools) = tools::selection(self.role) {
            argv.push(format!("--tools={tools}"));
        }
        argv
    }
}

/// A prompt hint for the bridge, not permission to invoke a workflow or change the setting.
pub(crate) fn superkit_pin(loaded: bool) -> (&'static str, String) {
    (
        "CATALY_MANAGED_SUPERKIT",
        if loaded { "on" } else { "off" }.into(),
    )
}

/// The child environment beyond the runner's pass-through list (HOST req. 21-22): the probe's
/// variables (notifications off, profile overrides), the owner's listed provider credentials that the
/// hub itself has, the hub socket, the single-use launch token and, last, the overlay's policy pins
/// ([`policy_env`]), which a listed credential of the same name never replaces. Never a relay token
/// or a Cataly secret; nothing secret goes into argv.
pub(crate) fn session_env(
    credentials: &[String],
    socket: &Path,
    token: &str,
    pins: Vec<(&'static str, String)>,
) -> Vec<(String, String)> {
    #[cfg(windows)]
    let pins = {
        let mut pins = pins;
        if let Ok(exe) = std::env::current_exe() {
            pins.push(("CATALY_BRIDGE_EXE", exe.display().to_string()));
        }
        pins
    };
    session_env_with(credentials, socket, token, pins, |name| {
        std::env::var(name).ok()
    })
}

/// [`session_env`] with the hub's own variables read through `lookup`, so tests can supply a
/// hostile value for a pinned name.
pub(crate) fn session_env_with(
    credentials: &[String],
    socket: &Path,
    token: &str,
    pins: Vec<(&'static str, String)>,
    lookup: impl Fn(&str) -> Option<String>,
) -> Vec<(String, String)> {
    let mut env: Vec<(String, String)> = super::child_env()
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
    for name in credentials {
        if pins.iter().any(|(pinned, _)| pinned == name) {
            continue;
        }
        if let Some(value) = lookup(name) {
            env.push((name.clone(), value));
        }
    }
    env.push(("CATALY_SOCKET".into(), socket.display().to_string()));
    env.push(("CATALY_LAUNCH".into(), token.to_string()));
    env.extend(pins.into_iter().map(|(k, v)| (k.to_string(), v)));
    env
}

/// The settings and bridge policy pins of the overlay file a launch names, read from that file so
/// they always agree with it after a config reload. A missing, unreadable or incomplete overlay
/// refuses the launch.
pub(crate) fn policy_env(overlay: &Path) -> Result<Vec<(&'static str, String)>, String> {
    let bytes = std::fs::read(overlay).map_err(|e| format!("{}: {e}", overlay.display()))?;
    pins(overlay, &bytes)
        .ok_or_else(|| format!("{}: not a complete hosted overlay", overlay.display()))
}

/// A value for every [`tools::ENV`] binding and the lead's sink markers, or `None`.
pub(crate) fn pins(path: &Path, overlay: &[u8]) -> Option<Vec<(&'static str, String)>> {
    let Ok(Value::Object(root)) = serde_json::from_slice(overlay) else {
        return None;
    };
    let stock = tools::env(&root);
    if stock.len() != tools::ENV.len() {
        return None;
    }
    let (enabled, database) = match root.get("mnemopi") {
        None => ("off", ""),
        Some(settings) => {
            let database = settings.get("dbPath")?.as_str()?;
            let db = Path::new(database);
            let directory = db.parent()?;
            let state = path.parent()?;
            if path != overlay_path(state, Role::Lead).as_path()
                || !db.is_absolute()
                || !db.ends_with(Path::new(WORKER_MEMORY_DIR).join("mnemopi.db"))
                || root.get("memory")?.get("backend")?.as_str()? != "mnemopi"
                || *settings != worker_memory_settings(database)
                || check_private_dir(directory).is_err()
                || directory
                    .canonicalize()
                    .ok()?
                    .starts_with(state.canonicalize().ok()?)
            {
                return None;
            }
            ("on", database)
        }
    };
    let mut pins = vec![
        ("CATALY_WORKER_MEMORY_SINK", enabled.into()),
        ("CATALY_WORKER_MEMORY_DB", database.into()),
    ];
    pins.extend(stock);
    Some(pins)
}

const WORKER_MEMORY_DIR: &str = "cataly-worker-memory";

/// Prepare a private sink next to the installed bridge's OMP profile data, not in Cataly home
/// backups. No profile file is written and the ordinary Mnemopi store is not opened.
pub(crate) fn prepare_worker_memory_db(state: &Path) -> Result<PathBuf, String> {
    let link = super::extension::link()?;
    let agent = link
        .parent()
        .and_then(Path::parent)
        .ok_or("OMP's bridge link has no agent directory")?;
    worker_memory_db_in(state, agent)
}

fn worker_memory_db_in(state: &Path, agent: &Path) -> Result<PathBuf, String> {
    let canonical = |path: &Path| {
        path.canonicalize()
            .map_err(|e| format!("{}: {e}", path.display()))
    };
    let directory = canonical(agent)?.join(WORKER_MEMORY_DIR);
    if directory.starts_with(canonical(state)?) {
        return Err("the worker memory store must be outside Cataly's state folder".into());
    }
    let db = directory.join("mnemopi.db");
    if db.to_str().is_none() {
        return Err("the worker memory store path must be UTF-8".into());
    }
    ensure_private_dir(&directory).map_err(|e| e.to_string())?;
    Ok(db)
}

fn worker_memory_settings(database: &str) -> Value {
    json!({
        "dbPath": database,
        "scoping": "per-project",
        "noEmbeddings": true,
        "llmMode": "none",
    })
}

/// The overlay file of a session kind in the state directory. Lanes run OMP goals (decision 5);
/// the lead holds no standing goal (OPC-36, DESIGN 9.1), so its overlay turns goal mode off and OMP
/// itself refuses a goal and hides the goal tool there.
pub(crate) fn overlay_path(state: &Path, role: Role) -> PathBuf {
    state.join(match role {
        Role::Lead => "omp-overlay.yml",
        Role::Lane | Role::Subagent => "omp-overlay-lane.yml",
        Role::LookOnly => "omp-overlay-look-only.yml",
    })
}

/// Every saved-reset auto-redeem key of OMP 19.1.1 (`unset | yes | no`, default `unset`), one per
/// provider and reset window. They replaced `codexResets.autoRedeem`, which OMP migrates into the two
/// Codex keys only; without the Claude keys here, an owner's global `yes` would spend saved Claude
/// resets silently in every hosted session. Each is pinned to `no` (DESIGN 9.2).
pub(crate) const NO_REDEEM: [(&str, &str); 5] = [
    ("codexResets", "autoRedeem5h"),
    ("codexResets", "autoRedeemWeekly"),
    ("claudeResets", "autoRedeem5h"),
    ("claudeResets", "autoRedeemWeekly"),
    ("claudeResets", "autoRedeemFable"),
];

/// The role's overlay. Goal continuation is explicit; every hidden capability comes from the table.
/// A 0.2.10 `[fallback]` becomes `retry.*` as 0.2.10 wrote it: fallback on, back to the set model
/// when its cooldown ends, and the owner's trigger and chains when set.
pub(crate) fn overlay(
    fallback: Option<&FallbackSettings>,
    role: Role,
    eval: Eval,
    memory: MemoryBackend,
) -> Value {
    let mut root = Map::new();
    root.insert("ask".into(), json!({ "timeout": 0 }));
    // A shared server can outlive a sleeping chat or a closed lane in the project daemon.
    // Keep the owner's LSP tools and settings, but tie the server to the hosted process.
    root.insert("lsp".into(), json!({ "shared": false }));
    root.insert(
        "goal".into(),
        json!({
            "enabled": tools::STOCK.iter().any(|t| t.name == "goal" && t.class(role) == Class::Offered),
            "continuationModes": ["interactive", "rpc"],
        }),
    );
    for (section, key) in NO_REDEEM {
        if let Value::Object(keys) = root
            .entry(section)
            .or_insert_with(|| Value::Object(Map::new()))
        {
            keys.insert(key.into(), json!("no"));
        }
    }
    if let Some(fallback) = fallback {
        let mut retry = Map::new();
        retry.insert("modelFallback".into(), Value::Bool(true));
        retry.insert("fallbackRevertPolicy".into(), json!("cooldown-expiry"));
        if let Some(on) = &fallback.on {
            retry.insert("fallbackOn".into(), json!(on));
        }
        if !fallback.chains.is_empty() {
            retry.insert("fallbackChains".into(), json!(fallback.chains));
        }
        root.insert("retry".into(), Value::Object(retry));
    }
    let backend = match memory {
        MemoryBackend::Mnemopi => Some("mnemopi"),
        MemoryBackend::Off => Some("off"),
        MemoryBackend::Omp => None,
    };
    if let Some(backend) = backend {
        root.insert("memory".into(), json!({ "backend": backend }));
    }
    // Role policy is applied last: look-only work must keep memory off.
    tools::apply(&mut root, role, eval);
    Value::Object(root)
}

/// Writes the overlay file of a session kind (mode 0600, atomically) and returns its path.
pub(crate) fn write_overlay(
    state: &Path,
    fallback: Option<&FallbackSettings>,
    role: Role,
    eval: Eval,
    memory: MemoryBackend,
    worker_memory_db: Option<&Path>,
) -> Result<PathBuf, FsError> {
    let path = overlay_path(state, role);
    let mut settings = overlay(fallback, role, eval, memory);
    if let Some(database) = worker_memory_db
        && let Value::Object(root) = &mut settings
    {
        root.insert(
            "mnemopi".into(),
            worker_memory_settings(&database.to_string_lossy()),
        );
    }
    let mut text = settings.to_string();
    text.push('\n');
    write_atomic(&path, text.as_bytes())?;
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn argv_puts_hub_flags_last() {
        let target = Target::Resume(PathBuf::from("/s/a.jsonl"));
        let extra = vec!["--no-skills".to_string()];
        let launch = Launch {
            exe: Path::new("/bin/omp"),
            model: "p/m",
            thinking: Some("low"),
            target: &target,
            overlay: Path::new("/o.yml"),
            instructions: Some(Path::new("/lead.md")),
            superkit: None,
            extra: &extra,
            role: Role::Lead,
        };
        assert_eq!(
            launch.argv(),
            [
                "/bin/omp",
                "--no-skills",
                "--mode",
                "rpc-ui",
                "--allow-home",
                "--config=/o.yml",
                "--model=p/m",
                "--thinking=low",
                "--resume=/s/a.jsonl",
                "--append-system-prompt=/lead.md"
            ]
        );
    }

    #[test]
    fn managed_superkit_is_explicit_and_never_offered_to_look_only() {
        let target = Target::Fresh("/sessions".into());
        let extra = ["-e".to_string(), "/owner/extensions".to_string()];
        let mut launch = Launch {
            exe: Path::new("/bin/omp"),
            model: "p/m",
            thinking: None,
            target: &target,
            overlay: Path::new("/overlay.yml"),
            instructions: None,
            superkit: Some(Path::new("/managed/superkit runtime")),
            extra: &extra,
            role: Role::Lane,
        };
        let additions = |argv: Vec<String>| {
            argv.windows(2)
                .filter(|pair| pair.first().is_some_and(|flag| flag == "-e"))
                .map(<[String]>::to_vec)
                .collect::<Vec<_>>()
        };
        let enabled = [
            ["-e", "/owner/extensions"],
            ["-e", "/managed/superkit runtime"],
        ];
        assert_eq!(additions(launch.argv()), enabled);
        assert_eq!(additions(launch.tui_argv()), enabled);

        launch.superkit = None;
        let owner_extensions = [["-e", "/owner/extensions"]];
        assert_eq!(additions(launch.argv()), owner_extensions);

        launch.superkit = Some(Path::new("/managed/superkit runtime"));
        launch.role = Role::LookOnly;
        assert_eq!(additions(launch.argv()), owner_extensions);
    }

    /// The pins a launch reads from this overlay.
    fn pinned(o: &Value) -> Vec<(&'static str, String)> {
        pins(
            Path::new("/state/omp-overlay.yml"),
            o.to_string().as_bytes(),
        )
        .unwrap()
    }

    #[test]
    fn overlay_pins_safety() {
        let plain = overlay(None, Role::Lead, Eval::Deny, MemoryBackend::default());
        assert_eq!(plain["goal"]["enabled"], false, "the lead holds no goal");
        assert_eq!(
            overlay(None, Role::Lane, Eval::Deny, MemoryBackend::default())["goal"]["enabled"],
            true
        );
        assert_eq!(plain["ask"]["timeout"], 0);
        for (section, key) in [
            ("codexResets", "autoRedeem5h"),
            ("codexResets", "autoRedeemWeekly"),
            ("claudeResets", "autoRedeem5h"),
            ("claudeResets", "autoRedeemWeekly"),
            ("claudeResets", "autoRedeemFable"),
        ] {
            assert_eq!(plain[section][key], "no", "{section}.{key}");
        }
        assert!(
            plain["codexResets"].get("autoRedeem").is_none(),
            "the replaced key is gone"
        );
        let env = session_env(
            &["CATALY_NOT_SET_ANYWHERE".into()],
            Path::new("/s.sock"),
            "t",
            pinned(&plain),
        );
        assert!(
            env.iter()
                .any(|(k, v)| k == "PI_NOTIFICATIONS" && v == "off")
        );
        assert!(env.iter().any(|(k, _)| k == "CATALY_LAUNCH"));
        assert!(!env.iter().any(|(k, _)| k == "CATALY_NOT_SET_ANYWHERE"));
    }

    #[test]
    /// #300: with `eval = "deny"` hiding and denial must agree for every role, without forcing
    /// offered tools on.
    fn overlay_disables_and_denies_eval_in_every_session_with_deny() {
        for role in ROLES {
            let o = overlay(None, role, Eval::Deny, MemoryBackend::default());
            assert_eq!(o["eval"], json!({ "py": false, "js": false }), "{role:?}");
            assert_eq!(o["tools"]["approval"]["eval"], "deny", "{role:?}");
            for tool in tools::STOCK
                .iter()
                .filter(|t| t.class(role) == Class::Offered)
            {
                assert!(
                    o["tools"]["approval"].get(tool.name).is_none(),
                    "{} {role:?}",
                    tool.name
                );
            }
            assert!(o.get("debug").is_none());
            assert_eq!(o["lsp"], json!({ "shared": false }), "{role:?}");
        }
    }

    #[test]
    /// `on` and `ask` offer eval with both kernels on and change nothing else; `on` leaves its
    /// approval to the owner's OMP settings, `ask` asks for every call. Neither reaches a look-only
    /// lane, and no setting ever approves a call.
    fn offered_eval_turns_both_kernels_on_except_in_look_only_lanes() {
        for (eval, approval) in [(Eval::On, None), (Eval::Ask, Some("prompt"))] {
            for role in ROLES {
                let denied = overlay(None, role, Eval::Deny, MemoryBackend::default());
                let mut offered = overlay(None, role, eval, MemoryBackend::default());
                if role == Role::LookOnly {
                    assert_eq!(offered, denied, "a look-only lane keeps eval denied");
                    assert_eq!(
                        pinned(&offered),
                        [
                            ("CATALY_WORKER_MEMORY_SINK", "off".into()),
                            ("CATALY_WORKER_MEMORY_DB", String::new()),
                            ("PI_PY", "0".into()),
                            ("PI_JS", "0".into()),
                        ]
                    );
                    continue;
                }
                assert_eq!(
                    offered["eval"],
                    json!({ "py": true, "js": true }),
                    "{role:?}"
                );
                assert_eq!(offered["archive"]["enabled"], false, "{role:?}");
                assert_eq!(
                    offered["tools"]["approval"]["eval"].as_str(),
                    approval,
                    "{eval:?} {role:?}"
                );
                assert_eq!(
                    pinned(&offered),
                    [
                        ("CATALY_WORKER_MEMORY_SINK", "off".into()),
                        ("CATALY_WORKER_MEMORY_DB", String::new()),
                        ("PI_PY", "1".into()),
                        ("PI_JS", "1".into()),
                    ],
                    "{eval:?} {role:?}"
                );
                // Every other setting and approval stays as the default renders it.
                offered["eval"] = denied["eval"].clone();
                offered["tools"]["approval"]["eval"] = json!("deny");
                assert_eq!(offered, denied, "{eval:?} {role:?}");
            }
        }
        for eval in [Eval::Deny, Eval::Ask, Eval::On] {
            for role in ROLES {
                let o = overlay(None, role, eval, MemoryBackend::default());
                let approvals = o["tools"]["approval"].as_object().unwrap();
                assert!(
                    approvals.values().all(|v| v == "deny" || v == "prompt"),
                    "nothing is approved by Cataly: {eval:?} {role:?} {approvals:?}"
                );
            }
        }
        assert_eq!(Eval::default(), Eval::On);
    }

    /// Without a 0.2.10 `[fallback]` retry is the owner's OMP setting; with one, this version
    /// still writes it as 0.2.10 did, and it never moves a pin.
    #[test]
    fn retry_follows_omp_unless_a_0_2_10_fallback_is_still_set() {
        let mut chains = std::collections::BTreeMap::new();
        chains.insert("default".to_string(), vec!["p/backup".to_string()]);
        let old = FallbackSettings {
            on: Some("usage-limit".into()),
            chains,
        };
        for role in ROLES {
            for eval in [Eval::Deny, Eval::Ask, Eval::On] {
                let o = overlay(None, role, eval, MemoryBackend::default());
                assert!(o.get("retry").is_none(), "{role:?} {eval:?}: {o}");
                let kept = overlay(Some(&old), role, eval, MemoryBackend::default());
                assert_eq!(
                    kept["retry"],
                    json!({
                        "modelFallback": true,
                        "fallbackRevertPolicy": "cooldown-expiry",
                        "fallbackOn": "usage-limit",
                        "fallbackChains": { "default": ["p/backup"] },
                    }),
                    "{role:?} {eval:?}"
                );
                assert_eq!(pinned(&kept), pinned(&o), "{role:?} {eval:?}");
                let bare = overlay(
                    Some(&FallbackSettings::default()),
                    role,
                    eval,
                    MemoryBackend::default(),
                );
                assert_eq!(
                    bare["retry"],
                    json!({ "modelFallback": true, "fallbackRevertPolicy": "cooldown-expiry" })
                );
            }
        }
    }

    #[test]
    fn approvals_are_left_to_the_owners_omp_settings() {
        for eval in [Eval::Deny, Eval::Ask, Eval::On] {
            for role in [Role::Lead, Role::Lane] {
                let o = overlay(None, role, eval, MemoryBackend::default());
                assert!(o.get("bash").is_none(), "no shell patterns, {role:?}");
                assert!(o["tools"].get("approvalMode").is_none(), "{role:?}");
            }
        }
    }

    const ROLES: [Role; 4] = [Role::Lead, Role::Lane, Role::Subagent, Role::LookOnly];

    #[test]
    fn worker_memory_sink_uses_a_private_store_only_in_the_opted_in_lead() {
        let root = crate::sys::fs::tests::scratch("worker-memory-sink");
        let state = root.join("state");
        let agent = root.join("agent");
        ensure_private_dir(&state).unwrap();
        ensure_private_dir(&agent).unwrap();
        let db = worker_memory_db_in(&state, &agent).unwrap();
        assert_eq!(
            db.parent().unwrap().canonicalize().unwrap(),
            agent.join(WORKER_MEMORY_DIR).canonicalize().unwrap()
        );
        assert_eq!(db.file_name().unwrap(), "mnemopi.db");
        assert!(check_private_dir(db.parent().unwrap()).is_ok());
        let write = |role, sink| {
            write_overlay(&state, None, role, Eval::Deny, MemoryBackend::Mnemopi, sink).unwrap()
        };
        let path = write(Role::Lead, Some(db.as_path()));
        let bytes = std::fs::read(&path).unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["mnemopi"]["scoping"], "per-project");
        assert_eq!(value["mnemopi"]["noEmbeddings"], true);
        assert_eq!(value["mnemopi"]["llmMode"], "none");
        assert!(value["mnemopi"].get("embeddingApiUrl").is_none());
        let env = session_env(
            &[],
            Path::new("/hub.sock"),
            "token",
            policy_env(&path).unwrap(),
        );
        assert!(env.contains(&("CATALY_WORKER_MEMORY_SINK".into(), "on".into())));
        assert!(env.contains(&("CATALY_WORKER_MEMORY_DB".into(), db.display().to_string())));
        assert!(pins(&overlay_path(&state, Role::Lane), &bytes).is_none());
        let mut not_lexical = value;
        not_lexical["mnemopi"]["noEmbeddings"] = json!(false);
        assert!(pins(&path, not_lexical.to_string().as_bytes()).is_none());

        let path = write(Role::Lead, None);
        let value: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert!(
            value.get("mnemopi").is_none(),
            "use the profile's normal store"
        );
        let env = session_env(
            &[],
            Path::new("/hub.sock"),
            "token",
            policy_env(&path).unwrap(),
        );
        assert!(env.contains(&("CATALY_WORKER_MEMORY_SINK".into(), "off".into())));
        assert!(env.contains(&("CATALY_WORKER_MEMORY_DB".into(), String::new())));
    }

    #[test]
    fn worker_memory_sink_refuses_state_containment_and_symlink_directories() {
        let root = crate::sys::fs::tests::scratch("worker-memory-containment");
        let state = root.join("state");
        let backed_up = state.join("agent");
        ensure_private_dir(&backed_up).unwrap();
        assert!(worker_memory_db_in(&state, &backed_up).is_err());
        assert!(!backed_up.join(WORKER_MEMORY_DIR).exists());

        #[cfg(unix)]
        {
            let agent_link = root.join("agent-link");
            std::os::unix::fs::symlink(&backed_up, &agent_link).unwrap();
            assert!(worker_memory_db_in(&state, &agent_link).is_err());
            assert!(!backed_up.join(WORKER_MEMORY_DIR).exists());
            let agent = root.join("agent");
            ensure_private_dir(&agent).unwrap();
            std::os::unix::fs::symlink(&backed_up, agent.join(WORKER_MEMORY_DIR)).unwrap();
            assert!(worker_memory_db_in(&state, &agent).is_err());
        }

        let backed_up = state.join(WORKER_MEMORY_DIR);
        ensure_private_dir(&backed_up).unwrap();
        let db = backed_up.join("mnemopi.db");
        let overlay = write_overlay(
            &state,
            None,
            Role::Lead,
            Eval::Deny,
            MemoryBackend::Mnemopi,
            Some(&db),
        )
        .unwrap();
        assert!(policy_env(&overlay).is_err());
    }

    #[test]
    /// Finding 7: denial alone leaves a tool advertised, so a hidden row must have a feature gate.
    fn every_hidden_row_hides_through_feature_settings() {
        for role in ROLES {
            for tool in tools::STOCK
                .iter()
                .filter(|t| t.class(role) == Class::Hidden)
            {
                assert!(
                    matches!(tool.hiding, tools::Hiding::Features(gates) if !gates.is_empty()),
                    "{} is hidden for {role:?} but only deny-only: {:?}",
                    tool.name,
                    tool.hiding
                );
            }
        }
    }

    #[test]
    /// OMP ranks `PI_PY`/`PI_JS` above `--config` and fills them from `.env` when unset: every
    /// launch environment sets them to the value of the overlay file it names, after anything
    /// passed on.
    fn every_bound_setting_is_pinned_last_in_every_launch_environment() {
        let state = crate::sys::fs::tests::scratch("overlay-pins");
        for (eval, value) in [(Eval::Deny, "0"), (Eval::Ask, "1"), (Eval::On, "1")] {
            for role in [Role::Lead, Role::Lane] {
                let path = write_overlay(&state, None, role, eval, MemoryBackend::default(), None)
                    .unwrap();
                let pins = policy_env(&path).unwrap();
                assert_eq!(
                    pins,
                    [
                        ("CATALY_WORKER_MEMORY_SINK", "off".into()),
                        ("CATALY_WORKER_MEMORY_DB", String::new()),
                        ("PI_PY", value.into()),
                        ("PI_JS", value.into()),
                    ],
                    "{role:?} {eval:?}"
                );
                let o = overlay(None, role, eval, MemoryBackend::default());
                assert_eq!(o["archive"]["enabled"], false, "{role:?}");
                for binding in tools::ENV {
                    let setting = binding
                        .setting
                        .split('.')
                        .fold(&o, |value, segment| &value[segment]);
                    assert_eq!(setting, &json!(value == "1"), "{} {role:?}", binding.name);
                }
                // The hub itself has every listed name set to "1": the skip, not an empty
                // environment, keeps a pinned name from being passed on.
                let env = session_env_with(
                    &["PI_PY".into(), "PI_JS".into(), "CATALY_CRED".into()],
                    Path::new("/s.sock"),
                    "t",
                    pins,
                    |_| Some("1".into()),
                );
                assert!(
                    env.contains(&("CATALY_CRED".into(), "1".into())),
                    "an unpinned credential passes: {env:?}"
                );
                let bound = env
                    .iter()
                    .filter(|(k, _)| tools::ENV.iter().any(|b| b.name == k))
                    .count();
                assert_eq!(
                    bound, 2,
                    "a listed credential never adds a second value: {env:?}"
                );
                let tail: Vec<(&str, &str)> = env[env.len() - 2..]
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str()))
                    .collect();
                assert_eq!(tail, [("PI_PY", value), ("PI_JS", value)], "{role:?}");
            }
        }
        // A launch without its complete overlay is refused rather than left unpinned.
        assert!(policy_env(&state.join("missing.yml")).is_err());
        let partial = state.join("partial.yml");
        std::fs::write(&partial, r#"{"eval":{"py":false}}"#).unwrap();
        assert!(policy_env(&partial).is_err());
    }
}
