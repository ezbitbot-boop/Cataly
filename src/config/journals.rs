//! Explicit grants for independent terminals. The lead selects a name, never a path or command.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use super::{ConfigError, Section};
use crate::worker::{enrol::Destination, link};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Journal {
    pub(crate) message: String,
    pub(crate) source: Source,
    /// Bind a saved watch to this grant across reloads without persisting paths or SSH options.
    pub(crate) binding: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) enum Source {
    Local(PathBuf),
    /// Built by the hub for a dedicated, forced-command endpoint.
    Remote(Vec<String>),
}

pub(super) fn parse(
    errors: &mut Vec<ConfigError>,
    omp: &mut Section<'_>,
) -> BTreeMap<String, Journal> {
    let mut grants = BTreeMap::new();
    let Some(mut all) = omp.table(errors, "journals") else {
        return grants;
    };
    for (name, value) in all.entries() {
        if !crate::worker::enrol::name_ok(name) {
            errors.push(all.error(
                name,
                "expected a stream name starting with a letter or digit",
            ));
            continue;
        }
        let Some(table) = value.as_table() else {
            errors.push(all.error(name, "expected a table"));
            continue;
        };
        let mut section = Section::new(all.child(name), table);
        let message = section
            .required_string(errors, "message")
            .unwrap_or_default();
        if crate::hub::owner::cited(message).is_none() {
            errors.push(section.error("message", "expected relay:room/message"));
        }
        let source = source(&mut section, errors);
        section.finish(errors);
        if let Some(source) = source {
            let Ok(bytes) = serde_json::to_vec(&(name, message, &source)) else {
                errors.push(all.error(name, "invalid journal source"));
                continue;
            };
            grants.insert(
                name.clone(),
                Journal {
                    message: message.to_owned(),
                    source,
                    binding: super::sha256_hex(&bytes),
                },
            );
        }
    }
    grants
}

fn absolute<'a>(s: &mut Section<'a>, errors: &mut Vec<ConfigError>, key: &str) -> Option<&'a Path> {
    let raw = s.required_string(errors, key)?;
    let path = Path::new(raw);
    if !path.is_absolute() || raw.chars().any(char::is_control) {
        errors.push(s.error(key, "expected an absolute path"));
        return None;
    }
    Some(path)
}

fn source(s: &mut Section<'_>, errors: &mut Vec<ConfigError>) -> Option<Source> {
    if let Some(ssh) = s.string(errors, "ssh") {
        let destination = Destination::parse(ssh)
            .map_err(|_| {
                errors.push(s.error("ssh", "expected user@host or user@host:port"));
            })
            .ok()?;
        let key = absolute(s, errors, "identity_file")?;
        let pins = absolute(s, errors, "known_hosts")?;
        return link::question_ssh_argv(key, pins, &destination)
            .map(Source::Remote)
            .map_err(|why| errors.push(s.error("ssh", &why)))
            .ok();
    }
    let path = absolute(s, errors, "path")?;
    if path
        .file_name()
        .and_then(|n| n.to_str())
        .and_then(crate::omp::transcript::session_file_id)
        .is_none()
    {
        errors.push(s.error("path", "expected an OMP session JSONL filename"));
        return None;
    }
    Some(Source::Local(path.to_owned()))
}
