//! `[decisions]`: the decisions board, one Discord room where Cataly keeps one message per decision
//! the owner still has to make, deleted once it is settled. Off without `destination`.

use std::collections::BTreeMap;

use super::{ConfigError, Destination, Section};

/// Reads `[decisions]` once `[destinations]` is known: `destination` names a Discord destination,
/// the room the board's messages go to; unset or `""` leaves the board off.
pub(super) fn parse(
    errors: &mut Vec<ConfigError>,
    root: &mut Section<'_>,
    destinations: &BTreeMap<String, Destination>,
) -> Option<String> {
    let mut d = root.table(errors, "decisions")?;
    let destination = match d.string(errors, "destination").map(str::trim) {
        None | Some("") => None,
        Some(name) if matches!(destinations.get(name), Some(Destination::Discord { .. })) => {
            Some(name.to_string())
        }
        Some(name) => {
            errors.push(d.error(
                "destination",
                &format!(
                    "'{name}' is not a Discord destination in [destinations]; the decisions board \
                     is kept on Discord only"
                ),
            ));
            None
        }
    };
    d.finish(errors);
    destination
}

#[cfg(test)]
mod tests {
    use crate::config;

    const ROOM: &str =
        "[destinations.decisions]\nkind = \"discord\"\nchannel = \"100000000000000013\"\n";

    #[test]
    fn the_board_is_off_unless_a_discord_destination_is_named() {
        assert_eq!(config::parse("").unwrap().decisions, None);
        assert_eq!(config::parse(ROOM).unwrap().decisions, None);
        let on = config::parse(&format!("{ROOM}[decisions]\ndestination = \"decisions\"\n"));
        assert_eq!(on.unwrap().decisions.as_deref(), Some("decisions"));
        let trimmed = config::parse(&format!(
            "{ROOM}[decisions]\ndestination = \" decisions \"\n"
        ));
        assert_eq!(trimmed.unwrap().decisions.as_deref(), Some("decisions"));
        let off = config::parse(&format!("{ROOM}[decisions]\ndestination = \"\"\n"));
        assert_eq!(off.unwrap().decisions, None);
        let blank = config::parse(&format!("{ROOM}[decisions]\ndestination = \"   \"\n"));
        assert_eq!(blank.unwrap().decisions, None);
        let telegram = "[destinations.tg]\nkind = \"telegram\"\nchat = 5\n\
                        [decisions]\ndestination = \"tg\"\n";
        let errors = config::parse(telegram).unwrap_err();
        assert!(
            errors
                .iter()
                .any(|e| e.path == "decisions.destination" && e.message.contains("Discord only")),
            "{errors:?}"
        );
        let errors = config::parse("[decisions]\ndestination = \"nowhere\"\n").unwrap_err();
        assert!(errors.iter().any(|e| e.path == "decisions.destination"));
        let errors = config::parse("[decisions]\nroom = \"x\"\n").unwrap_err();
        assert!(errors.iter().any(|e| e.path == "decisions.room"));
    }
}
