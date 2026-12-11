//! Shared parser for the Lean-generated abstract-state and transition corpora.
//!
//! The BFS edge corpus (`bfs-transitions-*.txt`) and the total core table
//! (`core-table.tsv`) use the same canonical state and event spelling. Keeping
//! one parser means the production-backed replay and the pure-core replay
//! cannot drift apart.

#![allow(dead_code)]

use std::fs;
use std::path::Path;

use switchboard::authority_core::{Conn, Event, Lifecycle, Session, Stream};

fn bool_from(text: &str) -> Result<bool, String> {
    match text {
        "0" | "false" => Ok(false),
        "1" | "true" => Ok(true),
        _ => Err(format!("invalid boolean {text}")),
    }
}

fn parse_list<T>(text: &str, parse: impl Fn(&str) -> Result<T, String>) -> Result<Vec<T>, String> {
    if text.is_empty() {
        return Ok(Vec::new());
    }
    text.split(',').map(parse).collect()
}

pub fn parse_state(line: &str) -> Result<Lifecycle, String> {
    let parts: Vec<&str> = line.split('|').collect();
    if parts.len() != 7 {
        return Err(format!("state must have 7 fields: {line}"));
    }
    let peer_caps = parse_list(parts[0], |value| {
        value
            .parse::<u32>()
            .map_err(|_| format!("invalid cap mask {value}"))
    })?;
    let peer_present = parts[1]
        .parse::<u64>()
        .map_err(|_| format!("invalid peer present mask {}", parts[1]))?;
    let blocked = parts[2]
        .parse::<u64>()
        .map_err(|_| format!("invalid blocked mask {}", parts[2]))?;
    let seeds = parts[3]
        .parse::<u64>()
        .map_err(|_| format!("invalid seeds mask {}", parts[3]))?;
    let conns = parse_list(parts[4], |value| {
        if value == "-" {
            return Ok(None);
        }
        let fields: Vec<&str> = value.split('/').collect();
        if fields.len() != 4 {
            return Err(format!("invalid connection {value}"));
        }
        Ok(Some(Conn {
            peer: fields[0]
                .parse()
                .map_err(|_| format!("invalid conn peer {}", fields[0]))?,
            gate: fields[1]
                .parse()
                .map_err(|_| format!("invalid conn gate {}", fields[1]))?,
            baseline: fields[2]
                .parse()
                .map_err(|_| format!("invalid conn baseline {}", fields[2]))?,
            is_open: bool_from(fields[3])?,
        }))
    })?;
    let streams = parse_list(parts[5], |value| {
        if value == "-" {
            return Ok(None);
        }
        let fields: Vec<&str> = value.split('/').collect();
        if fields.len() != 5 {
            return Err(format!("invalid stream {value}"));
        }
        Ok(Some(Stream {
            conn: fields[0]
                .parse()
                .map_err(|_| format!("invalid stream conn {}", fields[0]))?,
            cap: fields[1]
                .parse()
                .map_err(|_| format!("invalid stream cap {}", fields[1]))?,
            target_ok: bool_from(fields[2])?,
            phase: fields[3]
                .parse()
                .map_err(|_| format!("invalid stream phase {}", fields[3]))?,
            granted: bool_from(fields[4])?,
        }))
    })?;
    let sessions = parse_list(parts[6], |value| {
        if value == "-" {
            return Ok(None);
        }
        let fields: Vec<&str> = value.split('/').collect();
        if fields.len() != 6 {
            return Err(format!("invalid session {value}"));
        }
        Ok(Some(Session {
            peer: fields[0]
                .parse()
                .map_err(|_| format!("invalid session peer {}", fields[0]))?,
            cap: fields[1]
                .parse()
                .map_err(|_| format!("invalid session cap {}", fields[1]))?,
            phase: fields[2]
                .parse()
                .map_err(|_| format!("invalid session phase {}", fields[2]))?,
            granted: bool_from(fields[3])?,
            sealed: bool_from(fields[4])?,
            drained: bool_from(fields[5])?,
        }))
    })?;
    Ok(Lifecycle {
        peer_caps,
        peer_present,
        blocked,
        seeds,
        conns,
        streams,
        sessions,
    })
}

pub fn parse_event(text: &str) -> Result<Event, String> {
    let parts: Vec<&str> = text.split_whitespace().collect();
    let number = |index: usize| -> Result<u32, String> {
        parts
            .get(index)
            .ok_or_else(|| format!("missing argument {index}: {text}"))?
            .parse()
            .map_err(|_| format!("invalid number: {text}"))
    };
    let target = |index: usize| -> Result<bool, String> {
        match parts.get(index).copied() {
            Some("node") => Ok(true),
            Some("wrong") => Ok(false),
            other => Err(format!("invalid target {other:?}: {text}")),
        }
    };
    match parts.first().copied() {
        Some("grant") => Ok(Event::Grant(number(1)?, number(2)?)),
        Some("revoke") => Ok(Event::Revoke(number(1)?, number(2)?)),
        Some("drop") => Ok(Event::Drop(number(1)?)),
        Some("restart") => Ok(Event::Restart),
        Some("connect") => Ok(Event::Connect(number(1)?, number(2)?, number(3)?)),
        Some("disconnect") => Ok(Event::Disconnect(number(1)?)),
        Some("open") => Ok(Event::OpenStream(
            number(1)?,
            number(2)?,
            number(3)?,
            target(4)?,
        )),
        Some("start") => Ok(Event::StartStream(number(1)?)),
        Some("effect") => Ok(Event::EffectStream(number(1)?)),
        Some("startSession") => Ok(Event::StartSession(
            number(1)?,
            number(2)?,
            number(3)?,
            target(4)?,
        )),
        Some("effectSession") => Ok(Event::EffectSession(number(1)?)),
        Some("controlSession") => Ok(Event::ControlSession(number(1)?)),
        Some("cancelSession") => Ok(Event::CancelSession(number(1)?)),
        Some("releaseSession") => Ok(Event::ReleaseSession(number(1)?)),
        Some("aclChange") => Ok(Event::AclChange),
        other => Err(format!("unknown event {other:?}: {text}")),
    }
}

pub fn state_key(state: &Lifecycle) -> String {
    let caps = state
        .peer_caps
        .iter()
        .map(u32::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let conns = state
        .conns
        .iter()
        .map(|conn| match conn {
            None => "-".to_owned(),
            Some(conn) => format!(
                "{}/{}/{}/{}",
                conn.peer,
                conn.gate,
                conn.baseline,
                if conn.is_open { "1" } else { "0" }
            ),
        })
        .collect::<Vec<_>>()
        .join(",");
    let streams = state
        .streams
        .iter()
        .map(|stream| match stream {
            None => "-".to_owned(),
            Some(stream) => format!(
                "{}/{}/{}/{}/{}",
                stream.conn,
                stream.cap,
                if stream.target_ok { "1" } else { "0" },
                stream.phase,
                if stream.granted { "1" } else { "0" }
            ),
        })
        .collect::<Vec<_>>()
        .join(",");
    let sessions = state
        .sessions
        .iter()
        .map(|session| match session {
            None => "-".to_owned(),
            Some(session) => format!(
                "{}/{}/{}/{}/{}/{}",
                session.peer,
                session.cap,
                session.phase,
                if session.granted { "1" } else { "0" },
                if session.sealed { "1" } else { "0" },
                if session.drained { "1" } else { "0" }
            ),
        })
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "{}|{}|{}|{}|{}|{}|{}",
        caps, state.peer_present, state.blocked, state.seeds, conns, streams, sessions
    )
}

/// Expected result for one `(state, event)` cell: absent, denied, or the
/// index of the resulting state.
pub type Expected = Option<Option<usize>>;

/// The total Lean transition table: every reachable state crossed with every
/// event in the declared alphabet.
#[derive(Debug)]
pub struct CoreTable {
    pub bounds: String,
    pub states: Vec<Lifecycle>,
    pub events: Vec<Event>,
    pub expected: Vec<Vec<Expected>>,
    pub rows: usize,
}

pub fn load_core_table(path: &Path) -> Result<CoreTable, String> {
    let text =
        fs::read_to_string(path).map_err(|error| format!("read {}: {error}", path.display()))?;
    parse_core_table(&text)
}

pub fn parse_core_table(text: &str) -> Result<CoreTable, String> {
    let mut bounds = String::new();
    let mut declared_states = None;
    let mut declared_events = None;
    let mut declared_rows = None;
    let mut states: Vec<Option<Lifecycle>> = Vec::new();
    let mut events: Vec<Option<Event>> = Vec::new();
    let mut expected: Vec<Vec<Expected>> = Vec::new();
    let mut parsed_rows = 0usize;
    for (line_number, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix('#') {
            bounds = rest
                .trim()
                .strip_prefix("bounds=")
                .unwrap_or(rest.trim())
                .to_owned();
            continue;
        }
        if let Some(rest) = line.strip_prefix("states ") {
            declared_states = Some(
                rest.parse::<usize>()
                    .map_err(|_| format!("line {}: invalid state count", line_number + 1))?,
            );
        } else if let Some(rest) = line.strip_prefix("events ") {
            declared_events = Some(
                rest.parse::<usize>()
                    .map_err(|_| format!("line {}: invalid event count", line_number + 1))?,
            );
        } else if let Some(rest) = line.strip_prefix("rows ") {
            declared_rows = Some(
                rest.parse::<usize>()
                    .map_err(|_| format!("line {}: invalid row count", line_number + 1))?,
            );
        } else if let Some(rest) = line.strip_prefix("state ") {
            let (index, key) = rest
                .split_once(' ')
                .ok_or_else(|| format!("line {}: invalid state record", line_number + 1))?;
            let index = index
                .parse::<usize>()
                .map_err(|_| format!("line {}: invalid state index", line_number + 1))?;
            if states.len() <= index {
                states.resize(index + 1, None);
            }
            if states[index].is_some() {
                return Err(format!("line {}: duplicate state index", line_number + 1));
            }
            states[index] = Some(parse_state(key)?);
        } else if let Some(rest) = line.strip_prefix("row ") {
            let (state_index, rest) = rest
                .split_once(' ')
                .ok_or_else(|| format!("line {}: invalid row record", line_number + 1))?;
            let (event_index, rest) = rest
                .split_once(' ')
                .ok_or_else(|| format!("line {}: invalid row record", line_number + 1))?;
            let state_index = state_index
                .parse::<usize>()
                .map_err(|_| format!("line {}: invalid row state", line_number + 1))?;
            let event_index = event_index
                .parse::<usize>()
                .map_err(|_| format!("line {}: invalid row event", line_number + 1))?;
            let (event_text, result) = if let Some(event_text) = rest.strip_suffix(" deny") {
                (event_text, None)
            } else {
                let (event_text, target) = rest
                    .rsplit_once(" ok ")
                    .ok_or_else(|| format!("line {}: invalid row result", line_number + 1))?;
                let target = target
                    .parse::<usize>()
                    .map_err(|_| format!("line {}: invalid row target", line_number + 1))?;
                (event_text, Some(target))
            };
            let event = parse_event(event_text)?;
            let event_count = declared_events
                .ok_or_else(|| format!("line {}: row before event count", line_number + 1))?;
            if event_index >= event_count {
                return Err(format!(
                    "line {}: event index {event_index} outside declared count {event_count}",
                    line_number + 1
                ));
            }
            if events.len() <= event_index {
                events.resize(event_index + 1, None);
            }
            match events[event_index] {
                Some(existing) if existing != event => {
                    return Err(format!(
                        "line {}: event index {event_index} has conflicting spellings",
                        line_number + 1
                    ));
                }
                Some(_) => {}
                None => events[event_index] = Some(event),
            }
            if expected.len() <= state_index {
                expected.resize_with(state_index + 1, || vec![None; event_count]);
            }
            let row = &mut expected[state_index];
            if row.len() <= event_index {
                row.resize(event_count, None);
            }
            if row[event_index].is_some() {
                return Err(format!(
                    "line {}: duplicate ({state_index}, {event_index}) row",
                    line_number + 1
                ));
            }
            row[event_index] = Some(result);
            parsed_rows += 1;
        } else {
            return Err(format!("line {}: unknown record {line}", line_number + 1));
        }
    }
    let state_count = declared_states.ok_or("missing state count")?;
    let event_count = declared_events.ok_or("missing event count")?;
    let row_count = declared_rows.ok_or("missing row count")?;
    if states.len() != state_count {
        return Err(format!(
            "state count mismatch: header {state_count}, parsed {}",
            states.len()
        ));
    }
    let states = states
        .into_iter()
        .map(|state| state.ok_or_else(|| "missing state record".to_owned()))
        .collect::<Result<Vec<_>, _>>()?;
    if events.len() != event_count {
        return Err(format!(
            "event count mismatch: header {event_count}, parsed {}",
            events.len()
        ));
    }
    let events = events
        .into_iter()
        .map(|event| event.ok_or_else(|| "missing event record".to_owned()))
        .collect::<Result<Vec<_>, _>>()?;
    if row_count != state_count * event_count {
        return Err(format!(
            "row count mismatch: header {row_count}, expected {}",
            state_count * event_count
        ));
    }
    if parsed_rows != row_count {
        return Err(format!(
            "row count mismatch: header {row_count}, parsed {parsed_rows}"
        ));
    }
    if expected.len() != state_count {
        return Err("row table is missing a source state".to_owned());
    }
    for (state_index, row) in expected.iter().enumerate() {
        if row.len() != event_count {
            return Err(format!(
                "state {state_index} has {} rows, expected {event_count}",
                row.len()
            ));
        }
        for (event_index, cell) in row.iter().enumerate() {
            let Some(result) = cell else {
                return Err(format!(
                    "missing transition row for state {state_index}, event {event_index}"
                ));
            };
            if let Some(target) = result
                && *target >= states.len()
            {
                return Err(format!(
                    "target {target} for state {state_index}, event {event_index} is out of range"
                ));
            }
        }
    }
    Ok(CoreTable {
        bounds,
        states,
        events,
        expected,
        rows: parsed_rows,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEADER: &str = "# bounds=1,1,1,1,1\nstates 1\nevents 1\nrows 1\n";

    fn state_line() -> &'static str {
        "state 0 0|0|0|0|-|-|-\n"
    }

    #[test]
    fn complete_table_parses() {
        let text = format!("{HEADER}{}row 0 0 restart ok 0\n", state_line());
        let table = parse_core_table(&text).expect("parse");
        assert_eq!(table.rows, 1);
        assert_eq!(table.events.len(), 1);
        assert_eq!(table.states.len(), 1);
        assert_eq!(table.expected[0][0], Some(Some(0)));
    }

    #[test]
    fn missing_row_is_rejected() {
        let text = format!(
            "# bounds=1,1,1,1,1\nstates 1\nevents 2\nrows 1\n{}row 0 0 restart ok 0\n",
            state_line()
        );
        let error = parse_core_table(&text).expect_err("missing row");
        assert!(error.contains("event count mismatch") || error.contains("row count mismatch"));
    }

    #[test]
    fn duplicate_row_is_rejected() {
        let text = format!(
            "# bounds=1,1,1,1,1\nstates 1\nevents 1\nrows 1\n{}row 0 0 restart ok 0\nrow 0 0 restart ok 0\n",
            state_line()
        );
        let error = parse_core_table(&text).expect_err("duplicate row");
        assert!(error.contains("row count mismatch") || error.contains("duplicate"));
    }

    #[test]
    fn out_of_range_target_is_rejected() {
        let text = format!("{HEADER}{}row 0 0 restart ok 1\n", state_line());
        let error = parse_core_table(&text).expect_err("out of range target");
        assert!(error.contains("out of range"));
    }
}
