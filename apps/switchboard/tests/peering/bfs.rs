//! Replay the finite BFS transition table against the production ACL and the
//! bounded connection/stream/session authority predicates.
//!
//! Every exported edge is loaded as a canonical source state, applied through
//! the same `Access` methods the runtime uses, and compared field-for-field with
//! the canonical destination state. No reachability trace is trusted: each edge
//! independently proves that the Rust transition agrees with Lean.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use iroh::{PublicKey, SecretKey};
use switchboard::access::{Access, Capability};

const SELF: u8 = 9;

fn self_key() -> PublicKey {
    SecretKey::from_bytes(&[SELF; 32]).public()
}

fn peer_key(p: u32) -> PublicKey {
    let mut bytes = [0u8; 32];
    bytes[..4].copy_from_slice(&p.to_le_bytes());
    bytes[31] = 0xb1;
    SecretKey::from_bytes(&bytes).public()
}

fn cap_from(index: u32) -> Option<Capability> {
    match index {
        0 => Some(Capability::Shell),
        1 => Some(Capability::Copy),
        2 => Some(Capability::Telemetry),
        3 => Some(Capability::Machine),
        _ => None,
    }
}

fn cap_mask(caps: &BTreeSet<Capability>) -> u32 {
    let mut mask = 0;
    for cap in caps {
        mask |= match cap {
            Capability::Shell => 1,
            Capability::Copy => 2,
            Capability::Telemetry => 4,
            Capability::Machine => 8,
        };
    }
    mask
}

fn caps_from_mask(mask: u32) -> BTreeSet<Capability> {
    let mut caps = BTreeSet::new();
    for (index, cap) in [
        Capability::Shell,
        Capability::Copy,
        Capability::Telemetry,
        Capability::Machine,
    ]
    .into_iter()
    .enumerate()
    {
        if mask & (1 << index) != 0 {
            caps.insert(cap);
        }
    }
    caps
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ConnAbs {
    peer: u32,
    gate: u32,
    /// Capabilities observed when the connection was accepted.
    baseline: u32,
    is_open: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct StreamAbs {
    conn: u32,
    cap: u32,
    target_ok: bool,
    phase: u32,
    granted: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SessionAbs {
    peer: u32,
    cap: u32,
    phase: u32,
    granted: bool,
    sealed: bool,
    drained: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AbsState {
    peer_caps: Vec<u32>,
    peer_present: u128,
    blocked: u128,
    seeds: u128,
    conns: Vec<Option<ConnAbs>>,
    streams: Vec<Option<StreamAbs>>,
    sessions: Vec<Option<SessionAbs>>,
}

#[derive(Clone, Copy, Debug)]
enum Event {
    Grant(u32, u32),
    Revoke(u32, u32),
    Drop(u32),
    Restart,
    Connect(u32, u32, u32),
    Disconnect(u32),
    Open(u32, u32, u32, bool),
    Start(u32),
    Effect(u32),
    StartSession(u32, u32, u32, bool),
    EffectSession(u32),
    ControlSession(u32),
    CancelSession(u32),
    ReleaseSession(u32),
    AclChange,
}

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

fn parse_state(line: &str) -> Result<AbsState, String> {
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
        .parse::<u128>()
        .map_err(|_| format!("invalid peer present mask {}", parts[1]))?;
    let blocked = parts[2]
        .parse::<u128>()
        .map_err(|_| format!("invalid blocked mask {}", parts[2]))?;
    let seeds = parts[3]
        .parse::<u128>()
        .map_err(|_| format!("invalid seeds mask {}", parts[3]))?;
    let conns = parse_list(parts[4], |value| {
        if value == "-" {
            return Ok(None);
        }
        let fields: Vec<&str> = value.split('/').collect();
        if fields.len() != 4 {
            return Err(format!("invalid connection {value}"));
        }
        Ok(Some(ConnAbs {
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
        Ok(Some(StreamAbs {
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
        Ok(Some(SessionAbs {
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
    Ok(AbsState {
        peer_caps,
        peer_present,
        blocked,
        seeds,
        conns,
        streams,
        sessions,
    })
}

fn parse_event(text: &str) -> Result<Event, String> {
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
        Some("open") => Ok(Event::Open(number(1)?, number(2)?, number(3)?, target(4)?)),
        Some("start") => Ok(Event::Start(number(1)?)),
        Some("effect") => Ok(Event::Effect(number(1)?)),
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

struct Machine {
    access: Access,
    peers: usize,
    conns: Vec<Option<ConnAbs>>,
    streams: Vec<Option<StreamAbs>>,
    sessions: Vec<Option<SessionAbs>>,
}

impl Machine {
    fn fork(&self, deep_acl: bool) -> Self {
        Self {
            access: if deep_acl {
                self.access.duplicate()
            } else {
                self.access.clone()
            },
            peers: self.peers,
            conns: self.conns.clone(),
            streams: self.streams.clone(),
            sessions: self.sessions.clone(),
        }
    }

    fn from_state(state: &AbsState) -> Result<Self, String> {
        if state.seeds != 0 {
            return Err("BFS corpus carries seeds that in-memory Access cannot set".into());
        }
        let node = self_key();
        let access = Access::in_memory(node, []);
        for p in 1..state.peer_caps.len() as u32 {
            let present = state.peer_present & (1u128 << p) != 0;
            let blocked = state.blocked & (1u128 << p) != 0;
            let caps = state.peer_caps[p as usize];
            if present || blocked || caps != 0 {
                access
                    .grant(peer_key(p), Some(caps_from_mask(caps)), None)
                    .map_err(|error| format!("seed grant {p}: {error:#}"))?;
            }
            if blocked {
                access
                    .drop_peer(peer_key(p))
                    .map_err(|error| format!("seed drop {p}: {error:#}"))?;
            }
        }
        Ok(Self {
            access,
            peers: state.peer_caps.len(),
            conns: state.conns.clone(),
            streams: state.streams.clone(),
            sessions: state.sessions.clone(),
        })
    }

    fn state(&self) -> AbsState {
        let snapshot = self.access.snapshot();
        let mut peer_caps = vec![0; self.peers];
        let mut peer_present = 0u128;
        let mut blocked = 0u128;
        let mut seeds = 0u128;
        for p in 1..peer_caps.len() as u32 {
            let key = peer_key(p);
            peer_caps[p as usize] = snapshot
                .grants()
                .get(&key)
                .map_or(0, |grant| cap_mask(&grant.caps));
            if snapshot.grants().contains_key(&key) {
                peer_present |= 1u128 << p;
            }
            if snapshot.blocked().contains(&key) {
                blocked |= 1u128 << p;
            }
            if snapshot.seeds().contains(&key) {
                seeds |= 1u128 << p;
            }
        }
        AbsState {
            peer_caps,
            peer_present,
            blocked,
            seeds,
            conns: self.conns.clone(),
            streams: self.streams.clone(),
            sessions: self.sessions.clone(),
        }
    }

    fn gate_allows(&self, peer: u32, gate: u32) -> bool {
        match gate {
            0 => true,
            1 => self.access.allows(&peer_key(peer), Capability::Telemetry),
            2 => self.access.allows(&peer_key(peer), Capability::Machine),
            _ => false,
        }
    }

    fn cap_mask(&self, peer: u32) -> u32 {
        cap_mask(&self.access.snapshot().caps_owned(&peer_key(peer)))
    }

    /// Close every connection owned by `peer` and cancel its still-open
    /// streams, matching `Authority::close_peer` / the Lean `revokePeer`.
    fn revoke_peer(&mut self, peer: u32) {
        let owners: Vec<Option<u32>> = self
            .conns
            .iter()
            .map(|conn| conn.as_ref().map(|conn| conn.peer))
            .collect();
        for conn in self.conns.iter_mut().flatten() {
            if conn.peer == peer {
                conn.is_open = false;
            }
        }
        for stream in self.streams.iter_mut().flatten() {
            if stream.phase == 0
                && owners.get(stream.conn as usize).copied().flatten() == Some(peer)
            {
                stream.phase = 2;
            }
        }
    }

    fn refresh_conns(&mut self) {
        for conn in self.conns.iter_mut().flatten() {
            let admitted = self.access.is_admitted(&peer_key(conn.peer));
            let gated = match conn.gate {
                0 => true,
                1 => self
                    .access
                    .allows(&peer_key(conn.peer), Capability::Telemetry),
                2 => self
                    .access
                    .allows(&peer_key(conn.peer), Capability::Machine),
                _ => false,
            };
            let caps = cap_mask(&self.access.snapshot().caps_owned(&peer_key(conn.peer)));
            let baseline_ok = conn.baseline & !caps == 0;
            conn.is_open = conn.is_open && admitted && gated && baseline_ok;
            if conn.is_open {
                conn.baseline = caps;
            }
        }
        for stream in self.streams.iter_mut().flatten() {
            if !self
                .conns
                .get(stream.conn as usize)
                .is_some_and(|conn| conn.as_ref().is_some_and(|conn| conn.is_open))
            {
                stream.phase = 2;
            }
        }
    }

    fn apply(&mut self, event: &Event) -> Result<bool, String> {
        match event {
            Event::Grant(p, mask) => {
                if *p == 0 || *p as usize >= self.peers {
                    return Ok(false);
                }
                self.access
                    .grant(peer_key(*p), Some(caps_from_mask(*mask)), None)
                    .map_err(|error| format!("grant {p}: {error:#}"))?;
                self.refresh_conns();
                Ok(true)
            }
            Event::Revoke(p, cap) => {
                if *p == 0 || *p as usize >= self.peers {
                    return Ok(false);
                }
                let Some(cap) = cap_from(*cap) else {
                    return Ok(false);
                };
                self.access
                    .revoke(peer_key(*p), Some(BTreeSet::from([cap])))
                    .map_err(|error| format!("revoke {p}: {error:#}"))?;
                self.revoke_peer(*p);
                Ok(true)
            }
            Event::Drop(p) => {
                if *p == 0 || *p as usize >= self.peers {
                    return Ok(false);
                }
                if self.access.drop_peer(peer_key(*p)).is_err() {
                    return Ok(false);
                }
                self.revoke_peer(*p);
                Ok(true)
            }
            Event::Restart => {
                self.conns.fill(None);
                self.streams.fill(None);
                self.sessions.fill(None);
                Ok(true)
            }
            Event::Connect(slot, p, gate) => {
                let slot = *slot as usize;
                if slot >= self.conns.len()
                    || self.conns[slot].is_some()
                    || !self.access.is_admitted(&peer_key(*p))
                    || !self.gate_allows(*p, *gate)
                {
                    return Ok(false);
                }
                let baseline = self.cap_mask(*p);
                self.conns[slot] = Some(ConnAbs {
                    peer: *p,
                    gate: *gate,
                    baseline,
                    is_open: true,
                });
                Ok(true)
            }
            Event::Disconnect(slot) => {
                let slot = *slot as usize;
                let Some(conn) = self.conns.get_mut(slot) else {
                    return Ok(false);
                };
                let Some(conn) = conn else {
                    return Ok(false);
                };
                conn.is_open = false;
                let peer = conn.peer;
                self.revoke_peer(peer);
                Ok(true)
            }
            Event::Open(slot, conn, cap, target_ok) => {
                let slot = *slot as usize;
                let conn_slot = *conn as usize;
                if slot >= self.streams.len() || self.streams[slot].is_some() || *cap >= 2 {
                    return Ok(false);
                }
                let Some(Some(conn_state)) = self.conns.get(conn_slot) else {
                    return Ok(false);
                };
                let Some(capability) = cap_from(*cap) else {
                    return Ok(false);
                };
                if !conn_state.is_open
                    || !*target_ok
                    || !self.access.is_admitted(&peer_key(conn_state.peer))
                    || !self.access.allows(&peer_key(conn_state.peer), capability)
                {
                    return Ok(false);
                }
                self.streams[slot] = Some(StreamAbs {
                    conn: *conn,
                    cap: *cap,
                    target_ok: *target_ok,
                    phase: 0,
                    granted: false,
                });
                Ok(true)
            }
            Event::Start(slot) => {
                let slot = *slot as usize;
                let Some(Some(stream)) = self.streams.get(slot) else {
                    return Ok(false);
                };
                let Some(Some(conn)) = self.conns.get(stream.conn as usize) else {
                    return Ok(false);
                };
                let Some(cap) = cap_from(stream.cap) else {
                    return Ok(false);
                };
                if stream.phase != 0
                    || !stream.target_ok
                    || !conn.is_open
                    || !self.access.allows(&peer_key(conn.peer), cap)
                {
                    return Ok(false);
                }
                self.streams[slot].as_mut().unwrap().phase = 1;
                self.streams[slot].as_mut().unwrap().granted = true;
                Ok(true)
            }
            Event::Effect(slot) => {
                let Some(Some(stream)) = self.streams.get(*slot as usize) else {
                    return Ok(false);
                };
                Ok(stream.phase == 1 && stream.granted && stream.target_ok)
            }
            Event::StartSession(slot, p, cap, target_ok) => {
                let slot = *slot as usize;
                if slot >= self.sessions.len() || self.sessions[slot].is_some() {
                    return Ok(false);
                }
                if *cap != 0 {
                    return Ok(false);
                }
                let Some(capability) = cap_from(*cap) else {
                    return Ok(false);
                };
                if !target_ok || !self.access.allows(&peer_key(*p), capability) {
                    return Ok(false);
                }
                self.sessions[slot] = Some(SessionAbs {
                    peer: *p,
                    cap: *cap,
                    phase: 1,
                    granted: true,
                    sealed: false,
                    drained: false,
                });
                Ok(true)
            }
            Event::EffectSession(slot) => {
                let Some(Some(session)) = self.sessions.get(*slot as usize) else {
                    return Ok(false);
                };
                Ok(session.phase == 1 && session.granted)
            }
            Event::ControlSession(slot) => {
                let Some(Some(session)) = self.sessions.get(*slot as usize) else {
                    return Ok(false);
                };
                Ok(session.phase == 1 && session.granted)
            }
            Event::CancelSession(slot) => {
                let Some(Some(session)) = self.sessions.get_mut(*slot as usize) else {
                    return Ok(false);
                };
                if session.phase != 0 && session.phase != 1 {
                    return Ok(false);
                }
                session.phase = 4;
                Ok(true)
            }
            Event::ReleaseSession(slot) => {
                let Some(Some(session)) = self.sessions.get_mut(*slot as usize) else {
                    return Ok(false);
                };
                if session.phase != 2 || !session.sealed {
                    return Ok(false);
                }
                session.phase = 3;
                Ok(true)
            }
            Event::AclChange => {
                self.refresh_conns();
                Ok(true)
            }
        }
    }
}

fn state_key(state: &AbsState) -> String {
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

/// Replay every edge in a canonical BFS transition table.
pub fn run(path: &Path) -> Result<usize, String> {
    let text =
        fs::read_to_string(path).map_err(|error| format!("read {}: {error}", path.display()))?;
    let mut states: Vec<Option<AbsState>> = Vec::new();
    let mut edges: Vec<(usize, Event, usize)> = Vec::new();
    let mut expected_states = None;
    let mut expected_edges = None;
    for (line_number, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("states ") {
            expected_states = Some(
                rest.parse::<usize>()
                    .map_err(|_| format!("line {}: invalid state count", line_number + 1))?,
            );
        } else if let Some(rest) = line.strip_prefix("state ") {
            let (index, key) = rest
                .split_once(' ')
                .ok_or_else(|| format!("line {}: invalid state", line_number + 1))?;
            let index = index
                .parse::<usize>()
                .map_err(|_| format!("line {}: invalid state index", line_number + 1))?;
            if states.len() <= index {
                states.resize(index + 1, None);
            }
            states[index] = Some(parse_state(key)?);
        } else if let Some(rest) = line.strip_prefix("edge ") {
            let parts: Vec<&str> = rest.split('|').collect();
            if parts.len() != 3 {
                return Err(format!("line {}: invalid edge", line_number + 1));
            }
            edges.push((
                parts[0]
                    .parse()
                    .map_err(|_| format!("line {}: invalid edge source", line_number + 1))?,
                parse_event(parts[1])?,
                parts[2]
                    .parse()
                    .map_err(|_| format!("line {}: invalid edge target", line_number + 1))?,
            ));
        } else if let Some(rest) = line.strip_prefix("edges ") {
            expected_edges = Some(
                rest.parse::<usize>()
                    .map_err(|_| format!("line {}: invalid edge count", line_number + 1))?,
            );
        } else {
            return Err(format!("line {}: unknown record {line}", line_number + 1));
        }
    }
    let states = states
        .into_iter()
        .map(|state| state.ok_or_else(|| "missing state record".to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    let total_edges = edges.len();
    if let Some(expected) = expected_states
        && expected != states.len()
    {
        return Err(format!(
            "state count mismatch: header {expected}, parsed {}",
            states.len()
        ));
    }
    if let Some(expected) = expected_edges
        && expected != edges.len()
    {
        return Err(format!(
            "edge count mismatch: header {expected}, parsed {}",
            edges.len()
        ));
    }
    edges.sort_by_key(|(source, _, _)| *source);
    let mut edges = edges.into_iter().peekable();
    while let Some((source, _, _)) = edges.peek().copied() {
        let source_state = states
            .get(source)
            .ok_or_else(|| format!("edge source {source} has no state"))?;
        let base = Machine::from_state(source_state)?;
        while let Some((_, event, target)) =
            edges.next_if(|(edge_source, _, _)| *edge_source == source)
        {
            let target_state = states
                .get(target)
                .ok_or_else(|| format!("edge target {target} has no state"))?;
            let deep_acl = matches!(
                event,
                Event::Grant(..) | Event::Revoke(..) | Event::Drop(..)
            );
            let mut machine = base.fork(deep_acl);
            if !machine.apply(&event)? {
                return Err(format!(
                    "edge: Rust rejected an edge the BFS accepted: {} -> {}",
                    state_key(source_state),
                    state_key(target_state)
                ));
            }
            let actual = machine.state();
            if &actual != target_state {
                return Err(format!(
                    "edge: state mismatch\n  source: {}\n  event:  {:?}\n  expected: {}\n  actual:   {}",
                    state_key(source_state),
                    event,
                    state_key(target_state),
                    state_key(&actual)
                ));
            }
        }
    }
    Ok(total_edges)
}
