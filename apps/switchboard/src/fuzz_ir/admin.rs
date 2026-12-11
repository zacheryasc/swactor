//! `admin`: real local admin protocol histories over a temporary ACL and peer
//! map. The oracle is a local model of the protocol contract: a request either
//! leaves the revision unchanged (read/reject) or advances it by exactly one
//! (mutation), and mutation results match the ACL semantics.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::sync::Arc;

use distribution::crypto::Keypair;
use distribution::peer_record::PeerRecord;
use distribution::peer_record_actor::{PeerMap, PeerMapView};
use iroh::{PublicKey, SecretKey};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::admin::{MAX_LIST, MAX_RECORDS, VERSION, handle, parse_args};
use switchboard::access::{Access, Capability, MAX_BLOCKED, MAX_LABEL, MAX_PEERS};
use switchboard::authority::Authority;

use super::support::Random;

const SELF: u8 = 9;
const MAX_OPS: usize = 64;
const MAX_ARGS: usize = 8;
const MAX_BYTES: usize = 4096;

fn key(byte: u8) -> PublicKey {
    SecretKey::from_bytes(&[byte; 32]).public()
}

/// Distinct keys for bulk grants, encoded in the low two seed bytes.
fn flood_key(index: u16) -> PublicKey {
    let mut bytes = [0u8; 32];
    bytes[0] = index as u8;
    bytes[1] = (index >> 8) as u8;
    SecretKey::from_bytes(&bytes).public()
}

fn blocked_key(index: u16) -> PublicKey {
    let mut bytes = [0u8; 32];
    bytes[0] = index as u8;
    bytes[1] = (index >> 8) as u8;
    bytes[2] = 0xbb;
    SecretKey::from_bytes(&bytes).public()
}

fn capability_set(mask: u8) -> BTreeSet<Capability> {
    let mut set = BTreeSet::new();
    if mask & 1 != 0 {
        set.insert(Capability::Shell);
    }
    if mask & 2 != 0 {
        set.insert(Capability::Copy);
    }
    if mask & 4 != 0 {
        set.insert(Capability::Telemetry);
    }
    if mask & 8 != 0 {
        set.insert(Capability::Machine);
    }
    set
}

fn caps_json(mask: Option<u8>) -> Value {
    match mask {
        Some(mask) => {
            let mut names = Vec::new();
            for (bit, name) in [(1, "shell"), (2, "copy"), (4, "telemetry"), (8, "machine")] {
                if mask & bit != 0 {
                    names.push(name);
                }
            }
            json!(names)
        }
        None => Value::Null,
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Label {
    None,
    Text(String),
    Empty,
    Maximum,
    TooLong,
    Control,
}

impl Label {
    fn value(&self) -> Option<String> {
        match self {
            Self::None => None,
            Self::Text(text) => Some(text.clone()),
            Self::Empty => Some(String::new()),
            Self::Maximum => Some("l".repeat(MAX_LABEL)),
            Self::TooLong => Some("l".repeat(MAX_LABEL + 1)),
            Self::Control => Some("bad\u{7}label".to_owned()),
        }
    }

    fn valid(&self) -> bool {
        !matches!(self, Self::Empty | Self::TooLong | Self::Control)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArgsExpect {
    ParseError,
    Read,
    Mutate,
    Reject,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    Load {
        seeds: u8,
    },
    Status,
    Peers {
        ok: bool,
    },
    Grant {
        peer: u8,
        caps: Option<u8>,
        label: Label,
    },
    Revoke {
        peer: u8,
        caps: Option<u8>,
    },
    Drop {
        peer: u8,
    },
    Reject {
        bytes: Vec<u8>,
    },
    Args {
        command: String,
        args: Vec<String>,
        expect: ArgsExpect,
    },
    AddRecord {
        index: u16,
        revision: u64,
        relay: u8,
        label: u8,
    },
    /// Write a complete ACL document (peers/blocked) and load it.
    Document {
        peers: u16,
        blocked: u16,
        label: Label,
    },
    Inspect,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub seed: u64,
    pub ops: Vec<Op>,
}

fn reject(bytes: Value) -> Op {
    Op::Reject {
        bytes: serde_json::to_vec(&bytes).expect("reject case serializes"),
    }
}

fn args(command: &str, values: &[&str], expect: ArgsExpect) -> Op {
    Op::Args {
        command: command.to_owned(),
        args: values.iter().map(|value| (*value).to_owned()).collect(),
        expect,
    }
}

pub fn seeds() -> Vec<Case> {
    let peer = key(1);
    vec![
        Case {
            seed: 0,
            ops: vec![
                Op::Status,
                Op::Peers { ok: true },
                Op::Grant {
                    peer: 1,
                    caps: Some(1),
                    label: Label::Text("edge".to_owned()),
                },
                Op::Inspect,
                Op::Revoke {
                    peer: 1,
                    caps: None,
                },
                Op::Drop { peer: 1 },
                Op::Peers { ok: true },
            ],
        },
        Case {
            seed: 1,
            ops: vec![
                reject(json!({"version": 2, "op": "status"})),
                reject(json!({"version": 1, "op": "unknown"})),
                Op::Reject {
                    bytes: b"{not json".to_vec(),
                },
                Op::Reject {
                    bytes: br#"{"version":1,"version":1,"op":"status"}"#.to_vec(),
                },
                reject(json!({"op": "status"})),
                reject(json!({"version": 1, "op": "grant", "key": key(9).to_string()})),
                reject(
                    json!({"version": 1, "op": "grant", "key": peer.to_string(), "caps": "shell"}),
                ),
                reject(json!({"version": 1, "op": "grant", "key": peer.to_string(), "label": ""})),
                reject(
                    json!({"version": 1, "op": "grant", "key": peer.to_string(), "label": "l".repeat(MAX_LABEL + 1)}),
                ),
                reject(json!({"version": 1, "op": "grant", "key": "zz"})),
                reject(json!({"version": 1, "op": "drop", "key": key(9).to_string()})),
                Op::Status,
            ],
        },
        Case {
            seed: 2,
            ops: vec![
                args("status", &[], ArgsExpect::Read),
                args("peers", &[], ArgsExpect::Read),
                args("status", &["extra"], ArgsExpect::ParseError),
                args("grant", &[], ArgsExpect::ParseError),
                args("grant", &["zz"], ArgsExpect::ParseError),
                args("grant", &[&key(2).to_string()], ArgsExpect::Mutate),
                args(
                    "grant",
                    &[
                        &key(3).to_string(),
                        "--caps",
                        "shell,copy",
                        "--label",
                        "edge",
                    ],
                    ArgsExpect::Mutate,
                ),
                args(
                    "grant",
                    &[&key(4).to_string(), "--caps"],
                    ArgsExpect::ParseError,
                ),
                args(
                    "grant",
                    &[&key(4).to_string(), "--label"],
                    ArgsExpect::ParseError,
                ),
                args(
                    "grant",
                    &[&key(4).to_string(), "--bogus", "x"],
                    ArgsExpect::ParseError,
                ),
                args(
                    "grant",
                    &[&key(4).to_string(), "--caps", "bogus"],
                    ArgsExpect::ParseError,
                ),
                args(
                    "grant",
                    &[&key(4).to_string(), "--caps", ""],
                    ArgsExpect::ParseError,
                ),
                args(
                    "grant",
                    &[&key(4).to_string(), "--caps", "shell,,copy"],
                    ArgsExpect::ParseError,
                ),
                args("grant", &[&key(9).to_string()], ArgsExpect::Reject),
                args(
                    "grant",
                    &[&key(5).to_string(), "--label", ""],
                    ArgsExpect::Reject,
                ),
                args("revoke", &[&key(2).to_string()], ArgsExpect::Mutate),
                args(
                    "revoke",
                    &[&key(2).to_string(), "--caps", "shell"],
                    ArgsExpect::Mutate,
                ),
                args(
                    "revoke",
                    &[&key(2).to_string(), "--bogus", "x"],
                    ArgsExpect::ParseError,
                ),
                args("drop", &[&key(2).to_string()], ArgsExpect::Mutate),
                args(
                    "drop",
                    &[&key(2).to_string(), "extra"],
                    ArgsExpect::ParseError,
                ),
                args("drop", &[&key(9).to_string()], ArgsExpect::Reject),
                args("unknown", &[], ArgsExpect::ParseError),
            ],
        },
        Case {
            seed: 3,
            ops: vec![
                Op::Document {
                    peers: 65,
                    blocked: 0,
                    label: Label::Text("bulk".to_owned()),
                },
                Op::AddRecord {
                    index: 100,
                    revision: 1,
                    relay: 0,
                    label: 4,
                },
                Op::Peers { ok: true },
            ],
        },
        Case {
            seed: 4,
            ops: {
                let mut ops = vec![Op::Document {
                    peers: 64,
                    blocked: 0,
                    label: Label::Maximum,
                }];
                for index in 0..32u16 {
                    ops.push(Op::AddRecord {
                        index: 100 + index,
                        revision: u64::from(index),
                        relay: 255,
                        label: MAX_LABEL as u8,
                    });
                }
                ops.push(Op::Peers { ok: false });
                ops
            },
        },
        Case {
            seed: 5,
            ops: vec![
                Op::Document {
                    peers: MAX_PEERS as u16,
                    blocked: MAX_BLOCKED as u16,
                    label: Label::None,
                },
                Op::Grant {
                    peer: 250,
                    caps: None,
                    label: Label::None,
                },
                Op::Drop { peer: 250 },
            ],
        },
    ]
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random((seed ^ 0x6164_6d69_6e00) | 1);
    (0..count)
        .map(|index| {
            let mut ops = vec![Op::Load { seeds: 0 }];
            for _ in 0..(4 + index % 8) {
                ops.push(match random.below(10) {
                    0 => Op::Grant {
                        peer: (random.below(12) + 1) as u8,
                        caps: if random.below(2) == 0 {
                            None
                        } else {
                            Some(random.below(16) as u8)
                        },
                        label: match random.below(4) {
                            0 => Label::None,
                            1 => Label::Text(format!("peer{}", random.below(8))),
                            2 => Label::Maximum,
                            _ => Label::TooLong,
                        },
                    },
                    1 => Op::Revoke {
                        peer: (random.below(12) + 1) as u8,
                        caps: if random.below(2) == 0 {
                            None
                        } else {
                            Some(random.below(16) as u8)
                        },
                    },
                    2 => Op::Drop {
                        peer: (random.below(12) + 1) as u8,
                    },
                    3 => Op::Status,
                    4 => Op::Peers { ok: true },
                    5 => Op::Load {
                        seeds: random.below(4) as u8,
                    },
                    6 => Op::AddRecord {
                        index: 100 + random.below(48) as u16,
                        revision: random.below(8) as u64,
                        relay: random.below(2) as u8 * 255,
                        label: random.below(2) as u8 * 32,
                    },
                    7 => {
                        let peer = (random.below(12) + 1) as u8;
                        reject(json!({
                            "version": 1,
                            "op": "grant",
                            "key": key(peer).to_string(),
                            "caps": ["bogus"],
                        }))
                    }
                    8 => args(
                        "grant",
                        &[&key((random.below(12) + 1) as u8).to_string()],
                        ArgsExpect::Mutate,
                    ),
                    _ => Op::Inspect,
                });
            }
            Case {
                seed: seed ^ index as u64,
                ops,
            }
        })
        .collect()
}

fn handle_access(
    access: &Access,
    map: &PeerMap,
    name: &str,
    bytes: &[u8],
) -> anyhow::Result<Vec<u8>> {
    handle(&Authority::from_access(access.clone()), map, name, bytes)
}

fn decode(bytes: &[u8], context: &str) -> Result<Value, String> {
    serde_json::from_slice(bytes).map_err(|error| format!("{context}: decode response: {error}"))
}

fn accepted(
    access: &Access,
    map: &PeerMap,
    request: &Value,
    context: &str,
) -> Result<Value, String> {
    let bytes =
        serde_json::to_vec(request).map_err(|error| format!("{context}: encode: {error}"))?;
    let response = handle_access(access, map, "node", &bytes)
        .map_err(|error| format!("{context}: expected success: {error:#}"))?;
    let value = decode(&response, context)?;
    if value["ok"] != json!(true) {
        return Err(format!("{context}: response is not ok: {value}"));
    }
    if let Some(version) = value.get("version")
        && version != &json!(VERSION)
    {
        return Err(format!("{context}: response version mismatch: {value}"));
    }
    Ok(value)
}

fn revision(access: &Access) -> u64 {
    access.snapshot().revision()
}

fn record_bytes(index: u16, revision: u64, relay: u8, label: u8) -> PeerRecord {
    let mut seed = [0u8; 32];
    seed[0] = index as u8;
    seed[1] = (index >> 8) as u8;
    let keypair = Keypair::from_bytes(&seed);
    let relay = (relay > 0).then(|| "r".repeat(usize::from(relay)));
    let label = (label > 0).then(|| "l".repeat(usize::from(label)));
    PeerRecord::signed(
        &keypair,
        revision.max(1),
        relay,
        Vec::new(),
        label,
        revision,
    )
}

fn check_entries(
    access: &Access,
    map: &PeerMap,
    peers: &Value,
    context: &str,
) -> Result<(), String> {
    let state = access.snapshot();
    let seeds = state
        .seeds()
        .iter()
        .filter(|key| !state.grants().contains_key(*key) && !state.blocked().contains(*key))
        .count();
    let total = state.grants().len() + seeds + state.blocked().len();
    let expected_entries = total.min(MAX_LIST);
    let entries = peers["peers"]
        .as_array()
        .ok_or_else(|| format!("{context}: peers is not an array: {peers}"))?;
    if entries.len() != expected_entries {
        return Err(format!(
            "{context}: expected {expected_entries} peer entries, got {}",
            entries.len()
        ));
    }
    let omitted = peers["omitted"]
        .as_u64()
        .ok_or_else(|| format!("{context}: omitted is not a number"))?;
    if omitted != (total - expected_entries) as u64 {
        return Err(format!(
            "{context}: expected {} omitted, got {omitted}",
            total - expected_entries
        ));
    }
    let known = map.len();
    if peers["known"] != json!(known) {
        return Err(format!("{context}: known map count mismatch: {peers}"));
    }
    let records = peers["records"]
        .as_array()
        .ok_or_else(|| format!("{context}: records is not an array"))?;
    if records.len() != known.min(MAX_RECORDS) {
        return Err(format!(
            "{context}: expected {} records, got {}",
            known.min(MAX_RECORDS),
            records.len()
        ));
    }
    let records_omitted = peers["records_omitted"]
        .as_u64()
        .ok_or_else(|| format!("{context}: records_omitted is not a number"))?;
    if records_omitted != known.saturating_sub(MAX_RECORDS) as u64 {
        return Err(format!(
            "{context}: expected {} records omitted, got {records_omitted}",
            known.saturating_sub(MAX_RECORDS)
        ));
    }
    Ok(())
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.is_empty() || self.ops.len() > MAX_OPS {
            return Err("admin operation count out of bounds".into());
        }
        for op in &self.ops {
            match op {
                Op::Args { command, args, .. } => {
                    if command.len() > 32 || args.len() > MAX_ARGS {
                        return Err("admin argument count out of bounds".into());
                    }
                }
                Op::Reject { bytes } => {
                    if bytes.len() > MAX_BYTES {
                        return Err("admin reject request out of bounds".into());
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub fn reductions(&self) -> Vec<Self> {
        let mut reduced = Vec::new();
        if self.ops.len() > 1 {
            for index in 0..self.ops.len() {
                let mut candidate = self.clone();
                candidate.ops.remove(index);
                reduced.push(candidate);
            }
        }
        for (index, op) in self.ops.iter().enumerate() {
            if let Op::Grant {
                peer,
                caps,
                label: Label::Text(text),
            } = op
                && !text.is_empty()
            {
                let mut candidate = self.clone();
                candidate.ops[index] = Op::Grant {
                    peer: *peer,
                    caps: *caps,
                    label: Label::None,
                };
                reduced.push(candidate);
            }
        }
        reduced
    }
}

pub fn run(case: &Case) -> Result<Vec<String>, String> {
    case.validate()?;
    let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
    let node = key(SELF);
    let mut access = Access::load(directory.path(), node, BTreeSet::new())
        .map_err(|error| format!("initial load: {error:#}"))?;
    let view: PeerMapView = Arc::new(RwLock::new(BTreeMap::new()));
    let map = PeerMap::new(Arc::clone(&view));
    let mut observations = Vec::new();
    for op in &case.ops {
        match op {
            Op::Load { seeds } => {
                let mut keys = BTreeSet::new();
                for bit in 0..8 {
                    if seeds & (1 << bit) != 0 {
                        keys.insert(key(20 + bit));
                    }
                }
                access = Access::load(directory.path(), node, keys)
                    .map_err(|error| format!("load: {error:#}"))?;
                if revision(&access) != 0 {
                    return Err("load: revision did not reset".into());
                }
                observations.push("loaded".into());
            }
            Op::Status => {
                let state = access.snapshot();
                let response = accepted(
                    &access,
                    &map,
                    &json!({"version": VERSION, "op": "status"}),
                    "status",
                )?;
                if response["revision"] != json!(state.revision())
                    || response["node"] != json!(state.node().to_string())
                    || response["admitted"] != json!(state.admitted().len())
                    || response["grants"] != json!(state.grants().len())
                    || response["blocked"] != json!(state.blocked().len())
                    || response["seeds"] != json!(state.seeds().len())
                    || response["known"] != json!(map.len())
                    || response["name"] != json!("node")
                {
                    return Err(format!("status: response mismatch: {response}"));
                }
                observations.push("status".into());
            }
            Op::Peers { ok } => {
                let bytes = serde_json::to_vec(&json!({"version": VERSION, "op": "peers"}))
                    .map_err(|error| error.to_string())?;
                let result = handle_access(&access, &map, "node", &bytes);
                if *ok {
                    let response = result.map_err(|error| format!("peers: {error:#}"))?;
                    let value = decode(&response, "peers")?;
                    check_entries(&access, &map, &value, "peers")?;
                    observations.push("peers".into());
                } else {
                    if result.is_ok() {
                        return Err("peers: expected response too large".into());
                    }
                    observations.push("peers-rejected".into());
                }
            }
            Op::Grant { peer, caps, label } => {
                let before = access.snapshot();
                let key = key(*peer);
                let value = label.value();
                let expect_ok = *peer != SELF
                    && label.valid()
                    && (before.grants().contains_key(&key) || before.grants().len() < MAX_PEERS);
                let request = json!({
                    "version": VERSION,
                    "op": "grant",
                    "key": key.to_string(),
                    "caps": caps_json(*caps),
                    "label": value,
                });
                let bytes = serde_json::to_vec(&request).map_err(|error| error.to_string())?;
                if !expect_ok {
                    if handle_access(&access, &map, "node", &bytes).is_ok() {
                        return Err(format!("grant: expected rejection for peer {peer}"));
                    }
                    if revision(&access) != before.revision() {
                        return Err("grant: rejection advanced revision".into());
                    }
                    observations.push("grant-rejected".into());
                    continue;
                }
                let response = handle_access(&access, &map, "node", &bytes)
                    .map_err(|error| format!("grant: {error:#}"))?;
                let response = decode(&response, "grant")?;
                if response["revision"] != json!(before.revision() + 1) {
                    return Err(format!("grant: revision mismatch: {response}"));
                }
                let after = access.snapshot();
                if !after.grants().contains_key(&key)
                    || after.blocked().contains(&key)
                    || !after.is_admitted(&key)
                {
                    return Err("grant: peer was not admitted".into());
                }
                if let Some(mask) = caps
                    && after.caps_owned(&key) != capability_set(*mask)
                {
                    return Err("grant: capabilities mismatch".into());
                }
                if let Some(label) = label.value()
                    && after.label(&key) != Some(label.as_str())
                {
                    return Err("grant: label mismatch".into());
                }
                observations.push(format!("grant:{peer}"));
            }
            Op::Revoke { peer, caps } => {
                let before = access.snapshot();
                let key = key(*peer);
                let expected = before.caps_owned(&key);
                let request = json!({
                    "version": VERSION,
                    "op": "revoke",
                    "key": key.to_string(),
                    "caps": caps_json(*caps),
                });
                let response = accepted(&access, &map, &request, "revoke")?;
                if response["revision"] != json!(before.revision() + 1) {
                    return Err("revoke: revision mismatch".into());
                }
                let after = access.snapshot();
                let mut expected = expected;
                match caps {
                    Some(mask) => expected.retain(|cap| !capability_set(*mask).contains(cap)),
                    None => expected.clear(),
                }
                if after.caps_owned(&key) != expected {
                    return Err("revoke: capabilities mismatch".into());
                }
                observations.push(format!("revoke:{peer}"));
            }
            Op::Drop { peer } => {
                let before = access.snapshot();
                let key = key(*peer);
                let expect_ok = *peer != SELF
                    && (before.blocked().contains(&key) || before.blocked().len() < MAX_BLOCKED);
                let request = json!({
                    "version": VERSION,
                    "op": "drop",
                    "key": key.to_string(),
                });
                let bytes = serde_json::to_vec(&request).map_err(|error| error.to_string())?;
                if !expect_ok {
                    if handle_access(&access, &map, "node", &bytes).is_ok() {
                        return Err(format!("drop: expected rejection for peer {peer}"));
                    }
                    if revision(&access) != before.revision() {
                        return Err("drop: rejection advanced revision".into());
                    }
                    observations.push("drop-rejected".into());
                    continue;
                }
                let response = handle_access(&access, &map, "node", &bytes)
                    .map_err(|error| format!("drop: {error:#}"))?;
                let response = decode(&response, "drop")?;
                if response["revision"] != json!(before.revision() + 1) {
                    return Err("drop: revision mismatch".into());
                }
                let after = access.snapshot();
                if after.grants().contains_key(&key)
                    || !after.blocked().contains(&key)
                    || after.is_admitted(&key)
                {
                    return Err("drop: peer was not blocked".into());
                }
                observations.push(format!("drop:{peer}"));
            }
            Op::Reject { bytes } => {
                let before = revision(&access);
                if handle_access(&access, &map, "node", bytes).is_ok() {
                    return Err(format!(
                        "reject: malformed request was accepted: {}",
                        String::from_utf8_lossy(bytes)
                    ));
                }
                if revision(&access) != before {
                    return Err("reject: rejection advanced revision".into());
                }
                observations.push("rejected".into());
            }
            Op::Args {
                command,
                args,
                expect,
            } => {
                let parse = parse_args(command, args.iter().cloned());
                if *expect == ArgsExpect::ParseError {
                    if parse.is_ok() {
                        return Err(format!("args: expected parse error for {command} {args:?}"));
                    }
                    observations.push(format!("args-rejected:{command}"));
                    continue;
                }
                let request = parse.map_err(|error| {
                    format!("args: unexpected parse error for {command} {args:?}: {error:#}")
                })?;
                if request.version != VERSION {
                    return Err("args: parsed request version mismatch".into());
                }
                let bytes = serde_json::to_vec(&request)
                    .map_err(|error| format!("args: encode: {error}"))?;
                let before = revision(&access);
                let result = handle_access(&access, &map, "node", &bytes);
                match expect {
                    ArgsExpect::Read => {
                        result.map_err(|error| format!("args read: {error:#}"))?;
                        if revision(&access) != before {
                            return Err("args: read request advanced revision".into());
                        }
                    }
                    ArgsExpect::Mutate => {
                        result.map_err(|error| format!("args mutate: {error:#}"))?;
                        if revision(&access) != before + 1 {
                            return Err("args: mutation did not advance revision".into());
                        }
                    }
                    ArgsExpect::Reject => {
                        if result.is_ok() {
                            return Err("args: expected handler rejection".into());
                        }
                        if revision(&access) != before {
                            return Err("args: rejection advanced revision".into());
                        }
                    }
                    ArgsExpect::ParseError => unreachable!(),
                }
                observations.push(format!("args:{command}"));
            }
            Op::AddRecord {
                index,
                revision,
                relay,
                label,
            } => {
                let record = record_bytes(*index, *revision, *relay, *label);
                view.write().insert(record.node, record);
                observations.push(format!("record:{index}"));
            }
            Op::Document {
                peers,
                blocked,
                label,
            } => {
                let node = key(SELF);
                let mut peer_map = serde_json::Map::new();
                for index in 0..*peers {
                    let mut grant = serde_json::Map::new();
                    grant.insert("caps".to_owned(), json!(["shell"]));
                    if let Some(value) = label.value() {
                        grant.insert("label".to_owned(), json!(value));
                    }
                    peer_map.insert(flood_key(index).to_string(), Value::Object(grant));
                }
                let blocked_keys: Vec<String> = (0..*blocked)
                    .map(|index| blocked_key(index).to_string())
                    .collect();
                let document = json!({
                    "version": VERSION,
                    "node": node.to_string(),
                    "peers": peer_map,
                    "blocked": blocked_keys,
                });
                fs::write(
                    directory.path().join("access.json"),
                    serde_json::to_vec(&document).map_err(|error| error.to_string())?,
                )
                .map_err(|error| format!("document: write: {error}"))?;
                access = Access::load(directory.path(), node, BTreeSet::new())
                    .map_err(|error| format!("document: load: {error:#}"))?;
                let state = access.snapshot();
                if state.grants().len() != *peers as usize
                    || state.blocked().len() != *blocked as usize
                    || state.revision() != 0
                {
                    return Err(format!(
                        "document: loaded {} grants, {} blocked, revision {}",
                        state.grants().len(),
                        state.blocked().len(),
                        state.revision()
                    ));
                }
                observations.push(format!("document:{peers}:{blocked}"));
            }
            Op::Inspect => {
                let state = access.snapshot();
                observations.push(format!(
                    "revision:{}:grants:{}:blocked:{}:seeds:{}:known:{}",
                    state.revision(),
                    state.grants().len(),
                    state.blocked().len(),
                    state.seeds().len(),
                    map.len()
                ));
            }
        }
    }
    Ok(observations)
}
