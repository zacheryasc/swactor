//! `access`: real ACL load/mutation/corruption/restart histories. Every case
//! runs against a temporary state directory; no production state is touched.
//! Directed operations cover parse errors, unreadable state, durable-commit
//! failures, peer/block ceilings, and label bounds.

use std::collections::BTreeSet;
use std::fs;

use crate::fuzz_ir::support::Random;
use iroh::SecretKey;
use serde::{Deserialize, Serialize};
use switchboard::access::{Access, Capability, MAX_LABEL, MAX_PEERS};

const SELF: u8 = 9;
const MAX_OPS: usize = 1024;
const MAX_FLOOD: u16 = (MAX_PEERS + 1) as u16;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    Load,
    Grant {
        peer: u8,
        /// 0 means "leave caps unchanged"; 255 means no capability set.
        caps: u8,
        /// 0 none, 1 empty, 2 maximum, 3 too long, 4 control byte.
        label: u8,
    },
    Revoke {
        peer: u8,
        /// 255 removes every capability.
        caps: u8,
    },
    Drop {
        peer: u8,
    },
    Corrupt,
    /// Replace the state file with a directory so reads fail with EISDIR.
    Unreadable,
    Restart,
    Inspect,
    ParseCaps {
        /// Index into the directed capability-text table.
        text: u8,
    },
    /// Make the state directory read-only before mutating.
    ReadOnly {
        enabled: bool,
    },
    FloodPeers {
        count: u16,
    },
    FloodBlocked {
        count: u16,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub seed: u64,
    pub ops: Vec<Op>,
}

fn caps(mask: u8) -> BTreeSet<Capability> {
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

fn label(kind: u8) -> Option<String> {
    match kind {
        1 => Some(String::new()),
        2 => Some("x".repeat(MAX_LABEL)),
        3 => Some("x".repeat(MAX_LABEL + 1)),
        4 => Some("bad\u{7}label".to_owned()),
        _ => None,
    }
}

fn text(index: u8) -> &'static str {
    const TEXTS: &[&str] = &[
        "shell,copy",
        "shell",
        " shell , machine ",
        "",
        "bogus",
        "shell,",
        "Shell",
        ",copy",
    ];
    TEXTS[usize::from(index) % TEXTS.len()]
}

fn key(byte: u8) -> iroh::PublicKey {
    SecretKey::from_bytes(&[byte; 32]).public()
}

fn flood_key(index: u16) -> iroh::PublicKey {
    let mut bytes = [0u8; 32];
    bytes[..8].copy_from_slice(&u64::from(index).to_le_bytes());
    bytes[8] = 0xf1;
    SecretKey::from_bytes(&bytes).public()
}

pub fn seeds() -> Vec<Case> {
    vec![
        Case {
            seed: 0,
            ops: vec![
                Op::Load,
                Op::Grant {
                    peer: 1,
                    caps: 1,
                    label: 0,
                },
                Op::Restart,
                Op::Inspect,
            ],
        },
        Case {
            seed: 1,
            ops: vec![
                Op::Load,
                Op::Grant {
                    peer: 1,
                    caps: 3,
                    label: 2,
                },
                Op::Revoke { peer: 1, caps: 1 },
                Op::Drop { peer: 1 },
                Op::Grant {
                    peer: 1,
                    caps: 2,
                    label: 4,
                },
                Op::Restart,
                Op::Inspect,
            ],
        },
        Case {
            seed: 2,
            ops: vec![Op::Load, Op::Corrupt, Op::Load],
        },
        Case {
            seed: 3,
            ops: vec![Op::Load, Op::Unreadable, Op::Load],
        },
        Case {
            seed: 4,
            ops: std::iter::once(Op::Load)
                .chain((0..=4).flat_map(|label| {
                    [
                        Op::Grant {
                            peer: 2,
                            caps: 255,
                            label,
                        },
                        Op::Revoke { peer: 2, caps: 255 },
                        Op::Grant {
                            peer: 2,
                            caps: 0,
                            label,
                        },
                    ]
                }))
                .chain([Op::Inspect])
                .collect(),
        },
        Case {
            seed: 5,
            ops: std::iter::once(Op::Load)
                .chain((0..=7).map(|text| Op::ParseCaps { text }))
                .chain([Op::Inspect])
                .collect(),
        },
        Case {
            seed: 6,
            ops: vec![
                Op::Load,
                Op::ReadOnly { enabled: true },
                Op::Grant {
                    peer: 3,
                    caps: 1,
                    label: 0,
                },
                Op::ReadOnly { enabled: false },
                Op::Inspect,
            ],
        },
        Case {
            seed: 7,
            ops: vec![Op::Load, Op::FloodPeers { count: MAX_FLOOD }, Op::Inspect],
        },
        Case {
            seed: 8,
            ops: vec![Op::Load, Op::FloodBlocked { count: MAX_FLOOD }, Op::Inspect],
        },
        Case {
            seed: 9,
            // The local node can neither grant itself nor block itself.
            ops: vec![
                Op::Load,
                Op::Grant {
                    peer: SELF,
                    caps: 15,
                    label: 0,
                },
                Op::Drop { peer: SELF },
                Op::Inspect,
            ],
        },
    ]
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random((seed ^ 0x6163_6365_7373) | 1);
    (0..count)
        .map(|index| {
            let mut ops = vec![Op::Load];
            for _ in 0..(4 + index % 8) {
                ops.push(match random.below(12) {
                    0 => Op::Grant {
                        peer: (1 + random.below(3)) as u8,
                        caps: random.below(16) as u8,
                        label: random.below(5) as u8,
                    },
                    1 => Op::Revoke {
                        peer: (1 + random.below(3)) as u8,
                        caps: random.below(16) as u8,
                    },
                    2 => Op::Revoke {
                        peer: (1 + random.below(3)) as u8,
                        caps: 255,
                    },
                    3 => Op::Drop {
                        peer: (1 + random.below(3)) as u8,
                    },
                    4 => Op::Restart,
                    5 => Op::Inspect,
                    6 => Op::Corrupt,
                    7 => Op::Load,
                    8 => Op::ParseCaps {
                        text: random.below(8) as u8,
                    },
                    9 => Op::Unreadable,
                    _ => Op::Grant {
                        peer: 1,
                        caps: 1,
                        label: 0,
                    },
                });
            }
            Case {
                seed: seed ^ index as u64,
                ops,
            }
        })
        .collect()
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.len() > MAX_OPS || self.ops.is_empty() {
            return Err("access operation count out of bounds".into());
        }
        if !matches!(self.ops.first(), Some(Op::Load)) {
            return Err("an access case must start with Load".into());
        }
        for op in &self.ops {
            if let Op::FloodPeers { count } | Op::FloodBlocked { count } = op
                && *count > MAX_FLOOD
            {
                return Err("access flood count out of bounds".into());
            }
        }
        Ok(())
    }

    pub fn reductions(&self) -> Vec<Self> {
        let mut reduced = Vec::new();
        for index in 1..self.ops.len() {
            let mut candidate = self.clone();
            candidate.ops.remove(index);
            reduced.push(candidate);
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
    let mut observations = Vec::new();
    for op in &case.ops {
        match op {
            Op::Load => match Access::load(directory.path(), node, BTreeSet::new()) {
                Ok(loaded) => {
                    access = loaded;
                    observations.push("loaded".into());
                }
                Err(error) => observations.push(format!("load-error:{error:#}")),
            },
            Op::Grant {
                peer,
                caps: mask,
                label: label_kind,
            } => {
                let caps = (*mask != 255).then(|| caps(*mask));
                match access.grant(key(*peer), caps, self::label(*label_kind)) {
                    Ok(state) => observations.push(format!(
                        "grant:{peer}:{mask}:{}:{}",
                        state.revision(),
                        state.grants().len()
                    )),
                    Err(error) => observations.push(format!("grant-error:{error:#}")),
                }
            }
            Op::Revoke { peer, caps: mask } => {
                let caps = (*mask != 255).then(|| caps(*mask));
                match access.revoke(key(*peer), caps) {
                    Ok(state) => {
                        observations.push(format!("revoke:{peer}:{mask}:{}", state.revision()))
                    }
                    Err(error) => observations.push(format!("revoke-error:{error:#}")),
                }
            }
            Op::Drop { peer } => match access.drop_peer(key(*peer)) {
                Ok(state) => observations.push(format!(
                    "drop:{peer}:{}:{}",
                    state.revision(),
                    state.blocked().len()
                )),
                Err(error) => observations.push(format!("drop-error:{error:#}")),
            },
            Op::Corrupt => match fs::write(directory.path().join("access.json"), b"{corrupt") {
                Ok(()) => observations.push("corrupt".into()),
                Err(error) => observations.push(format!("corrupt-error:{error}")),
            },
            Op::Unreadable => {
                let path = directory.path().join("access.json");
                let _ = fs::remove_file(&path);
                match fs::create_dir(&path) {
                    Ok(()) => observations.push("unreadable".into()),
                    Err(error) => observations.push(format!("unreadable-error:{error}")),
                }
            }
            Op::Restart => match Access::load(directory.path(), node, BTreeSet::new()) {
                Ok(loaded) => {
                    access = loaded;
                    observations.push("restart".into());
                }
                Err(error) => observations.push(format!("restart-error:{error:#}")),
            },
            Op::Inspect => {
                let state = access.snapshot();
                observations.push(format!(
                    "revision:{}:peers:{}:blocked:{}:admitted:{}",
                    state.revision(),
                    state.grants().len(),
                    state.blocked().len(),
                    state.admitted().len()
                ));
            }
            Op::ParseCaps { text } => {
                match Capability::parse_list(self::text(*text)) {
                    Ok(parsed) => observations.push(format!(
                        "parse-list:{}:{}",
                        self::text(*text),
                        parsed.len()
                    )),
                    Err(error) => observations
                        .push(format!("parse-list-error:{}:{error:#}", self::text(*text))),
                }
                match self::text(*text).parse::<Capability>() {
                    Ok(capability) => {
                        observations.push(format!("parse-one:{}:{capability:?}", self::text(*text)))
                    }
                    Err(error) => observations
                        .push(format!("parse-one-error:{}:{error:#}", self::text(*text))),
                }
            }
            Op::ReadOnly { enabled } => {
                set_read_only(directory.path(), *enabled, &mut observations)?
            }
            Op::FloodPeers { count } => {
                let mut accepted = 0;
                for index in 0..*count {
                    if access.grant(flood_key(index), Some(caps(1)), None).is_ok() {
                        accepted += 1;
                    }
                }
                observations.push(format!("flood-peers:{count}:{accepted}"));
            }
            Op::FloodBlocked { count } => {
                let mut accepted = 0;
                for index in 0..*count {
                    if access.drop_peer(flood_key(index)).is_ok() {
                        accepted += 1;
                    }
                }
                observations.push(format!("flood-blocked:{count}:{accepted}"));
            }
        }
        for peer in 1..=3u8 {
            for cap in [Capability::Shell, Capability::Copy] {
                observations.push(format!(
                    "allow:{peer}:{}:{}",
                    cap as u8,
                    access.allows(&key(peer), cap)
                ));
            }
            observations.push(format!("admit:{peer}:{}", access.is_admitted(&key(peer))));
        }
    }
    Ok(observations)
}

#[cfg(unix)]
fn set_read_only(
    directory: &std::path::Path,
    read_only: bool,
    observations: &mut Vec<String>,
) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    let mode = if read_only { 0o500 } else { 0o700 };
    fs::set_permissions(directory, fs::Permissions::from_mode(mode))
        .map_err(|error| error.to_string())?;
    observations.push(format!("read-only:{read_only}"));
    Ok(())
}

#[cfg(not(unix))]
fn set_read_only(
    _directory: &std::path::Path,
    read_only: bool,
    observations: &mut Vec<String>,
) -> Result<(), String> {
    observations.push(format!("read-only-unsupported:{read_only}"));
    Ok(())
}
