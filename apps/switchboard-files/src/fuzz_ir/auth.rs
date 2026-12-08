//! `auth`: real host enrollment, one-time grant claim, persistence, revocation,
//! lock ownership, and corrupt state.

use std::{
    fs,
    io::Write,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
};

use serde::{Deserialize, Serialize};

use super::{
    Failure,
    support::{self, Random},
};
use crate::host::state::{self, Authorization};

const MAX_OPS: usize = 32;
const MAX_PEERS: u8 = 8;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Op {
    Provision { relay: u8 },
    Claim { peer: u8, grant: GrantRef },
    Reopen,
    Close,
    Revoke,
    LockProbe,
    Corrupt { kind: CorruptKind },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrantRef {
    Latest,
    Previous,
    Invalid,
    None,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CorruptKind {
    Truncated,
    WideMode,
    Symlink,
    MissingKey,
}

#[derive(Debug, Serialize)]
pub struct Observation {
    pub steps: Vec<StepObs>,
}

#[derive(Debug, Serialize)]
pub struct StepObs {
    pub outcome: Outcome,
    pub host: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Allowed(bool),
    Ok,
    Failed,
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.is_empty() || self.ops.len() > MAX_OPS {
            return Err(format!("auth ops must be 1..={MAX_OPS}"));
        }
        for op in &self.ops {
            match op {
                Op::Provision { relay } if *relay < 4 => {}
                Op::Claim { peer, .. } if *peer < MAX_PEERS => {}
                Op::Provision { .. } | Op::Claim { .. } => {
                    return Err("auth peer or relay index out of range".to_owned());
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub fn execute(&self) -> Result<Observation, Failure> {
        let directory = support::tempdir("switchboard-files-auth-");
        let path = directory.path().join("state");
        let mut runner = Runner {
            path,
            auth: None,
            grants: Vec::new(),
            host: None,
        };
        let mut steps = Vec::with_capacity(self.ops.len());
        for op in &self.ops {
            let (outcome, host) = runner.step(op);
            steps.push(StepObs { outcome, host });
        }
        Ok(Observation { steps })
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        if observation.steps.len() != self.ops.len() {
            return Err(Failure::model(
                "auth.steps",
                format!(
                    "observed {} steps for {} operations",
                    observation.steps.len(),
                    self.ops.len()
                ),
            ));
        }
        let mut model = Model::default();
        let mut host: Option<&str> = None;
        for (index, (op, step)) in self.ops.iter().zip(&observation.steps).enumerate() {
            let expected = model.step(op);
            if step.outcome != expected {
                return Err(Failure::model(
                    "auth.transition",
                    format!(
                        "step {index} {op:?}: expected {expected:?}, observed {:?}",
                        step.outcome
                    ),
                ));
            }
            if let Some(observed) = &step.host {
                if let Some(expected_host) = host
                    && expected_host != observed
                {
                    return Err(Failure::model(
                        "auth.host_identity",
                        format!("step {index}: host changed from {expected_host} to {observed}"),
                    ));
                }
                host.get_or_insert(observed);
            }
        }
        Ok(())
    }

    pub fn shrink(&self) -> Vec<Self> {
        let mut variants = Vec::new();
        for index in 0..self.ops.len() {
            let mut ops = self.ops.clone();
            ops.remove(index);
            if !ops.is_empty() {
                variants.push(Self { ops });
            }
        }
        variants
    }
}

struct Runner {
    path: std::path::PathBuf,
    auth: Option<Authorization>,
    grants: Vec<String>,
    host: Option<String>,
}

impl Runner {
    fn step(&mut self, op: &Op) -> (Outcome, Option<String>) {
        match op {
            Op::Provision { relay } => {
                if self.auth.is_some() {
                    return (Outcome::Failed, None);
                }
                match state::provision(&self.path, support::relay(*relay)) {
                    Ok(config) => {
                        self.grants.push(config.grant);
                        self.host = Some(config.host.to_string());
                        (Outcome::Ok, self.host.clone())
                    }
                    Err(_) => (Outcome::Failed, None),
                }
            }
            Op::Claim { peer, grant } => {
                let Some(auth) = &self.auth else {
                    return (Outcome::Failed, None);
                };
                let grant = match grant {
                    GrantRef::Latest => self.grants.last().cloned(),
                    GrantRef::Previous => self.grants.iter().rev().nth(1).cloned(),
                    GrantRef::Invalid => Some("00".repeat(32)),
                    GrantRef::None => None,
                };
                match auth.allows(support::peer(u64::from(*peer)).public(), grant.as_deref()) {
                    Ok(allowed) => (Outcome::Allowed(allowed), None),
                    Err(_) => (Outcome::Failed, None),
                }
            }
            Op::Reopen => {
                self.auth = None;
                match Authorization::open(&self.path) {
                    Ok((auth, key, _)) => {
                        self.auth = Some(auth);
                        self.host = Some(key.public().to_string());
                        (Outcome::Ok, self.host.clone())
                    }
                    Err(_) => (Outcome::Failed, None),
                }
            }
            Op::Close => {
                self.auth = None;
                (Outcome::Ok, None)
            }
            Op::Revoke => {
                if self.auth.is_some() {
                    return (Outcome::Failed, None);
                }
                match state::revoke(&self.path) {
                    Ok(()) => (Outcome::Ok, None),
                    Err(_) => (Outcome::Failed, None),
                }
            }
            Op::LockProbe => {
                if self.auth.is_some() {
                    let failed = Authorization::open(&self.path).is_err();
                    return (if failed { Outcome::Failed } else { Outcome::Ok }, None);
                }
                match Authorization::open(&self.path) {
                    Ok((auth, key, _)) => {
                        self.auth = Some(auth);
                        self.host = Some(key.public().to_string());
                        (Outcome::Ok, self.host.clone())
                    }
                    Err(_) => (Outcome::Failed, None),
                }
            }
            Op::Corrupt { kind } => {
                if self.auth.is_some() {
                    return (Outcome::Failed, None);
                }
                match corrupt_state(&self.path, *kind) {
                    Ok(()) => (Outcome::Ok, None),
                    Err(_) => (Outcome::Failed, None),
                }
            }
        }
    }
}

fn corrupt_state(path: &Path, kind: CorruptKind) -> std::io::Result<()> {
    let state_file = path.join("state.json");
    match kind {
        CorruptKind::Truncated => fs::write(state_file, b"{"),
        CorruptKind::WideMode => {
            let mut permissions = fs::metadata(&state_file)?.permissions();
            permissions.set_mode(0o644);
            fs::set_permissions(&state_file, permissions)
        }
        CorruptKind::Symlink => {
            let original = fs::read(&state_file)?;
            let copy = path.join("state-copy.json");
            fs::write(&copy, original)?;
            fs::remove_file(&state_file)?;
            symlink(&copy, &state_file)
        }
        CorruptKind::MissingKey => {
            let mut value: serde_json::Value = serde_json::from_slice(&fs::read(&state_file)?)?;
            value.as_object_mut().map(|object| object.remove("key"));
            let mut file = fs::File::create(&state_file)?;
            file.write_all(&serde_json::to_vec(&value)?)
        }
    }
}

#[derive(Default)]
struct Model {
    open: bool,
    provisioned: bool,
    corrupted: bool,
    grants: usize,
    pending: Option<usize>,
    allowed: Option<u8>,
}

impl Model {
    fn step(&mut self, op: &Op) -> Outcome {
        match op {
            Op::Provision { .. } => {
                if self.open || self.corrupted {
                    return Outcome::Failed;
                }
                self.provisioned = true;
                self.pending = Some(self.grants);
                self.grants += 1;
                Outcome::Ok
            }
            Op::Claim { peer, grant } => {
                if !self.open || !self.provisioned {
                    return Outcome::Failed;
                }
                if matches!(grant, GrantRef::Latest) && self.pending == Some(self.grants - 1) {
                    self.allowed = Some(*peer);
                    self.pending = None;
                    return Outcome::Allowed(true);
                }
                Outcome::Allowed(self.allowed == Some(*peer))
            }
            Op::Reopen => {
                self.open = !self.corrupted && self.provisioned;
                if self.open {
                    Outcome::Ok
                } else {
                    Outcome::Failed
                }
            }
            Op::Close => {
                self.open = false;
                Outcome::Ok
            }
            Op::Revoke => {
                if self.open || !self.provisioned || self.corrupted {
                    return Outcome::Failed;
                }
                self.allowed = None;
                self.pending = None;
                Outcome::Ok
            }
            Op::LockProbe => {
                if self.open {
                    return Outcome::Failed;
                }
                self.open = self.provisioned && !self.corrupted;
                if self.open {
                    Outcome::Ok
                } else {
                    Outcome::Failed
                }
            }
            Op::Corrupt { .. } => {
                if self.open || !self.provisioned {
                    return Outcome::Failed;
                }
                self.corrupted = true;
                self.open = false;
                Outcome::Ok
            }
        }
    }
}

pub fn seeds() -> Vec<Case> {
    use CorruptKind::*;
    use GrantRef::*;
    vec![
        Case {
            ops: vec![
                Op::Provision { relay: 0 },
                Op::Claim {
                    peer: 0,
                    grant: Latest,
                },
                Op::Claim {
                    peer: 0,
                    grant: None,
                },
                Op::Claim {
                    peer: 1,
                    grant: Latest,
                },
                Op::Reopen,
                Op::Claim {
                    peer: 0,
                    grant: None,
                },
                Op::Close,
                Op::Revoke,
                Op::Reopen,
                Op::Claim {
                    peer: 0,
                    grant: None,
                },
            ],
        },
        Case {
            ops: vec![
                Op::Provision { relay: 0 },
                Op::Claim {
                    peer: 0,
                    grant: Invalid,
                },
                Op::Claim {
                    peer: 0,
                    grant: Latest,
                },
                Op::Close,
                Op::Provision { relay: 1 },
                Op::Reopen,
                Op::Claim {
                    peer: 0,
                    grant: Latest,
                },
                Op::Claim {
                    peer: 1,
                    grant: Latest,
                },
                Op::Claim {
                    peer: 0,
                    grant: None,
                },
                Op::LockProbe,
                Op::Provision { relay: 2 },
                Op::Close,
                Op::Revoke,
                Op::Reopen,
                Op::Claim {
                    peer: 0,
                    grant: None,
                },
            ],
        },
        Case {
            ops: vec![
                Op::Provision { relay: 0 },
                Op::Corrupt { kind: Truncated },
                Op::Reopen,
                Op::Provision { relay: 1 },
            ],
        },
        Case {
            ops: vec![
                Op::Provision { relay: 0 },
                Op::Corrupt { kind: WideMode },
                Op::Reopen,
                Op::Corrupt { kind: Symlink },
                Op::Reopen,
                Op::Corrupt { kind: MissingKey },
                Op::Reopen,
            ],
        },
    ]
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random::new(seed);
    (0..count)
        .map(|_| {
            let length = 4 + random.below(21) as usize;
            let mut ops = vec![Op::Provision {
                relay: random.below(4) as u8,
            }];
            for _ in 1..length {
                ops.push(match random.below(9) {
                    0 => Op::Provision {
                        relay: random.below(4) as u8,
                    },
                    1 => Op::Claim {
                        peer: random.below(u64::from(MAX_PEERS)) as u8,
                        grant: match random.below(4) {
                            0 => GrantRef::Latest,
                            1 => GrantRef::Previous,
                            2 => GrantRef::Invalid,
                            _ => GrantRef::None,
                        },
                    },
                    2 => Op::Reopen,
                    3 => Op::Close,
                    4 => Op::Revoke,
                    5 => Op::LockProbe,
                    6 => Op::Corrupt {
                        kind: match random.below(4) {
                            0 => CorruptKind::Truncated,
                            1 => CorruptKind::WideMode,
                            2 => CorruptKind::Symlink,
                            _ => CorruptKind::MissingKey,
                        },
                    },
                    _ => Op::Claim {
                        peer: random.below(u64::from(MAX_PEERS)) as u8,
                        grant: GrantRef::Latest,
                    },
                });
            }
            Case { ops }
        })
        .collect()
}

pub(super) fn corrupt(_case: &Case, observation: &mut Observation) {
    observation.steps.clear();
}

#[test]
fn seeds_traverse_authorization_states() {
    let mut allowed = false;
    let mut denied = false;
    let mut failed = false;
    let mut ok = false;
    for case in seeds() {
        let observation = case.execute().expect("auth seed executes");
        for step in observation.steps {
            match step.outcome {
                Outcome::Allowed(true) => allowed = true,
                Outcome::Allowed(false) => denied = true,
                Outcome::Failed => failed = true,
                Outcome::Ok => ok = true,
            }
        }
    }
    assert!(
        allowed && denied && failed && ok,
        "authorization outcomes are incomplete"
    );
}
