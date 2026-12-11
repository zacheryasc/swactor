//! `records`: real signed-record merge/self-resign/cache histories with
//! deterministic revisions, ties, and invalid records. Directed operations
//! cover every signature/field rejection, batch winners, and the map ceilings.

use std::net::SocketAddr;

use crate::fuzz_ir::support::Random;
use distribution::crypto::Keypair;
use distribution::peer_record::{MAX_ADDRS, MAX_LABEL, MAX_RECORDS, PeerRecord, PeerRecordStore};
use serde::{Deserialize, Serialize};

const MAX_OPS: usize = 512;
const MAX_FLOOD: u16 = (MAX_RECORDS + 8) as u16;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    Record {
        peer: u8,
        revision: u64,
        /// 0 valid; 1 revision, 2 version, 3 label, 4 address, 5 node tamper.
        tamper: u8,
    },
    Resign {
        revision: u64,
        verified: bool,
    },
    SelfLocal {
        revision: u64,
        valid: bool,
    },
    Batch {
        count: u16,
        tamper: u8,
    },
    Flood {
        count: u16,
    },
    Inspect,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub seed: u64,
    pub ops: Vec<Op>,
}

fn signed(peer: u8, revision: u64, tamper: u8) -> PeerRecord {
    let keypair = Keypair::from_bytes(&[peer.wrapping_add(20); 32]);
    let addrs = if tamper == 4 {
        (0..=MAX_ADDRS)
            .map(|index| SocketAddr::from(([127, 0, 0, 1], 4000 + index as u16)))
            .collect()
    } else {
        Vec::new()
    };
    let label = if tamper == 3 {
        Some("x".repeat(MAX_LABEL + 1))
    } else {
        Some(format!("r{revision}"))
    };
    let mut record = PeerRecord::signed(&keypair, revision, None, addrs, label, revision);
    match tamper {
        1 => record.revision = record.revision.wrapping_add(1),
        2 => record.version = record.version.wrapping_add(1),
        3 => record.label = Some("x".repeat(MAX_LABEL + 1)),
        4 => {
            record.direct_addrs = (0..=MAX_ADDRS)
                .map(|index| SocketAddr::from(([127, 0, 0, 1], 5000 + index as u16)))
                .collect()
        }
        5 => record.node = Keypair::from_bytes(&[peer.wrapping_add(99); 32]).node_id(),
        _ => {}
    }
    record
}

fn self_key() -> Keypair {
    Keypair::from_bytes(&[9; 32])
}

pub fn seeds() -> Vec<Case> {
    vec![
        Case {
            seed: 0,
            ops: vec![
                Op::Record {
                    peer: 1,
                    revision: 1,
                    tamper: 0,
                },
                Op::Record {
                    peer: 1,
                    revision: 2,
                    tamper: 0,
                },
                Op::Inspect,
            ],
        },
        Case {
            seed: 1,
            ops: (0..=5)
                .map(|tamper| Op::Record {
                    peer: 1,
                    revision: 5,
                    tamper,
                })
                .chain([Op::Inspect])
                .collect(),
        },
        Case {
            seed: 2,
            ops: vec![
                Op::SelfLocal {
                    revision: 1,
                    valid: true,
                },
                Op::Resign {
                    revision: 2,
                    verified: true,
                },
                Op::Resign {
                    revision: 1,
                    verified: true,
                },
                Op::SelfLocal {
                    revision: 9,
                    valid: false,
                },
                Op::Inspect,
            ],
        },
        Case {
            seed: 3,
            ops: vec![
                Op::Flood {
                    count: (MAX_RECORDS + 8) as u16,
                },
                Op::Inspect,
            ],
        },
        Case {
            seed: 4,
            ops: vec![
                Op::Batch {
                    count: 16,
                    tamper: 0,
                },
                Op::Batch {
                    count: 16,
                    tamper: 1,
                },
                Op::Inspect,
            ],
        },
        Case {
            seed: 5,
            ops: vec![
                // Equal revisions: the signature tie-break decides the winner.
                Op::Record {
                    peer: 1,
                    revision: 4,
                    tamper: 0,
                },
                Op::Record {
                    peer: 2,
                    revision: 4,
                    tamper: 0,
                },
                Op::Inspect,
            ],
        },
    ]
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random((seed ^ 0x7265_636f_7264) | 1);
    (0..count)
        .map(|index| Case {
            seed: seed ^ index as u64,
            ops: (0..(4 + index % 8))
                .map(|_| match random.below(6) {
                    0 => Op::Record {
                        peer: 1 + (random.below(2) as u8),
                        revision: random.below(12) as u64 + 1,
                        tamper: random.below(6) as u8,
                    },
                    1 => Op::Resign {
                        revision: random.below(12) as u64,
                        verified: random.below(2) == 0,
                    },
                    2 => Op::Batch {
                        count: random.below(20) as u16,
                        tamper: random.below(6) as u8,
                    },
                    3 => Op::SelfLocal {
                        revision: random.below(12) as u64 + 1,
                        valid: random.below(2) == 0,
                    },
                    4 => Op::Flood {
                        count: random.below(usize::from(MAX_FLOOD)) as u16,
                    },
                    _ => Op::Inspect,
                })
                .collect(),
        })
        .collect()
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.len() > MAX_OPS {
            return Err("record operation count out of bounds".into());
        }
        for op in &self.ops {
            match op {
                Op::Batch { count, tamper } if *count > MAX_FLOOD || *tamper > 5 => {
                    return Err("record batch count or tamper out of bounds".into());
                }
                Op::Flood { count } if *count > MAX_FLOOD => {
                    return Err("record flood count out of bounds".into());
                }
                Op::Record { tamper, .. } if *tamper > 5 => {
                    return Err("record tamper kind out of bounds".into());
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub fn reductions(&self) -> Vec<Self> {
        let mut reduced = Vec::new();
        for index in 0..self.ops.len() {
            let mut candidate = self.clone();
            candidate.ops.remove(index);
            reduced.push(candidate);
        }
        reduced
    }
}

fn merge(store: &mut PeerRecordStore, record: PeerRecord, observations: &mut Vec<String>) {
    let winner = store.merge(record);
    observations.push(format!("merge:{winner}"));
}

pub fn run(case: &Case) -> Result<Vec<String>, String> {
    case.validate()?;
    let self_key = self_key();
    let mut store = PeerRecordStore::new(self_key.node_id(), []);
    let mut observations = Vec::new();
    for op in &case.ops {
        match op {
            Op::Record {
                peer,
                revision,
                tamper,
            } => merge(
                &mut store,
                signed(*peer, *revision, *tamper),
                &mut observations,
            ),
            Op::Resign { revision, verified } => {
                let Some(current) = store.self_revision() else {
                    observations.push("no-self".into());
                    continue;
                };
                if *verified && *revision > current {
                    let next = revision.saturating_add(1);
                    let record = PeerRecord::signed(&self_key, next, None, Vec::new(), None, next);
                    observations.push(format!("resign:{}", store.insert_local(record)));
                } else {
                    observations.push(format!("resign-skipped:{current}"));
                }
            }
            Op::SelfLocal { revision, valid } => {
                let record = PeerRecord::signed(
                    &self_key,
                    (*revision).max(1),
                    None,
                    Vec::new(),
                    None,
                    *revision,
                );
                let record = if *valid {
                    record
                } else {
                    let mut tampered = record;
                    tampered.revision = tampered.revision.wrapping_add(1);
                    tampered
                };
                observations.push(format!("self-local:{}", store.insert_local(record)));
            }
            Op::Batch { count, tamper } => {
                let records = (0..*count)
                    .map(|index| signed((index as u8).wrapping_add(1), 1, *tamper))
                    .collect::<Vec<_>>();
                let winners = store.merge_batch(records);
                observations.push(format!("batch:{}:{}", count, winners.len()));
            }
            Op::Flood { count } => {
                for index in 0..*count {
                    merge(
                        &mut store,
                        signed((index as u8).wrapping_add(1), 1, 0),
                        &mut observations,
                    );
                }
            }
            Op::Inspect => observations.push(format!(
                "records:{}:self:{:?}",
                store.records().len(),
                store.self_revision()
            )),
        }
        observations.push(format!(
            "map:{}:self:{:?}",
            store.records().len(),
            store.self_revision()
        ));
    }
    if store.records().len() > MAX_RECORDS {
        return Err("record map exceeded MAX_RECORDS".into());
    }
    Ok(observations)
}
