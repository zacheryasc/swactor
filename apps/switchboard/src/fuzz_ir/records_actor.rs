//! `records_actor`: real `PeerRecordActor` transitions under a stepping engine,
//! with a shared fake directory and a recorder sink. Covers membership-driven
//! sync, signed-record admission, snapshot/announcement budgets, resignation on
//! replayed self records, and full-map publication.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use distribution::crypto::Keypair;
use distribution::messages::PeerRecordGossip;
use distribution::peer_record::{MAX_RECORDS, PeerRecord};
use distribution::peer_record_actor::{
    PeerMapNotify, PeerMapResign, PeerMapView, PeerRecordActor, PeerRecordIn,
};
use distribution::swim::actor::{MembershipChanged, SharedPeerDirectory};
use distribution::types::{MemberState, NodeId};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use swactor::actor::{ActorAddress, ActorInterface};
use swactor::runtime::{Ctx, Runtime, RuntimeConfig, RuntimeParts};
use swactor::std::StdExtension;
use swactor_engine::{Engine, SteppingBackend};

use super::support::Random;

const SELF: u8 = 9;
const MAX_PEERS: u8 = 8;
const MAX_GOSSIP: u16 = 300;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub seed: u64,
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    Alive {
        peer: u8,
    },
    Dead {
        peer: u8,
    },
    Suspect {
        peer: u8,
    },
    SetLocal {
        revision: u64,
        valid: bool,
    },
    Gossip {
        from: u8,
        snapshot: bool,
        count: u16,
        kind: GossipKind,
    },
    SyncTo {
        peer: u8,
    },
    Inspect,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GossipKind {
    /// Distinct signed records at revision 1.
    Valid,
    /// The advertised revision was bumped after signing.
    Forged,
    /// A valid self record at `count` revision, which must trigger resigning.
    SelfRecord,
    /// A self record whose signature does not cover its revision.
    SelfForged,
    /// Records with maximum labels, exceeding the snapshot byte ceiling.
    Sized,
    /// More records than `MAX_RECORDS`, exceeding the count ceiling.
    Overcount,
}

#[derive(Clone, Debug, Serialize)]
struct Sent {
    from: NodeId,
    snapshot: bool,
    records: usize,
}

struct Recorder(Arc<Mutex<Vec<Sent>>>);

impl ActorInterface for Recorder {
    type Incoming = PeerRecordIn;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx<'_>, message: PeerRecordIn) {
        if let PeerRecordIn::Gossip(gossip) = message {
            self.0.lock().push(Sent {
                from: gossip.from,
                snapshot: gossip.snapshot,
                records: gossip.records.len(),
            });
        }
    }
}

fn key(byte: u8) -> Keypair {
    Keypair::from_bytes(&[byte; 32])
}

fn node(byte: u8) -> NodeId {
    key(byte).node_id()
}

fn slot(byte: u8) -> u8 {
    1 + byte % MAX_PEERS
}

fn record(peer: u8, revision: u64, forged: bool, sized: bool) -> PeerRecord {
    let label = sized.then(|| "x".repeat(128));
    let record = PeerRecord::signed(&key(peer), revision, None, Vec::new(), label, revision);
    if forged {
        let mut record = record;
        record.revision = record.revision.wrapping_add(1);
        record
    } else {
        record
    }
}

fn self_record(revision: u64, forged: bool) -> PeerRecord {
    let record = PeerRecord::signed(
        &key(SELF),
        revision.max(1),
        None,
        Vec::new(),
        None,
        revision,
    );
    if forged {
        let mut record = record;
        record.revision = record.revision.wrapping_add(1);
        record
    } else {
        record
    }
}

fn gossip(_from: u8, count: u16, kind: GossipKind) -> Vec<PeerRecord> {
    let count = count.clamp(1, MAX_GOSSIP);
    match kind {
        GossipKind::Valid => (0..count)
            .map(|index| record(slot(index as u8), 1, false, false))
            .collect(),
        GossipKind::Forged => (0..count)
            .map(|index| record(slot(index as u8), 1, true, false))
            .collect(),
        GossipKind::SelfRecord => {
            let mut records = vec![self_record(u64::from(count), false)];
            records.extend(
                (0..count.saturating_sub(1))
                    .map(|index| record(slot(index as u8), 1, false, false)),
            );
            records
        }
        GossipKind::SelfForged => vec![self_record(u64::from(count), true)],
        GossipKind::Sized => (0..count)
            .map(|index| record(slot(index as u8), 1, false, true))
            .collect(),
        GossipKind::Overcount => (0..count)
            .map(|index| record(slot(index as u8), 1, false, false))
            .collect(),
    }
}

pub fn seeds() -> Vec<Case> {
    vec![
        Case {
            seed: 0,
            ops: vec![
                Op::Alive { peer: 1 },
                Op::Inspect,
                Op::Dead { peer: 1 },
                Op::Suspect { peer: 2 },
            ],
        },
        Case {
            seed: 1,
            ops: vec![
                Op::SetLocal {
                    revision: 2,
                    valid: true,
                },
                Op::SetLocal {
                    revision: 3,
                    valid: false,
                },
                Op::Inspect,
            ],
        },
        Case {
            seed: 2,
            ops: vec![
                Op::Gossip {
                    from: 2,
                    snapshot: true,
                    count: 4,
                    kind: GossipKind::Valid,
                },
                // A second snapshot from the same claimed sender in one second.
                Op::Gossip {
                    from: 2,
                    snapshot: true,
                    count: 4,
                    kind: GossipKind::Valid,
                },
                Op::Gossip {
                    from: 3,
                    snapshot: false,
                    count: 4,
                    kind: GossipKind::Forged,
                },
                Op::Inspect,
            ],
        },
        Case {
            seed: 3,
            ops: vec![
                Op::Gossip {
                    from: 2,
                    snapshot: true,
                    count: MAX_RECORDS as u16 + 1,
                    kind: GossipKind::Overcount,
                },
                Op::Gossip {
                    from: 2,
                    snapshot: true,
                    count: MAX_RECORDS as u16,
                    kind: GossipKind::Sized,
                },
                Op::Inspect,
            ],
        },
        Case {
            seed: 4,
            ops: vec![
                Op::Gossip {
                    from: 2,
                    snapshot: false,
                    count: 4,
                    kind: GossipKind::SelfRecord,
                },
                Op::Inspect,
            ],
        },
        Case {
            seed: 5,
            ops: vec![
                Op::Gossip {
                    from: 2,
                    snapshot: false,
                    count: 65,
                    kind: GossipKind::Valid,
                },
                Op::Gossip {
                    from: 3,
                    snapshot: false,
                    count: 65,
                    kind: GossipKind::Valid,
                },
                Op::SyncTo { peer: 4 },
                Op::Inspect,
            ],
        },
        Case {
            seed: 6,
            // A claimed self sender is ignored before any budget or merge.
            ops: vec![
                Op::Gossip {
                    from: SELF,
                    snapshot: false,
                    count: 1,
                    kind: GossipKind::SelfRecord,
                },
                Op::Inspect,
            ],
        },
    ]
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random((seed ^ 0x7265_6361_6374) | 1);
    (0..count)
        .map(|index| {
            let mut ops = vec![Op::Alive { peer: 1 }];
            for _ in 0..(3 + index % 5) {
                ops.push(match random.below(8) {
                    0 => Op::Alive {
                        peer: slot(random.next() as u8),
                    },
                    1 => Op::Dead {
                        peer: slot(random.next() as u8),
                    },
                    2 => Op::Suspect {
                        peer: slot(random.next() as u8),
                    },
                    3 => Op::SetLocal {
                        revision: random.below(8) as u64 + 1,
                        valid: random.below(2) == 0,
                    },
                    4 => Op::Gossip {
                        from: slot(random.next() as u8),
                        snapshot: random.below(2) == 0,
                        count: 1 + random.below(6) as u16,
                        kind: match random.below(6) {
                            0 => GossipKind::Valid,
                            1 => GossipKind::Forged,
                            2 => GossipKind::SelfRecord,
                            3 => GossipKind::SelfForged,
                            4 => GossipKind::Sized,
                            _ => GossipKind::Overcount,
                        },
                    },
                    5 => Op::SyncTo {
                        peer: slot(random.next() as u8),
                    },
                    6 => Op::Inspect,
                    _ => Op::Gossip {
                        from: 2,
                        snapshot: true,
                        count: 1,
                        kind: GossipKind::Valid,
                    },
                });
            }
            ops.push(Op::Inspect);
            Case {
                seed: seed ^ index as u64,
                ops,
            }
        })
        .collect()
}

struct Harness {
    runtime: Runtime,
    _engine: Engine,
    backend: SteppingBackend,
    actor: ActorAddress,
    view: PeerMapView,
    notifications: Arc<AtomicU64>,
    sent: Arc<Mutex<Vec<Sent>>>,
}

impl Harness {
    fn start() -> Result<Self, String> {
        let parts = RuntimeParts::new(RuntimeConfig::default())
            .with_extension(Arc::new(StdExtension::new()));
        let runtime = parts.runtime().clone();
        let backend = SteppingBackend::new();
        let engine = Engine::new(parts, backend.clone()).map_err(|error| error.to_string())?;
        let sent = Arc::new(Mutex::new(Vec::new()));
        let recorder = runtime
            .spawn(Recorder(Arc::clone(&sent)))
            .map_err(|error| error.to_string())?;
        let directory = SharedPeerDirectory::new();
        for byte in 1..=MAX_PEERS {
            directory.bind(node(byte), recorder, 0);
        }
        let view: PeerMapView = Arc::new(RwLock::new(BTreeMap::new()));
        let notifications = Arc::new(AtomicU64::new(0));
        let notify: PeerMapNotify = {
            let notifications = Arc::clone(&notifications);
            Arc::new(move || {
                notifications.fetch_add(1, Ordering::Relaxed);
            })
        };
        let resign: PeerMapResign = Arc::new(move |revision| {
            Some(PeerRecord::signed(
                &key(SELF),
                revision.max(1),
                None,
                Vec::new(),
                None,
                revision,
            ))
        });
        let actor = runtime
            .spawn(PeerRecordActor::new(
                node(SELF),
                self_record(1, false),
                Vec::new(),
                Arc::clone(&view),
                notify,
                resign,
                Arc::new(directory),
            ))
            .map_err(|error| error.to_string())?;
        let harness = Self {
            runtime,
            _engine: engine,
            backend,
            actor,
            view,
            notifications,
            sent,
        };
        harness.step();
        Ok(harness)
    }

    fn step(&self) {
        // One poll for the actor input, one for its sends, one for the sink.
        for _ in 0..4 {
            self.backend.step();
        }
    }

    fn submit(&self, message: PeerRecordIn) {
        self.runtime
            .send_to(self.actor, message)
            .expect("actor mailbox accepts input");
        self.step();
    }

    fn observe(&self) -> String {
        let view = self.view.read();
        let self_revision = view.get(&node(SELF)).map(|record| record.revision);
        format!(
            "records:{}:self:{:?}:notify:{}:sent:{}",
            view.len(),
            self_revision,
            self.notifications.load(Ordering::Relaxed),
            self.sent.lock().len()
        )
    }
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.is_empty() || self.ops.len() > 64 {
            return Err("records-actor operation count out of bounds".into());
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

pub fn run(case: &Case) -> Result<Vec<String>, String> {
    let harness = Harness::start()?;
    let mut observations = Vec::new();
    let mut previous_self = 0;
    for op in &case.ops {
        match op {
            Op::Alive { peer } => harness.submit(PeerRecordIn::Membership(MembershipChanged {
                node_id: node(slot(if *peer == 0 { 1 } else { *peer })),
                state: MemberState::Alive,
                incarnation: 1,
            })),
            Op::Dead { peer } => harness.submit(PeerRecordIn::Membership(MembershipChanged {
                node_id: node(slot(if *peer == 0 { 1 } else { *peer })),
                state: MemberState::Dead,
                incarnation: 1,
            })),
            Op::Suspect { peer } => harness.submit(PeerRecordIn::Membership(MembershipChanged {
                node_id: node(slot(if *peer == 0 { 1 } else { *peer })),
                state: MemberState::Suspect,
                incarnation: 1,
            })),
            Op::SetLocal { revision, valid } => {
                harness.submit(PeerRecordIn::SetLocal(self_record(*revision, !*valid)))
            }
            Op::Gossip {
                from,
                snapshot,
                count,
                kind,
            } => harness.submit(PeerRecordIn::Gossip(PeerRecordGossip {
                from: node(slot(if *from == 0 { 2 } else { *from })),
                records: gossip(*from, *count, *kind),
                snapshot: *snapshot,
            })),
            Op::SyncTo { peer } => harness.submit(PeerRecordIn::SyncTo {
                peer: node(slot(if *peer == 0 { 2 } else { *peer })),
            }),
            Op::Inspect => {}
        }
        let observation = harness.observe();
        let self_revision = harness
            .view
            .read()
            .get(&node(SELF))
            .map(|record| record.revision)
            .unwrap_or(0);
        if self_revision < previous_self {
            return Err(format!(
                "self revision regressed from {previous_self} to {self_revision}"
            ));
        }
        previous_self = self_revision;
        if harness.view.read().len() > MAX_RECORDS {
            return Err("peer map exceeded MAX_RECORDS".into());
        }
        observations.push(observation);
    }
    Ok(observations)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn records(range: std::ops::RangeInclusive<u8>) -> Vec<PeerRecord> {
        range
            .map(|byte| PeerRecord::signed(&key(byte), 1, None, Vec::new(), None, 1))
            .collect()
    }

    #[test]
    fn oversized_gossip_batch_is_dropped_by_the_live_actor() {
        let harness = Harness::start().expect("actor harness starts");
        let before = harness.view.read().len();
        let flood = records(20..=84);
        assert!(flood.len() > 64);
        harness.submit(PeerRecordIn::Gossip(PeerRecordGossip {
            from: node(2),
            records: flood,
            snapshot: false,
        }));
        assert_eq!(
            harness.view.read().len(),
            before,
            "a batch above the gossip record ceiling must not merge"
        );
    }
}
