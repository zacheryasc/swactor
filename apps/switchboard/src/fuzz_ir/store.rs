//! `store`: real peer-map cache load, deterministic excess drop, record
//! timestamps, and the live persistence task. The oracle models only the
//! cache contract from `peer_store.rs`: validation, last-writer-wins per node,
//! the deterministic excess selection, and self-revision evidence.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use distribution::crypto::Keypair;
use distribution::peer_record::{MAX_RECORDS, PeerRecord};
use distribution::peer_record_actor::PeerMapView;
use distribution::types::NodeId;
use iroh::PublicKey;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::json;

use switchboard::peer_store::{load, record_at, spawn_observed_persistence};

use super::support::Random;

const MAX_OPS: usize = 64;
const MAX_DOC_RECORDS: u16 = 300;
const MAX_RAW_BYTES: usize = 4096;
const MAX_NAME: usize = 128;

fn keypair(index: u16) -> Keypair {
    let mut seed = [0u8; 32];
    seed[0] = index as u8;
    seed[1] = (index >> 8) as u8;
    Keypair::from_bytes(&seed)
}

fn self_keypair() -> Keypair {
    Keypair::from_bytes(&[9; 32])
}

fn self_node() -> PublicKey {
    PublicKey::from_bytes(&self_keypair().node_id().0).expect("self node id is a public key")
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DocSpec {
    Missing,
    Raw(Vec<u8>),
    Version(u32),
    Foreign,
    Empty,
    UnknownField,
    DuplicateKeys,
    Records {
        document_revision: u64,
        self_revision: u64,
        valid: u16,
        invalid: u16,
    },
    Excess {
        count: u16,
    },
    Tamper {
        kind: u8,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    Check { document: DocSpec },
    RecordAt { revision: u64, name: String },
    Inspect,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub seed: u64,
    pub ops: Vec<Op>,
}

#[derive(Debug)]
struct Expected {
    count: usize,
    self_revision: u64,
    records: BTreeMap<NodeId, u64>,
}

impl Expected {
    fn empty() -> Self {
        Self {
            count: 0,
            self_revision: 0,
            records: BTreeMap::new(),
        }
    }

    fn from_records(records: &BTreeMap<NodeId, PeerRecord>, document_revision: u64) -> Self {
        let self_node = NodeId(*self_node().as_bytes());
        let self_revision = records.get(&self_node).map_or(document_revision, |record| {
            record.revision.max(document_revision)
        });
        Self {
            count: records.len(),
            self_revision,
            records: records
                .iter()
                .map(|(node, record)| (*node, record.revision))
                .collect(),
        }
    }
}

fn document_bytes(
    node: PublicKey,
    version: u32,
    self_revision: u64,
    records: &[PeerRecord],
) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "version": version,
        "node": node,
        "self_revision": self_revision,
        "records": records,
    }))
    .expect("store document serializes")
}

fn tamper(mut record: PeerRecord, kind: u8) -> PeerRecord {
    match kind % 5 {
        0 => record.revision = record.revision.wrapping_add(1),
        1 => record.version = 2,
        2 => record.label = Some("l".repeat(129)),
        3 => record.node = keypair(250).node_id(),
        _ => record.signature.0[0] ^= 0xff,
    }
    record
}

/// Build the bytes written by `Check` and the cache contract's expectation.
fn materialize(spec: &DocSpec) -> Result<(Option<Vec<u8>>, Expected), String> {
    let node = self_node();
    Ok(match spec {
        DocSpec::Missing => (None, Expected::empty()),
        DocSpec::Raw(bytes) => (Some(bytes.clone()), Expected::empty()),
        DocSpec::Version(version) => (
            Some(document_bytes(node, *version, 0, &[])),
            Expected::empty(),
        ),
        DocSpec::Foreign => (
            Some(document_bytes(
                PublicKey::from_bytes(&keypair(200).node_id().0)
                    .expect("foreign node id is a public key"),
                1,
                0,
                &[],
            )),
            Expected::empty(),
        ),
        DocSpec::Empty => (Some(b"{}".to_vec()), Expected::empty()),
        DocSpec::UnknownField => (
            Some(
                serde_json::to_vec(&json!({
                    "version": 1,
                    "node": node,
                    "self_revision": 0,
                    "records": [],
                    "extra": true,
                }))
                .expect("unknown-field document serializes"),
            ),
            Expected::empty(),
        ),
        DocSpec::DuplicateKeys => (
            Some(br#"{"version":1,"version":2,"node":"x"}"#.to_vec()),
            Expected::empty(),
        ),
        DocSpec::Tamper { kind } => {
            let record = PeerRecord::signed(
                &keypair(100),
                3,
                None,
                Vec::new(),
                Some("tampered".to_owned()),
                3,
            );
            let record = tamper(record, *kind);
            (
                Some(document_bytes(node, 1, 0, &[record])),
                Expected::empty(),
            )
        }
        DocSpec::Records {
            document_revision,
            self_revision,
            valid,
            invalid,
        } => {
            let mut records = Vec::new();
            let mut model = BTreeMap::new();
            if *self_revision > 0 {
                let record = PeerRecord::signed(
                    &self_keypair(),
                    *self_revision,
                    None,
                    Vec::new(),
                    Some("self".to_owned()),
                    *self_revision,
                );
                model.insert(record.node, record.clone());
                records.push(record);
            }
            for index in 0..*valid {
                let record = PeerRecord::signed(
                    &keypair(100 + index),
                    u64::from(index) + 1,
                    None,
                    Vec::new(),
                    Some(format!("peer{index}")),
                    u64::from(index) + 1,
                );
                model.insert(record.node, record.clone());
                records.push(record);
            }
            for index in 0..*invalid {
                let record = PeerRecord::signed(
                    &keypair(200 + index),
                    u64::from(index) + 1,
                    None,
                    Vec::new(),
                    None,
                    u64::from(index) + 1,
                );
                records.push(tamper(record, index as u8 % 5));
            }
            (
                Some(document_bytes(node, 1, *document_revision, &records)),
                Expected::from_records(&model, *document_revision),
            )
        }
        DocSpec::Excess { count } => {
            let self_node_id = self_keypair().node_id();
            let mut records = vec![PeerRecord::signed(
                &self_keypair(),
                5,
                None,
                Vec::new(),
                Some("self".to_owned()),
                5,
            )];
            for index in 0..*count {
                records.push(PeerRecord::signed(
                    &keypair(100 + index),
                    u64::from(index) + 1,
                    None,
                    Vec::new(),
                    Some(format!("peer{index}")),
                    u64::from(index) + 1,
                ));
            }
            let verified = records.iter().filter(|record| record.verify()).count();
            if verified != records.len() {
                return Err(format!(
                    "excess materialization: {verified}/{} records verify",
                    records.len()
                ));
            }
            let document_records = records.clone();
            let mut map: BTreeMap<NodeId, PeerRecord> = BTreeMap::new();
            for record in records {
                map.insert(record.node, record);
            }
            let mut selected: Vec<(NodeId, PeerRecord)> = map.into_iter().collect();
            if selected.len() > MAX_RECORDS {
                selected.sort_by(|(a, left), (b, right)| {
                    let left_self = left.node.0 != *node.as_bytes();
                    let right_self = right.node.0 != *node.as_bytes();
                    left_self
                        .cmp(&right_self)
                        .then_with(|| right.revision.cmp(&left.revision))
                        .then_with(|| a.0.cmp(&b.0))
                });
                selected.truncate(MAX_RECORDS);
            }
            let expected = Expected {
                count: selected.len(),
                self_revision: selected
                    .iter()
                    .find(|(node_id, _)| *node_id == self_node_id)
                    .map_or(5, |(_, record)| record.revision.max(5)),
                records: selected
                    .iter()
                    .map(|(node, record)| (*node, record.revision))
                    .collect(),
            };
            (
                Some(document_bytes(node, 1, 5, &document_records)),
                expected,
            )
        }
    })
}

fn write(dir: &Path, document: &DocSpec) -> Result<Expected, String> {
    let (bytes, expected) = materialize(document)?;
    let path = dir.join("peer-records.json");
    match bytes {
        Some(bytes) => {
            fs::write(&path, bytes).map_err(|error| format!("write {}: {error}", path.display()))?
        }
        None => match fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(format!("remove {}: {error}", path.display())),
        },
    }
    Ok(expected)
}

fn check_load(dir: &Path, expected: &Expected, context: &str) -> Result<(), String> {
    let node = self_node();
    let loaded = load(dir, node);
    if loaded.records.len() != expected.count {
        return Err(format!(
            "{context}: expected {} records, got {}",
            expected.count,
            loaded.records.len()
        ));
    }
    let actual: BTreeMap<NodeId, u64> = loaded
        .records
        .iter()
        .map(|record| (record.node, record.revision))
        .collect();
    if actual != expected.records {
        let divergence = expected
            .records
            .iter()
            .find(|(node, revision)| actual.get(node) != Some(revision));
        return Err(format!(
            "{context}: record selection mismatch at {divergence:?} (actual {} records, expected {}; actual {:?}, expected {:?})",
            actual.len(),
            expected.records.len(),
            actual.iter().take(4).collect::<Vec<_>>(),
            expected.records.iter().take(4).collect::<Vec<_>>(),
        ));
    }
    if loaded.self_revision != expected.self_revision {
        return Err(format!(
            "{context}: expected self revision {}, got {}",
            expected.self_revision, loaded.self_revision
        ));
    }
    // The cache is a deterministic function of its bytes.
    let again = load(dir, node);
    let again_map: BTreeMap<NodeId, u64> = again
        .records
        .iter()
        .map(|record| (record.node, record.revision))
        .collect();
    if again_map != actual || again.self_revision != loaded.self_revision {
        return Err(format!("{context}: cache load is not deterministic"));
    }
    Ok(())
}

pub fn seeds() -> Vec<Case> {
    let mut tampered = Vec::new();
    for kind in 0..5u8 {
        tampered.push(Op::Check {
            document: DocSpec::Tamper { kind },
        });
    }
    vec![
        Case {
            seed: 0,
            ops: vec![
                Op::Check {
                    document: DocSpec::Missing,
                },
                Op::Check {
                    document: DocSpec::Version(2),
                },
                Op::Check {
                    document: DocSpec::Foreign,
                },
                Op::Check {
                    document: DocSpec::Empty,
                },
                Op::Check {
                    document: DocSpec::Raw(b"{corrupt".to_vec()),
                },
                Op::Check {
                    document: DocSpec::UnknownField,
                },
                Op::Check {
                    document: DocSpec::DuplicateKeys,
                },
            ],
        },
        Case {
            seed: 1,
            ops: vec![
                Op::Check {
                    document: DocSpec::Records {
                        document_revision: 0,
                        self_revision: 5,
                        valid: 3,
                        invalid: 0,
                    },
                },
                Op::Check {
                    document: DocSpec::Records {
                        document_revision: 9,
                        self_revision: 5,
                        valid: 2,
                        invalid: 2,
                    },
                },
                Op::Check {
                    document: DocSpec::Records {
                        document_revision: 4,
                        self_revision: 0,
                        valid: 4,
                        invalid: 4,
                    },
                },
            ],
        },
        Case {
            seed: 2,
            ops: tampered,
        },
        Case {
            seed: 3,
            ops: vec![
                Op::Check {
                    document: DocSpec::Excess { count: 257 },
                },
                Op::Check {
                    document: DocSpec::Excess { count: 10 },
                },
            ],
        },
        Case {
            seed: 4,
            ops: vec![
                Op::RecordAt {
                    revision: 0,
                    name: "zero".to_owned(),
                },
                Op::RecordAt {
                    revision: 1,
                    name: "one".to_owned(),
                },
                Op::RecordAt {
                    revision: 7,
                    name: "seven".to_owned(),
                },
            ],
        },
    ]
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random((seed ^ 0x7374_6f72_6500) | 1);
    (0..count)
        .map(|index| {
            let mut ops = Vec::new();
            for _ in 0..(3 + index % 6) {
                ops.push(match random.below(6) {
                    0 => Op::Check {
                        document: DocSpec::Records {
                            document_revision: random.below(8) as u64,
                            self_revision: random.below(8) as u64,
                            valid: random.below(6) as u16,
                            invalid: random.below(4) as u16,
                        },
                    },
                    1 => Op::Check {
                        document: DocSpec::Excess {
                            count: (random.below(40) + 1) as u16,
                        },
                    },
                    2 => Op::Check {
                        document: DocSpec::Tamper {
                            kind: random.below(5) as u8,
                        },
                    },
                    3 => Op::Check {
                        document: DocSpec::Raw(vec![random.below(256) as u8; 1 + random.below(8)]),
                    },
                    4 => Op::RecordAt {
                        revision: random.below(10) as u64,
                        name: format!("name{}", random.below(4)),
                    },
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

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.is_empty() || self.ops.len() > MAX_OPS {
            return Err("store operation count out of bounds".into());
        }
        for op in &self.ops {
            match op {
                Op::Check { document } => match document {
                    DocSpec::Raw(bytes) if bytes.len() > MAX_RAW_BYTES => {
                        return Err("store raw document out of bounds".into());
                    }
                    DocSpec::Records { valid, invalid, .. }
                        if *valid > MAX_DOC_RECORDS || *invalid > MAX_DOC_RECORDS =>
                    {
                        return Err("store record count out of bounds".into());
                    }
                    DocSpec::Excess { count } if *count > MAX_DOC_RECORDS => {
                        return Err("store excess count out of bounds".into());
                    }
                    _ => {}
                },
                Op::RecordAt { name, .. } if name.len() > MAX_NAME => {
                    return Err("store record name out of bounds".into());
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
            match op {
                Op::Check { document } => match document {
                    DocSpec::Records {
                        valid,
                        invalid,
                        self_revision,
                        document_revision,
                    } => {
                        if *valid > 0 {
                            let mut candidate = self.clone();
                            candidate.ops[index] = Op::Check {
                                document: DocSpec::Records {
                                    valid: valid - 1,
                                    invalid: *invalid,
                                    self_revision: *self_revision,
                                    document_revision: *document_revision,
                                },
                            };
                            reduced.push(candidate);
                        }
                        if *invalid > 0 {
                            let mut candidate = self.clone();
                            candidate.ops[index] = Op::Check {
                                document: DocSpec::Records {
                                    valid: *valid,
                                    invalid: invalid - 1,
                                    self_revision: *self_revision,
                                    document_revision: *document_revision,
                                },
                            };
                            reduced.push(candidate);
                        }
                    }
                    DocSpec::Excess { count } if *count > 0 => {
                        let mut candidate = self.clone();
                        candidate.ops[index] = Op::Check {
                            document: DocSpec::Excess { count: count - 1 },
                        };
                        reduced.push(candidate);
                    }
                    DocSpec::Tamper { kind } if *kind > 0 => {
                        let mut candidate = self.clone();
                        candidate.ops[index] = Op::Check {
                            document: DocSpec::Tamper { kind: kind - 1 },
                        };
                        reduced.push(candidate);
                    }
                    _ => {}
                },
                Op::RecordAt { revision, name } if !name.is_empty() => {
                    let mut candidate = self.clone();
                    let mut shortened = name.clone();
                    shortened.pop();
                    candidate.ops[index] = Op::RecordAt {
                        revision: *revision,
                        name: shortened,
                    };
                    reduced.push(candidate);
                }
                _ => {}
            }
        }
        reduced
    }
}

pub fn run(case: &Case) -> Result<Vec<String>, String> {
    case.validate()?;
    let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
    let mut observations = Vec::new();
    for op in &case.ops {
        match op {
            Op::Check { document } => {
                let expected = write(directory.path(), document)?;
                check_load(directory.path(), &expected, &format!("check {document:?}"))?;
                observations.push(format!("check:{document:?}"));
            }
            Op::RecordAt { revision, name } => {
                let keypair = keypair(50);
                let record = record_at(&keypair, *revision, None, name);
                if !record.verify() {
                    return Err(format!("record-at {revision}: record does not verify"));
                }
                if record.revision != (*revision).max(1) {
                    return Err(format!(
                        "record-at {revision}: expected revision {}, got {}",
                        (*revision).max(1),
                        record.revision
                    ));
                }
                if record.label.as_deref() != Some(name.as_str()) {
                    return Err(format!("record-at {revision}: label mismatch"));
                }
                if record.node != keypair.node_id() {
                    return Err(format!("record-at {revision}: node mismatch"));
                }
                observations.push(format!("record-at:{revision}:{name}"));
            }
            Op::Inspect => {
                let loaded = load(directory.path(), self_node());
                observations.push(format!(
                    "records:{}:self:{}",
                    loaded.records.len(),
                    loaded.self_revision
                ));
            }
        }
    }
    Ok(observations)
}

/// Drive the real persistence task: initial write, deterministic reload, and a
/// coalesced update to a newer peer revision.
pub fn persistence() -> Result<Vec<String>, String> {
    let directory = tempfile::tempdir().map_err(|error| error.to_string())?;
    let node = self_node();
    let view: PeerMapView = Arc::new(RwLock::new(BTreeMap::new()));
    let own = PeerRecord::signed(
        &self_keypair(),
        3,
        None,
        Vec::new(),
        Some("self".to_owned()),
        3,
    );
    let other = PeerRecord::signed(
        &keypair(100),
        7,
        None,
        Vec::new(),
        Some("peer".to_owned()),
        7,
    );
    {
        let mut records = view.write();
        records.insert(own.node, own.clone());
        records.insert(other.node, other.clone());
    }
    let (engine, tasks, _runtime) = super::support::test_engine(2)?;
    let (written, mut completions) = tokio::sync::mpsc::unbounded_channel::<()>();
    let notify = spawn_observed_persistence(
        &tasks,
        directory.path().to_path_buf(),
        node,
        Arc::clone(&view),
        written,
    );
    notify();
    completions
        .blocking_recv()
        .ok_or_else(|| "persistence task stopped before its first write".to_owned())?;
    let loaded = load(directory.path(), node);
    if loaded.records.len() != 2 || loaded.self_revision != 3 {
        return Err(format!(
            "persistence initial reload: {} records, self revision {}",
            loaded.records.len(),
            loaded.self_revision
        ));
    }
    let newer = PeerRecord::signed(
        &keypair(100),
        9,
        None,
        Vec::new(),
        Some("peer2".to_owned()),
        9,
    );
    view.write().insert(newer.node, newer);
    notify();
    notify();
    completions
        .blocking_recv()
        .ok_or_else(|| "persistence task stopped before its update".to_owned())?;
    let loaded = load(directory.path(), node);
    if loaded.records.len() != 2
        || loaded.self_revision != 3
        || !loaded
            .records
            .iter()
            .any(|record| record.node == other.node && record.revision == 9)
    {
        return Err(format!(
            "persistence update reload: {} records, self revision {}",
            loaded.records.len(),
            loaded.self_revision
        ));
    }
    drop(notify);
    drop(engine);
    Ok(vec![
        "persistence:initial".into(),
        "persistence:update".into(),
    ])
}
