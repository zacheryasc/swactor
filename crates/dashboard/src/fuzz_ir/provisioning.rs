//! `provisioning`: the control-plane's Myelin provisioning/event/log fold over
//! the real `ControlPlaneView` with an explicit clock. It covers the synthetic
//! pre-join card, node/run identity, phase transitions, joins into a live
//! runtime stream, terminal removal/late-log suppression and orchestrator logs.

use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::{Duration, Instant};

use crate::control_plane::ControlPlaneView;
use crate::fuzz_ir::{Failure, Program, SavedCase, minimize};
use crate::{FrameEvent, StreamEvent};

pub const MAX_OPS: usize = 128;
const LIVE_TTL_MS: u64 = 8_000;
const MAX_TIME_MS: u32 = 7_000;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum EventKind {
    Requested,
    Creating,
    Bootstrapping,
    Joining,
    Acknowledging,
    NodeLive,
    ProvisionFailed,
    NodeStopped,
}

impl EventKind {
    fn name(self) -> &'static str {
        match self {
            Self::Requested => "Requested",
            Self::Creating => "Creating",
            Self::Bootstrapping => "Bootstrapping",
            Self::Joining => "Joining",
            Self::Acknowledging => "Acknowledging",
            Self::NodeLive => "NodeLive",
            Self::ProvisionFailed => "ProvisionFailed",
            Self::NodeStopped => "NodeStopped",
        }
    }

    fn phase(self) -> &'static str {
        match self {
            Self::Requested => "requested",
            Self::Creating => "creating",
            Self::Bootstrapping => "bootstrapping",
            Self::Joining => "joining",
            Self::Acknowledging => "acknowledging",
            Self::NodeLive => "running",
            Self::ProvisionFailed => "failed",
            Self::NodeStopped => "stopped",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Event {
        run: u8,
        node: u8,
        kind: EventKind,
        message: Option<String>,
        at_ms: u32,
    },
    Log {
        run: u8,
        node: u8,
        line: String,
        at_ms: u32,
    },
    OrchestratorLog {
        line: String,
        at_ms: u32,
    },
    Join {
        run: u8,
        node: u8,
        at_ms: u32,
    },
    Snapshot {
        at_ms: u32,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CardObs {
    pub key: String,
    pub label: Option<String>,
    pub phase: Option<String>,
    pub lines: Vec<String>,
    pub live: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotObs {
    pub op: usize,
    pub provisioning: Vec<CardObs>,
    pub live: Vec<CardObs>,
    pub provisioning_nodes: u32,
    pub live_nodes: u32,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Observation {
    pub snapshots: Vec<SnapshotObs>,
}

#[derive(Clone, Debug, Default)]
struct Entry {
    phase: Option<String>,
    lines: VecDeque<String>,
}

impl Entry {
    fn push(&mut self, phase: &str, line: Option<&str>) {
        self.phase = Some(phase.to_owned());
        if let Some(line) = line {
            if self.lines.len() == 50 {
                self.lines.pop_front();
            }
            self.lines.push_back(line.to_owned());
        }
    }
    fn obs(&self, key: String, label: Option<String>, live: bool) -> CardObs {
        CardObs {
            key,
            label,
            phase: self.phase.clone(),
            lines: self.lines.iter().cloned().collect(),
            live,
        }
    }
}

#[derive(Clone, Debug, Default)]
struct Model {
    provisioning: BTreeMap<(u8, u8), Entry>,
    live: BTreeMap<(String, u64), (Entry, Option<String>)>,
    finished: BTreeSet<(u8, u8)>,
    orchestrator: Entry,
    source_live: bool,
}

impl Model {
    fn key(run: u8, node: u8) -> (String, u64) {
        (node.to_string(), run as u64)
    }

    fn route(&mut self, run: u8, node: u8, phase: &str, source: Option<&str>, text: Option<&str>) {
        let identity = (run, node);
        let key = Self::key(run, node);
        let _ = source;
        let line = text.map(str::to_owned);
        let effective = |entry: Option<&Entry>| {
            if phase == "provisioning" {
                entry
                    .and_then(|entry| entry.phase.clone())
                    .unwrap_or_else(|| "provisioning".to_owned())
            } else {
                phase.to_owned()
            }
        };
        if matches!(phase, "failed" | "stopped") {
            if let Some((entry, _)) = self.live.get_mut(&key) {
                entry.push(phase, line.as_deref());
            } else {
                self.provisioning.remove(&identity);
            }
            self.finished.insert(identity);
        } else {
            if phase != "provisioning" {
                self.finished.remove(&identity);
            }
            if let Some((entry, _)) = self.live.get_mut(&key) {
                let phase = effective(Some(&*entry));
                entry.push(&phase, line.as_deref());
            } else if !self.finished.contains(&identity) {
                let entry = self.provisioning.entry(identity).or_default();
                let phase = effective(Some(entry));
                entry.push(&phase, line.as_deref());
            }
        }
    }

    fn apply(&mut self, op: &Op) {
        match op {
            Op::Event {
                run,
                node,
                kind,
                message,
                ..
            } => {
                self.source_live = true;
                let phase = kind.phase();
                let source = message.as_ref().map(|_| "provider");
                self.route(*run, *node, phase, source, message.as_deref());
            }
            Op::Log {
                run, node, line, ..
            } => {
                self.source_live = true;
                self.route(*run, *node, "provisioning", Some("stdout"), Some(line));
            }
            Op::OrchestratorLog { line, .. } => {
                self.source_live = true;
                self.orchestrator.push("running", Some(line));
            }
            Op::Join { run, node, .. } => {
                let key = Self::key(*run, *node);
                if let Some(entry) = self.provisioning.remove(&(*run, *node)) {
                    self.live
                        .insert(key, (entry, Some("joined node".to_owned())));
                } else {
                    self.live
                        .entry(key)
                        .or_insert_with(|| (Entry::default(), Some("joined node".to_owned())));
                }
            }
            Op::Snapshot { .. } => {}
        }
    }

    fn snapshot(
        &self,
        op: usize,
        now: Instant,
        times: &mut BTreeMap<String, Instant>,
    ) -> SnapshotObs {
        let mut provisioning = Vec::new();
        for ((run, node), entry) in &self.provisioning {
            let key = format!("{node}#{run}");
            provisioning.push(entry.obs(key, Some("pending node".to_owned()), true));
        }
        provisioning.sort_by(|left, right| left.key.cmp(&right.key));
        let mut live = Vec::new();
        if self.source_live {
            live.push(self.orchestrator.obs(
                "myelin-orchestrator#0".to_owned(),
                Some("provisioning supervisor".to_owned()),
                true,
            ));
        }
        for ((node, life), (entry, label)) in &self.live {
            let key = format!("{node}#{life}");
            let last = times.get(&key).copied().unwrap_or(now);
            let live_flag = now.duration_since(last) <= Duration::from_millis(LIVE_TTL_MS);
            live.push(entry.obs(key, label.clone(), live_flag));
        }
        SnapshotObs {
            op,
            provisioning_nodes: provisioning.len() as u32,
            live_nodes: live.len() as u32,
            provisioning,
            live,
        }
    }
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.len() > MAX_OPS {
            return Err(format!("at most {MAX_OPS} provisioning instructions"));
        }
        let mut last = 0;
        for (index, op) in self.ops.iter().enumerate() {
            let (run, node, at_ms) = match op {
                Op::Event {
                    run,
                    node,
                    at_ms,
                    message,
                    ..
                } => {
                    if message.as_ref().is_some_and(|text| text.len() > 256) {
                        return Err(format!("instruction {index}: message exceeds bound"));
                    }
                    (*run, *node, *at_ms)
                }
                Op::Log {
                    run,
                    node,
                    line,
                    at_ms,
                } => {
                    if line.len() > 256 {
                        return Err(format!("instruction {index}: log line exceeds bound"));
                    }
                    (*run, *node, *at_ms)
                }
                Op::Join {
                    run, node, at_ms, ..
                } => (*run, *node, *at_ms),
                Op::OrchestratorLog { line, at_ms } => {
                    if line.len() > 256 {
                        return Err(format!("instruction {index}: log line exceeds bound"));
                    }
                    (0, 0, *at_ms)
                }
                Op::Snapshot { at_ms } => (0, 0, *at_ms),
            };
            if run > 7 || node > 7 || at_ms > MAX_TIME_MS || at_ms < last {
                return Err(format!("instruction {index}: identity/time outside bound"));
            }
            last = at_ms;
        }
        Ok(())
    }

    pub fn execute(&self) -> Result<Observation, Failure> {
        self.validate()
            .map_err(|error| Failure::new("provisioning.invalid_case", error))?;
        let view = ControlPlaneView::default();
        let base = Instant::now();
        let mut model = Model::default();
        let mut observation = Observation::default();
        let mut times = BTreeMap::new();
        for (index, op) in self.ops.iter().enumerate() {
            let now = base + Duration::from_millis(op_at(op) as u64);
            match op {
                Op::Event {
                    run,
                    node,
                    kind,
                    message,
                    ..
                } => view.ingest_at(
                    &FrameEvent {
                        stream: source_stream(),
                        channel: "myelin.provisioning.events".to_owned(),
                        position: index as u64,
                        payload: json!({
                            "event": {
                                "kind": kind.name(),
                                "run_id": run,
                                "node_id": node,
                                "message": message,
                            }
                        })
                        .to_string()
                        .into_bytes(),
                        content: telemetry::frame::ChannelContent::JsonRecord {
                            schema: Some("myelin.provisioning.events".to_owned()),
                        },
                    },
                    now,
                ),
                Op::Log {
                    run, node, line, ..
                } => view.ingest_at(
                    &FrameEvent {
                        stream: source_stream(),
                        channel: format!("myelin.provisioning.logs.node.{node}.stdout"),
                        position: index as u64,
                        payload: json!({
                            "line": {
                                "run_id": run,
                                "node_id": node,
                                "stream": "Stdout",
                                "line": line,
                            }
                        })
                        .to_string()
                        .into_bytes(),
                        content: telemetry::frame::ChannelContent::JsonRecord {
                            schema: Some("myelin.provisioning.logs".to_owned()),
                        },
                    },
                    now,
                ),
                Op::OrchestratorLog { line, .. } => view.ingest_at(
                    &FrameEvent {
                        stream: source_stream(),
                        channel: "myelin.orchestrator.logs".to_owned(),
                        position: index as u64,
                        payload: json!({ "source": "Orchestrator", "line": line })
                            .to_string()
                            .into_bytes(),
                        content: telemetry::frame::ChannelContent::JsonRecord {
                            schema: Some("myelin.orchestrator.logs".to_owned()),
                        },
                    },
                    now,
                ),
                Op::Join { run, node, .. } => view.ingest_at(
                    &FrameEvent {
                        stream: StreamEvent {
                            node: node.to_string(),
                            life: *run as u64,
                            origin: Some("remote-node".to_owned()),
                            label: Some("joined node".to_owned()),
                        },
                        channel: "runtime.actors".to_owned(),
                        position: index as u64,
                        payload: br#"{"worker_id":0,"actors":[]}"#.to_vec(),
                        content: telemetry::frame::ChannelContent::JsonRecord {
                            schema: Some("runtime.actors".to_owned()),
                        },
                    },
                    now,
                ),
                Op::Snapshot { .. } => {
                    let expected = model.snapshot(index, now, &mut times);
                    let actual = actual_snapshot(&view.snapshot_at(now), index);
                    if actual != expected {
                        return Err(Failure::new(
                            "dashboard.provisioning",
                            format!("snapshot {index}: expected {expected:?}; observed {actual:?}"),
                        ));
                    }
                    observation.snapshots.push(expected);
                }
            }
            if let Op::Join { run, node, .. } = op {
                times.insert(format!("{node}#{run}"), now);
            }
            model.apply(op);
        }
        Ok(observation)
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        self.validate()
            .map_err(|error| Failure::new("provisioning.invalid_case", error))?;
        let base = Instant::now();
        let mut model = Model::default();
        let mut times = BTreeMap::new();
        let mut recorded = observation.snapshots.iter();
        for (index, op) in self.ops.iter().enumerate() {
            let now = base + Duration::from_millis(op_at(op) as u64);
            if matches!(op, Op::Snapshot { .. }) {
                let expected = model.snapshot(index, now, &mut times);
                let Some(actual) = recorded.next() else {
                    return Err(Failure::new(
                        "dashboard.provisioning",
                        format!("snapshot {index}: missing recorded snapshot"),
                    ));
                };
                if actual != &expected {
                    return Err(Failure::new(
                        "dashboard.provisioning",
                        format!("snapshot {index}: expected {expected:?}; recorded {actual:?}"),
                    ));
                }
            }
            if let Op::Join { run, node, .. } = op {
                times.insert(format!("{node}#{run}"), now);
            }
            model.apply(op);
        }
        Ok(())
    }

    pub fn reductions(&self) -> Vec<Self> {
        let mut result = Vec::new();
        for width in [self.ops.len() / 2, 4, 1] {
            if width == 0 || width > self.ops.len() {
                continue;
            }
            for start in (0..=self.ops.len() - width).step_by(width) {
                let mut reduced = self.clone();
                reduced.ops.drain(start..start + width);
                if reduced.validate().is_ok() {
                    result.push(reduced);
                }
            }
        }
        result
    }
}

fn op_at(op: &Op) -> u32 {
    match op {
        Op::Event { at_ms, .. }
        | Op::Log { at_ms, .. }
        | Op::OrchestratorLog { at_ms, .. }
        | Op::Join { at_ms, .. }
        | Op::Snapshot { at_ms } => *at_ms,
    }
}

fn source_stream() -> StreamEvent {
    StreamEvent {
        node: "myelin-orchestrator".to_owned(),
        life: 0,
        origin: Some("orchestrator".to_owned()),
        label: Some("provisioning supervisor".to_owned()),
    }
}

fn actual_snapshot(value: &serde_json::Value, op: usize) -> SnapshotObs {
    let cards = |name: &str| {
        value[name]
            .as_array()
            .map(|cards| {
                cards
                    .iter()
                    .map(|card| CardObs {
                        key: card["stream"]["key"]
                            .as_str()
                            .unwrap_or_default()
                            .to_owned(),
                        label: card["stream"]["label"].as_str().map(str::to_owned),
                        phase: card["output"]["phase"].as_str().map(str::to_owned),
                        lines: card["output"]["lines"]
                            .as_array()
                            .map(|lines| {
                                lines
                                    .iter()
                                    .filter_map(|line| line["text"].as_str().map(str::to_owned))
                                    .collect()
                            })
                            .unwrap_or_default(),
                        live: card["live"].as_bool().unwrap_or(false),
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    };
    SnapshotObs {
        op,
        provisioning: cards("provisioning"),
        live: cards("live"),
        provisioning_nodes: value["totals"]["provisioning_nodes"]
            .as_u64()
            .unwrap_or_default() as u32,
        live_nodes: value["totals"]["live_nodes"].as_u64().unwrap_or_default() as u32,
    }
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut cases = seeds();
    let mut random = Random(seed | 1);
    for _ in 0..count.min(32) {
        cases.push(generated(&mut random));
    }
    cases
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn pick(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }
}

fn seeds() -> Vec<Case> {
    vec![
        Case {
            ops: vec![
                Op::Event {
                    run: 1,
                    node: 2,
                    kind: EventKind::Requested,
                    message: None,
                    at_ms: 10,
                },
                Op::Log {
                    run: 1,
                    node: 2,
                    line: "pulling image".to_owned(),
                    at_ms: 20,
                },
                Op::Snapshot { at_ms: 30 },
            ],
        },
        Case {
            ops: vec![
                Op::Event {
                    run: 2,
                    node: 3,
                    kind: EventKind::Requested,
                    message: None,
                    at_ms: 10,
                },
                Op::Join {
                    run: 2,
                    node: 3,
                    at_ms: 20,
                },
                Op::Log {
                    run: 2,
                    node: 3,
                    line: "joined output".to_owned(),
                    at_ms: 30,
                },
                Op::Snapshot { at_ms: 40 },
            ],
        },
        Case {
            ops: vec![
                Op::Event {
                    run: 3,
                    node: 4,
                    kind: EventKind::Requested,
                    message: None,
                    at_ms: 10,
                },
                Op::Event {
                    run: 3,
                    node: 4,
                    kind: EventKind::ProvisionFailed,
                    message: Some("capacity".to_owned()),
                    at_ms: 20,
                },
                Op::Log {
                    run: 3,
                    node: 4,
                    line: "late provider line".to_owned(),
                    at_ms: 30,
                },
                Op::Snapshot { at_ms: 40 },
            ],
        },
        Case {
            ops: vec![
                Op::OrchestratorLog {
                    line: "orchestrator ready".to_owned(),
                    at_ms: 10,
                },
                Op::Event {
                    run: 4,
                    node: 5,
                    kind: EventKind::NodeLive,
                    message: None,
                    at_ms: 20,
                },
                Op::Snapshot { at_ms: 30 },
            ],
        },
    ]
}

fn generated(random: &mut Random) -> Case {
    let mut ops = Vec::new();
    let mut at = 0u32;
    for _ in 0..(3 + random.pick(10)) {
        at = at
            .saturating_add(1 + random.pick(300) as u32)
            .min(MAX_TIME_MS);
        let run = random.pick(8) as u8;
        let node = random.pick(8) as u8;
        let op = match random.pick(6) {
            0 => Op::Event {
                run,
                node,
                kind: match random.pick(8) {
                    0 => EventKind::Requested,
                    1 => EventKind::Creating,
                    2 => EventKind::Bootstrapping,
                    3 => EventKind::Joining,
                    4 => EventKind::Acknowledging,
                    5 => EventKind::NodeLive,
                    6 => EventKind::ProvisionFailed,
                    _ => EventKind::NodeStopped,
                },
                message: (random.next() & 1 == 0).then(|| format!("event-{}", random.next() % 16)),
                at_ms: at,
            },
            1 => Op::Log {
                run,
                node,
                line: format!("line-{}", random.next() % 32),
                at_ms: at,
            },
            2 => Op::Join {
                run,
                node,
                at_ms: at,
            },
            3 => Op::OrchestratorLog {
                line: format!("orchestrator-{}", random.next() % 16),
                at_ms: at,
            },
            4 => Op::Snapshot { at_ms: at },
            _ => Op::Event {
                run,
                node,
                kind: EventKind::ProvisionFailed,
                message: Some("failure".to_owned()),
                at_ms: at,
            },
        };
        ops.push(op);
    }
    if !matches!(ops.last(), Some(Op::Snapshot { .. })) {
        ops.push(Op::Snapshot { at_ms: at });
    }
    Case { ops }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn late_log_does_not_resurrect_terminal_provisioning_and_corruption_fails() {
        let mut seeds = seeds();
        let case = seeds.swap_remove(2);
        case.validate().unwrap();
        let mut observation = case.execute().unwrap();
        case.check(&observation).unwrap();
        let snapshot = observation.snapshots.first_mut().unwrap();
        snapshot.provisioning.push(CardObs {
            key: "4#3".to_owned(),
            label: Some("pending node".to_owned()),
            phase: Some("provisioning".to_owned()),
            lines: vec!["resurrected".to_owned()],
            live: true,
        });
        let failure = case.check(&observation).unwrap_err();
        assert_eq!(failure.invariant, "dashboard.provisioning");
        let saved = SavedCase {
            schema_version: 1,
            generator_version: 1,
            seed: 0,
            program: Program::Provisioning(case.clone()),
        };
        let minimized = minimize(&saved, &failure, |candidate| {
            let Program::Provisioning(case) = &candidate.program else {
                panic!("provisioning shrink changed language")
            };
            let mut observation = case.execute()?;
            if let Some(snapshot) = observation.snapshots.first_mut() {
                snapshot.provisioning.push(CardObs {
                    key: "4#3".to_owned(),
                    label: Some("pending node".to_owned()),
                    phase: Some("provisioning".to_owned()),
                    lines: vec!["resurrected".to_owned()],
                    live: true,
                });
            }
            case.check(&observation)
        });
        let Program::Provisioning(reduced) = minimized.program else {
            panic!("provisioning shrink changed language")
        };
        reduced.validate().unwrap();
        assert!(reduced.ops.len() < case.ops.len());
    }
}
