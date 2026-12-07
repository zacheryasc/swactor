//! `explorer`: lifetime supersession, per-channel ring retention, live/stale
//! policy, snapshot frame/byte bounds, and payload classes over the real
//! `LiveTelemetryExplorer` with an explicit `Instant` clock.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use crate::live_explorer::LiveTelemetryExplorer;
use crate::{FrameEvent, StreamEvent};

use super::support::*;
use crate::fuzz_ir::Failure;

pub const MAX_OPS: usize = 700;
const FRAME_HISTORY_CAP: usize = 500;
const SNAPSHOT_FRAME_CAP: usize = 500;
const SNAPSHOT_PAYLOAD_BYTE_CAP: usize = 256 * 1024;
const LIVE_TTL_MS: u64 = 8_000;
const STALE_STREAM_CAP: usize = 50;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Ingest {
        node: NodeSpec,
        life: LifeSpec,
        channel: ChanSpec,
        position: u64,
        payload: PayloadSpec,
        content: ContentSpec,
        at_ms: u32,
    },
    Snapshot {
        at_ms: u32,
    },
}

#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct FrameObs {
    pub node: String,
    pub life: u64,
    pub channel: String,
    pub position: u64,
    pub payload: Vec<u8>,
    pub decoded: Option<Value>,
}

#[derive(Debug, Serialize)]
pub enum Step {
    Ingest,
    Snapshot { frames: Vec<FrameObs> },
}

#[derive(Debug, Default, Serialize)]
pub struct Observation {
    pub steps: Vec<Step>,
}

#[derive(Clone)]
struct FrameModel {
    node: String,
    life: u64,
    channel: String,
    position: u64,
    payload: Vec<u8>,
    content: ContentSpec,
}

struct StreamSpec {
    node: NodeSpec,
    life: LifeSpec,
}

impl FrameModel {
    fn decoded(&self) -> Option<Value> {
        match self.content {
            ContentSpec::Json => serde_json::from_slice(&self.payload).ok(),
            ContentSpec::MessagePack => telemetry::decode_record_value(&self.payload).ok(),
            ContentSpec::Bytes | ContentSpec::Text => None,
        }
    }

    fn obs(&self) -> FrameObs {
        FrameObs {
            node: self.node.clone(),
            life: self.life,
            channel: self.channel.clone(),
            position: self.position,
            payload: self.payload.clone(),
            decoded: self.decoded(),
        }
    }
}

#[derive(Default)]
struct StreamModel {
    last_seen: u64,
    channels: BTreeMap<String, VecDeque<FrameModel>>,
}

#[derive(Default)]
struct Model {
    streams: BTreeMap<(String, u64), StreamModel>,
}

impl Model {
    fn prune(&mut self, now: u64) {
        let mut stale = self
            .streams
            .iter()
            .filter(|(_, stream)| now.saturating_sub(stream.last_seen) > LIVE_TTL_MS)
            .map(|(key, stream)| (key.clone(), stream.last_seen))
            .collect::<Vec<_>>();
        if stale.len() <= STALE_STREAM_CAP {
            return;
        }
        stale.sort_by_key(|(_, last_seen)| *last_seen);
        let excess = stale.len() - STALE_STREAM_CAP;
        for (key, _) in stale.into_iter().take(excess) {
            self.streams.remove(&key);
        }
    }

    fn ingest(
        &mut self,
        stream: StreamSpec,
        channel: ChanSpec,
        position: u64,
        payload: PayloadSpec,
        content: ContentSpec,
        now: u64,
    ) {
        let StreamSpec { node, life } = stream;
        let node_name = node.name();
        let newest = self
            .streams
            .keys()
            .filter(|(known, _)| known == &node_name)
            .map(|(_, known_life)| *known_life)
            .max();
        if newest.is_some_and(|newest| life.value() < newest) {
            return;
        }
        if newest.is_none_or(|newest| life.value() > newest) {
            self.streams.retain(|(known, _), _| known != &node_name);
        }
        let frame = FrameModel {
            node: node_name.clone(),
            life: life.value(),
            channel: channel.name(),
            position,
            payload: payload.bytes(),
            content,
        };
        let stream = self.streams.entry((node_name, life.value())).or_default();
        stream.last_seen = now;
        let frames = stream.channels.entry(channel.name()).or_default();
        if frames.len() >= FRAME_HISTORY_CAP {
            frames.pop_front();
        }
        frames.push_back(frame);
        self.prune(now);
    }

    fn snapshot(&mut self, now: u64) -> Vec<FrameObs> {
        self.prune(now);
        let queues = self
            .streams
            .values()
            .flat_map(|stream| stream.channels.values())
            .map(|frames| frames.iter().rev().cloned().collect::<Vec<_>>())
            .collect::<Vec<_>>();
        let mut cursors = vec![0usize; queues.len()];
        let mut frames = Vec::new();
        let mut payload_bytes = 0usize;
        'snapshot: loop {
            let mut found_frame = false;
            for (index, queue) in queues.iter().enumerate() {
                let Some(frame) = queue.get(cursors[index]) else {
                    continue;
                };
                cursors[index] += 1;
                found_frame = true;
                if frame.payload.len() > SNAPSHOT_PAYLOAD_BYTE_CAP - payload_bytes {
                    continue;
                }
                payload_bytes += frame.payload.len();
                frames.push(frame.clone());
                if frames.len() == SNAPSHOT_FRAME_CAP {
                    break 'snapshot;
                }
            }
            if !found_frame || payload_bytes == SNAPSHOT_PAYLOAD_BYTE_CAP {
                break;
            }
        }
        frames.sort_by(|left, right| {
            left.node
                .cmp(&right.node)
                .then_with(|| left.life.cmp(&right.life))
                .then_with(|| left.position.cmp(&right.position))
        });
        frames.iter().map(FrameModel::obs).collect()
    }
}

fn parse_frames(value: &Value) -> Result<Vec<FrameObs>, String> {
    let frames = value
        .get("frames")
        .and_then(Value::as_array)
        .ok_or("snapshot has no frames array")?;
    frames
        .iter()
        .map(|frame| {
            let stream = frame.get("stream").ok_or("frame has no stream")?;
            Ok(FrameObs {
                node: stream
                    .get("node")
                    .and_then(Value::as_str)
                    .ok_or("frame stream has no node")?
                    .to_owned(),
                life: stream
                    .get("life")
                    .and_then(Value::as_u64)
                    .ok_or("frame stream has no life")?,
                channel: frame
                    .get("channel")
                    .and_then(Value::as_str)
                    .ok_or("frame has no channel")?
                    .to_owned(),
                position: frame
                    .get("position")
                    .and_then(Value::as_u64)
                    .ok_or("frame has no position")?,
                payload: frame
                    .get("payload")
                    .and_then(Value::as_array)
                    .ok_or("frame has no payload")?
                    .iter()
                    .map(|byte| {
                        byte.as_u64()
                            .and_then(|byte| u8::try_from(byte).ok())
                            .ok_or("payload byte outside u8")
                    })
                    .collect::<Result<Vec<u8>, _>>()?,
                decoded: frame
                    .get("decoded_payload")
                    .cloned()
                    .filter(|value| !value.is_null()),
            })
        })
        .collect()
}

fn event_for(
    node: NodeSpec,
    life: LifeSpec,
    channel: ChanSpec,
    position: u64,
    payload: PayloadSpec,
    content: ContentSpec,
) -> FrameEvent {
    FrameEvent {
        stream: StreamEvent {
            node: node.name(),
            life: life.value(),
            origin: None,
            label: None,
        },
        channel: channel.name(),
        position,
        payload: payload.bytes(),
        content: content.content(),
    }
}

fn instant(start: Instant, at_ms: u32) -> Instant {
    start + Duration::from_millis(at_ms as u64)
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.len() > MAX_OPS {
            return Err(format!("at most {MAX_OPS} instructions"));
        }
        for (index, op) in self.ops.iter().enumerate() {
            match op {
                Op::Ingest {
                    node,
                    life,
                    position,
                    at_ms,
                    ..
                } => {
                    if node.0 > 63 {
                        return Err(format!("instruction {index}: node outside fixture"));
                    }
                    if life.value() == 0 || life.value() > 4 {
                        return Err(format!("instruction {index}: life outside fixture"));
                    }
                    if *position > 700 {
                        return Err(format!("instruction {index}: position outside fixture"));
                    }
                    if *at_ms > 120_000 {
                        return Err(format!("instruction {index}: time outside fixture"));
                    }
                }
                Op::Snapshot { at_ms } => {
                    if *at_ms > 120_000 {
                        return Err(format!("instruction {index}: time outside fixture"));
                    }
                }
            }
        }
        Ok(())
    }

    pub fn reductions(&self) -> Vec<Self> {
        let mut result = Vec::new();
        for width in [self.ops.len() / 2, 16, 2, 1] {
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

    pub fn execute(&self) -> Result<Observation, Failure> {
        self.validate()
            .map_err(|error| Failure::new("explorer.invalid_case", error))?;
        let view = LiveTelemetryExplorer::default();
        let start = Instant::now();
        let mut observation = Observation::default();
        for op in &self.ops {
            let step = match op {
                Op::Ingest {
                    node,
                    life,
                    channel,
                    position,
                    payload,
                    content,
                    at_ms,
                } => {
                    let event = event_for(*node, *life, *channel, *position, *payload, *content);
                    view.ingest_at(std::sync::Arc::new(event), instant(start, *at_ms));
                    Step::Ingest
                }
                Op::Snapshot { at_ms } => {
                    let value = view.snapshot_at(instant(start, *at_ms));
                    Step::Snapshot {
                        frames: parse_frames(&value)
                            .map_err(|error| Failure::new("dashboard.snapshot-shape", error))?,
                    }
                }
            };
            observation.steps.push(step);
        }
        self.check(&observation)
            .map_err(|failure| failure.with_observation(&observation))?;
        Ok(observation)
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        if observation.steps.len() != self.ops.len() {
            return Err(Failure::new(
                "explorer.observation_shape",
                "step count does not match program",
            ));
        }
        let mut model = Model::default();
        for (index, (op, step)) in self.ops.iter().zip(&observation.steps).enumerate() {
            match (op, step) {
                (
                    Op::Ingest {
                        node,
                        life,
                        channel,
                        position,
                        payload,
                        content,
                        at_ms,
                    },
                    Step::Ingest,
                ) => {
                    model.ingest(
                        StreamSpec {
                            node: *node,
                            life: *life,
                        },
                        *channel,
                        *position,
                        *payload,
                        *content,
                        *at_ms as u64,
                    );
                }
                (Op::Snapshot { at_ms }, Step::Snapshot { frames }) => {
                    let expected = model.snapshot(*at_ms as u64);
                    if *frames != expected {
                        return Err(classify(index, *at_ms, &expected, frames));
                    }
                }
                _ => {
                    return Err(Failure::new(
                        "explorer.observation_shape",
                        format!("instruction {index}: step kind does not match operation"),
                    ));
                }
            }
        }
        Ok(())
    }
}

fn classify(index: usize, at_ms: u32, expected: &[FrameObs], actual: &[FrameObs]) -> Failure {
    let stream_differs = expected.len() != actual.len()
        && expected
            .iter()
            .map(|frame| (&frame.node, frame.life))
            .collect::<std::collections::BTreeSet<_>>()
            != actual
                .iter()
                .map(|frame| (&frame.node, frame.life))
                .collect::<std::collections::BTreeSet<_>>();
    let invariant = if expected
        .iter()
        .zip(actual)
        .any(|(expected, actual)| expected.node != actual.node || expected.life != actual.life)
    {
        "dashboard.lifetime"
    } else if stream_differs && at_ms > LIVE_TTL_MS as u32 {
        "dashboard.staleness"
    } else if expected
        .iter()
        .zip(actual)
        .any(|(expected, actual)| expected.decoded != actual.decoded)
    {
        "dashboard.payload-class"
    } else if expected
        .iter()
        .zip(actual)
        .any(|(expected, actual)| expected.channel != actual.channel)
    {
        "dashboard.channel-retention"
    } else {
        "dashboard.snapshot-bound"
    };
    Failure::new(
        invariant,
        format!(
            "instruction {index}: expected {} frames, observed {}: {:?} vs {:?}",
            expected.len(),
            actual.len(),
            expected.iter().take(4).collect::<Vec<_>>(),
            actual.iter().take(4).collect::<Vec<_>>()
        ),
    )
}

fn ingest_op(
    node: u8,
    life: u64,
    channel: ChanSpec,
    position: u64,
    payload: PayloadSpec,
    content: ContentSpec,
    at_ms: u32,
) -> Op {
    Op::Ingest {
        node: NodeSpec(node),
        life: LifeSpec(life),
        channel,
        position,
        payload,
        content,
        at_ms,
    }
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random(seed ^ 0x0e1a_9e12);
    (0..count)
        .map(|program| {
            let mut ops = Vec::new();
            match program % 4 {
                0 => {
                    ops.push(ingest_op(
                        0,
                        1,
                        ChanSpec::Mystery(1),
                        0,
                        PayloadSpec::Json(1),
                        ContentSpec::Json,
                        0,
                    ));
                    for position in 0..(FRAME_HISTORY_CAP as u64 + 5) {
                        ops.push(ingest_op(
                            0,
                            1,
                            ChanSpec::HostCpu,
                            position,
                            PayloadSpec::Text,
                            ContentSpec::Bytes,
                            (1 + position / 100) as u32,
                        ));
                    }
                    ops.push(Op::Snapshot { at_ms: 2_000 });
                }
                1 => {
                    for node in 0..60 {
                        ops.push(ingest_op(
                            node,
                            1,
                            ChanSpec::HostCpu,
                            0,
                            PayloadSpec::Text,
                            ContentSpec::Bytes,
                            node as u32,
                        ));
                    }
                    ops.push(Op::Snapshot {
                        at_ms: LIVE_TTL_MS as u32,
                    });
                    ops.push(Op::Snapshot {
                        at_ms: LIVE_TTL_MS as u32 + 1,
                    });
                    ops.push(Op::Snapshot {
                        at_ms: LIVE_TTL_MS as u32 + 1_000,
                    });
                }
                2 => {
                    ops.push(ingest_op(
                        0,
                        1,
                        ChanSpec::RuntimeActors,
                        0,
                        PayloadSpec::Json(1),
                        ContentSpec::Json,
                        100,
                    ));
                    ops.push(ingest_op(
                        0,
                        1,
                        ChanSpec::HostCpu,
                        1,
                        PayloadSpec::Large,
                        ContentSpec::Bytes,
                        110,
                    ));
                    ops.push(ingest_op(
                        0,
                        2,
                        ChanSpec::RuntimeActors,
                        0,
                        PayloadSpec::Json(2),
                        ContentSpec::Json,
                        120,
                    ));
                    ops.push(ingest_op(
                        0,
                        1,
                        ChanSpec::RuntimeActors,
                        1,
                        PayloadSpec::Json(3),
                        ContentSpec::Json,
                        130,
                    ));
                    ops.push(ingest_op(
                        0,
                        2,
                        ChanSpec::HostCpu,
                        2,
                        PayloadSpec::Large,
                        ContentSpec::Bytes,
                        140,
                    ));
                    ops.push(ingest_op(
                        0,
                        2,
                        ChanSpec::HostCpu,
                        3,
                        PayloadSpec::Large,
                        ContentSpec::Bytes,
                        150,
                    ));
                    ops.push(ingest_op(
                        0,
                        2,
                        ChanSpec::Mystery(2),
                        0,
                        PayloadSpec::Huge,
                        ContentSpec::Bytes,
                        160,
                    ));
                    ops.push(ingest_op(
                        1,
                        1,
                        ChanSpec::Mystery(1),
                        0,
                        PayloadSpec::Json(9),
                        ContentSpec::Bytes,
                        170,
                    ));
                    ops.push(ingest_op(
                        1,
                        1,
                        ChanSpec::SwitchboardNode,
                        1,
                        PayloadSpec::InvalidJson,
                        ContentSpec::Json,
                        180,
                    ));
                    ops.push(Op::Snapshot { at_ms: 200 });
                }
                _ => {
                    let mut at = 0u32;
                    let limit = 30 + random.pick(50);
                    for _ in 0..limit {
                        at += 1 + (random.byte() % 20) as u32;
                        if random.pick(3) == 0 {
                            ops.push(Op::Snapshot { at_ms: at });
                        } else {
                            let node = NodeSpec(random.byte() % 4);
                            let life = LifeSpec(1 + (random.byte() % 3) as u64);
                            let channel = match random.pick(5) {
                                0 => ChanSpec::RuntimeActors,
                                1 => ChanSpec::SwitchboardNode,
                                2 => ChanSpec::HostCpu,
                                3 => ChanSpec::ProcessStdout,
                                _ => ChanSpec::Mystery(random.byte()),
                            };
                            let content = match random.pick(4) {
                                0 => ContentSpec::Json,
                                1 => ContentSpec::Bytes,
                                2 => ContentSpec::Text,
                                _ => ContentSpec::Json,
                            };
                            // Large/Huge payloads stay in the stable bound case;
                            // random snapshots must not multiply corpus size.
                            let payload = match random.pick(7) {
                                0..=2 => PayloadSpec::Json(random.byte() % 16),
                                3 => PayloadSpec::InvalidJson,
                                4 => PayloadSpec::Text,
                                5 => PayloadSpec::Binary,
                                _ => PayloadSpec::Empty,
                            };
                            ops.push(ingest_op(
                                node.0,
                                life.value(),
                                channel,
                                (random.byte() % 20) as u64,
                                payload,
                                content,
                                at,
                            ));
                        }
                    }
                    ops.push(Op::Snapshot { at_ms: at + 1 });
                }
            }
            Case { ops }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn inconsistent_lifetime(case: &Case) -> Result<(), Failure> {
        let mut observation = case.execute()?;
        let mut corrupted = false;
        for step in &mut observation.steps {
            if let Step::Snapshot { frames } = step
                && let Some(frame) = frames.iter_mut().find(|frame| frame.life > 1)
            {
                frame.life = 1;
                corrupted = true;
            }
            if corrupted {
                break;
            }
        }
        if !corrupted {
            return Ok(());
        }
        case.check(&observation)
    }

    #[test]
    fn late_lifetime_history_is_rejected_and_minimized_with_dependencies() {
        let case = Case {
            ops: vec![
                ingest_op(
                    0,
                    1,
                    ChanSpec::RuntimeActors,
                    0,
                    PayloadSpec::Json(1),
                    ContentSpec::Json,
                    10,
                ),
                ingest_op(
                    0,
                    2,
                    ChanSpec::RuntimeActors,
                    0,
                    PayloadSpec::Json(2),
                    ContentSpec::Json,
                    20,
                ),
                ingest_op(
                    0,
                    1,
                    ChanSpec::RuntimeActors,
                    1,
                    PayloadSpec::Json(3),
                    ContentSpec::Json,
                    30,
                ),
                ingest_op(
                    1,
                    1,
                    ChanSpec::HostCpu,
                    0,
                    PayloadSpec::Text,
                    ContentSpec::Bytes,
                    40,
                ),
                Op::Snapshot { at_ms: 50 },
            ],
        };
        case.validate().unwrap();
        let failure = inconsistent_lifetime(&case).unwrap_err();
        assert_eq!(failure.invariant, "dashboard.lifetime");
        let saved = crate::fuzz_ir::SavedCase {
            schema_version: 1,
            generator_version: 1,
            seed: 0,
            program: crate::fuzz_ir::Program::Explorer(case.clone()),
        };
        let minimized = crate::fuzz_ir::minimize(&saved, &failure, |candidate| {
            let crate::fuzz_ir::Program::Explorer(case) = &candidate.program else {
                panic!("explorer shrink changed language")
            };
            inconsistent_lifetime(case)
        });
        let crate::fuzz_ir::Program::Explorer(reduced) = minimized.program else {
            panic!("explorer shrink changed language")
        };
        reduced.validate().unwrap();
        assert!(reduced.ops.len() < case.ops.len());
        assert_eq!(
            inconsistent_lifetime(&reduced).unwrap_err().invariant,
            failure.invariant
        );
        let mut no_snapshot = case.clone();
        no_snapshot.ops.pop();
        assert!(inconsistent_lifetime(&no_snapshot).is_ok());
    }
}
