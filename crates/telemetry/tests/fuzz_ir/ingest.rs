//! `ingest`: first-insert by position, stream identity, out-of-order arrival,
//! and interior-gap derivation over the real consumer/store.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use telemetry::frame::{ChannelId, Frame, Position, StreamId};
use telemetry::ingest::Consumer;
use telemetry::transport::Delivery;

use super::support::*;
use crate::Failure;

pub const MAX_OPS: usize = 96;
const HUGE_BASE: u64 = 1 << 44;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum PositionSpec {
    Small(u8),
    Huge(u8),
}

impl PositionSpec {
    fn value(self) -> u64 {
        match self {
            Self::Small(value) => value as u64,
            Self::Huge(value) => HUGE_BASE + value as u64,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FrameSpec {
    pub stream: StreamSpec,
    pub position: PositionSpec,
    pub channel: u16,
    pub payload: PayloadSpec,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Accept { id: u16, frame: FrameSpec },
    Duplicate { target: u16, change: u8 },
    Inspect,
}

#[derive(Debug, Default, Serialize)]
pub struct Observation {
    pub steps: Vec<Step>,
}

#[derive(Debug, Serialize)]
pub enum Step {
    Accept { stored: bool },
    Inspect { store: StoreObs },
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct StoreObs {
    pub streams: Vec<StreamObs>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct StreamObs {
    pub stream: StreamSpec,
    pub frames: Vec<FrameObs>,
    pub gaps: Vec<(u64, u64)>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct FrameObs {
    pub channel: u16,
    pub position: u64,
    pub payload: PayloadSpec,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FrameModel {
    channel: u16,
    payload: PayloadSpec,
}

#[derive(Default)]
struct Model {
    streams: BTreeMap<StreamSpec, BTreeMap<u64, FrameModel>>,
}

impl Model {
    fn record(&mut self, frame: &FrameSpec) -> bool {
        let stream = self.streams.entry(frame.stream).or_default();
        match stream.entry(frame.position.value()) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(FrameModel {
                    channel: frame.channel,
                    payload: frame.payload,
                });
                true
            }
            std::collections::btree_map::Entry::Occupied(_) => false,
        }
    }

    fn obs(&self) -> StoreObs {
        StoreObs {
            streams: self
                .streams
                .iter()
                .map(|(stream, frames)| StreamObs {
                    stream: *stream,
                    frames: frames
                        .iter()
                        .map(|(position, frame)| FrameObs {
                            channel: frame.channel,
                            position: *position,
                            payload: frame.payload,
                        })
                        .collect(),
                    gaps: gaps(frames.keys().copied()),
                })
                .collect(),
        }
    }
}

fn gaps(positions: impl Iterator<Item = u64>) -> Vec<(u64, u64)> {
    let mut spans = Vec::new();
    let mut previous: Option<u64> = None;
    for position in positions {
        if let Some(before) = previous
            && position > before + 1
        {
            spans.push((before + 1, position - 1));
        }
        previous = Some(position);
    }
    spans
}

fn delivery(frame: &FrameSpec) -> Delivery {
    let stream = frame.stream.id();
    Delivery::new(
        stream,
        Frame::new(
            ChannelId(frame.channel as u32),
            Position(frame.position.value()),
            super::support::payload(frame.payload),
        ),
    )
}

fn duplicate(frame: &FrameSpec, change: u8) -> FrameSpec {
    let mut copy = frame.clone();
    match change % 3 {
        0 => {}
        1 => copy.payload = PayloadSpec(copy.payload.0.wrapping_add(3) % PAYLOAD_COUNT),
        _ => copy.channel = (copy.channel + 1) % 9,
    }
    copy
}

fn store_obs(consumer: &Consumer) -> StoreObs {
    let store = consumer.store();
    let mut streams = store
        .stream_ids()
        .map(|stream: &StreamId| {
            let stored = store.stream(stream).expect("listed stream is present");
            let spec = StreamSpec {
                node: node_index(stream.node.as_str()),
                life: stream.life.0,
            };
            StreamObs {
                stream: spec,
                frames: stored
                    .frames()
                    .map(|frame: &Frame| FrameObs {
                        channel: frame.channel.0 as u16,
                        position: frame.position.0,
                        payload: payload_spec(&frame.payload),
                    })
                    .collect(),
                gaps: stored
                    .gap_spans()
                    .into_iter()
                    .map(|span| (span.start, span.end))
                    .collect(),
            }
        })
        .collect::<Vec<_>>();
    streams.sort_by(|left, right| {
        left.stream
            .node
            .cmp(&right.stream.node)
            .then_with(|| left.stream.life.cmp(&right.stream.life))
    });
    StoreObs { streams }
}

fn node_index(node: &str) -> u8 {
    node.strip_prefix("node-")
        .and_then(|value| value.parse().ok())
        .unwrap_or(u8::MAX)
}

fn payload_spec(bytes: &[u8]) -> PayloadSpec {
    (0..PAYLOAD_COUNT)
        .map(PayloadSpec)
        .find(|spec| super::support::payload(*spec) == bytes)
        .unwrap_or(PayloadSpec(u8::MAX))
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.len() > MAX_OPS {
            return Err(format!("at most {MAX_OPS} instructions"));
        }
        let mut accepted = BTreeMap::new();
        for (index, op) in self.ops.iter().enumerate() {
            match op {
                Op::Accept { id, frame } => {
                    if accepted.insert(*id, frame.clone()).is_some() {
                        return Err(format!("instruction {index}: duplicate frame identity"));
                    }
                    if frame.stream.node > 2 || frame.channel > 8 {
                        return Err(format!("instruction {index}: frame outside fixture"));
                    }
                    if frame.payload.0 as usize >= PAYLOAD_COUNT as usize {
                        return Err(format!("instruction {index}: payload outside fixture"));
                    }
                    match frame.position {
                        PositionSpec::Small(value) if value > 16 => {
                            return Err(format!(
                                "instruction {index}: small position outside fixture"
                            ));
                        }
                        PositionSpec::Huge(value) if value > 8 => {
                            return Err(format!(
                                "instruction {index}: huge position outside fixture"
                            ));
                        }
                        _ => {}
                    }
                }
                Op::Duplicate { target, .. } => {
                    if !accepted.contains_key(target) {
                        return Err(format!(
                            "instruction {index}: duplicate before frame {target}"
                        ));
                    }
                }
                Op::Inspect => {}
            }
        }
        Ok(())
    }

    pub fn reductions(&self) -> Vec<Self> {
        let mut result = Vec::new();
        for width in [self.ops.len() / 2, 8, 2, 1] {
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
            .map_err(|error| Failure::new("ingest.invalid_case", error))?;
        let mut consumer = Consumer::new();
        let mut accepted = BTreeMap::<u16, FrameSpec>::new();
        let mut observation = Observation::default();
        for op in &self.ops {
            let step = match op {
                Op::Accept { id, frame } => {
                    accepted.insert(*id, frame.clone());
                    Step::Accept {
                        stored: consumer.accept(delivery(frame)),
                    }
                }
                Op::Duplicate { target, change } => {
                    let frame = accepted.get(target).ok_or_else(|| {
                        Failure::new("ingest.invalid_case", "duplicate before frame")
                    })?;
                    let changed = duplicate(frame, *change);
                    Step::Accept {
                        stored: consumer.accept(delivery(&changed)),
                    }
                }
                Op::Inspect => Step::Inspect {
                    store: store_obs(&consumer),
                },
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
                "ingest.observation_shape",
                "step count does not match program",
            ));
        }
        let mut model = Model::default();
        let mut accepted = BTreeMap::<u16, FrameSpec>::new();
        for (index, (op, step)) in self.ops.iter().zip(&observation.steps).enumerate() {
            match (op, step) {
                (Op::Accept { id, frame }, Step::Accept { stored }) => {
                    accepted.insert(*id, frame.clone());
                    let expected = model.record(frame);
                    if *stored != expected {
                        return Err(Failure::new(
                            "ingest.first-insert",
                            format!(
                                "instruction {index}: expected stored={expected}; observed {stored}"
                            ),
                        ));
                    }
                }
                (Op::Duplicate { target, change }, Step::Accept { stored }) => {
                    let frame = accepted.get(target).ok_or_else(|| {
                        Failure::new("ingest.invalid_case", "duplicate before frame")
                    })?;
                    let changed = duplicate(frame, *change);
                    let expected = model.record(&changed);
                    if *stored != expected {
                        return Err(Failure::new(
                            "ingest.first-insert",
                            format!(
                                "instruction {index}: expected stored={expected}; observed {stored}"
                            ),
                        ));
                    }
                }
                (Op::Inspect, Step::Inspect { store }) => {
                    let expected = model.obs();
                    if *store != expected {
                        let invariant = if store.streams.len() != expected.streams.len()
                            || store
                                .streams
                                .iter()
                                .zip(&expected.streams)
                                .any(|(actual, expected)| actual.stream != expected.stream)
                        {
                            "ingest.identity"
                        } else if store
                            .streams
                            .iter()
                            .zip(&expected.streams)
                            .any(|(actual, expected)| actual.gaps != expected.gaps)
                        {
                            "ingest.gaps"
                        } else {
                            "ingest.first-insert"
                        };
                        return Err(Failure::new(
                            invariant,
                            format!(
                                "instruction {index}: expected {expected:?}; observed {store:?}"
                            ),
                        ));
                    }
                }
                _ => {
                    return Err(Failure::new(
                        "ingest.observation_shape",
                        format!("instruction {index}: step kind does not match operation"),
                    ));
                }
            }
        }
        Ok(())
    }
}

struct Builder {
    case: Case,
    model: Model,
    next_id: u16,
}

impl Builder {
    fn new() -> Self {
        Self {
            case: Case { ops: Vec::new() },
            model: Model::default(),
            next_id: 0,
        }
    }

    fn accept(&mut self, frame: FrameSpec) -> u16 {
        let id = self.next_id;
        self.next_id += 1;
        self.model.record(&frame);
        self.case.ops.push(Op::Accept { id, frame });
        id
    }

    fn duplicate(&mut self, target: u16, change: u8) {
        self.case.ops.push(Op::Duplicate { target, change });
    }
}

fn spec(random: &mut Random, huge: bool) -> FrameSpec {
    FrameSpec {
        stream: StreamSpec {
            node: random.byte() % 3,
            life: 1 + (random.byte() % 2) as u64,
        },
        position: if huge {
            PositionSpec::Huge(random.byte() % 6)
        } else {
            PositionSpec::Small(random.byte() % 9)
        },
        channel: (random.byte() % 5) as u16,
        payload: PayloadSpec(random.byte() % PAYLOAD_COUNT),
    }
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random(seed ^ 0x1e5a_1e57);
    (0..count)
        .map(|program| {
            let mut builder = Builder::new();
            // Seeded cross-stream and first-insert evidence.
            let base = StreamSpec { node: 0, life: 1 };
            let other_life = StreamSpec { node: 0, life: 2 };
            let other_node = StreamSpec { node: 1, life: 1 };
            let first = builder.accept(FrameSpec {
                stream: base,
                position: PositionSpec::Small(0),
                channel: 1,
                payload: PayloadSpec(1),
            });
            builder.accept(FrameSpec {
                stream: base,
                position: PositionSpec::Small(2),
                channel: 2,
                payload: PayloadSpec(2),
            });
            builder.duplicate(first, 1);
            builder.accept(FrameSpec {
                stream: base,
                position: PositionSpec::Small(1),
                channel: 1,
                payload: PayloadSpec(3),
            });
            builder.duplicate(first, 0);
            builder.accept(FrameSpec {
                stream: other_life,
                position: PositionSpec::Small(0),
                channel: 3,
                payload: PayloadSpec(4),
            });
            builder.accept(FrameSpec {
                stream: other_node,
                position: PositionSpec::Small(0),
                channel: 4,
                payload: PayloadSpec(5),
            });
            if program % 2 == 0 {
                builder.accept(FrameSpec {
                    stream: base,
                    position: PositionSpec::Huge(0),
                    channel: 5,
                    payload: PayloadSpec(6),
                });
                builder.accept(FrameSpec {
                    stream: base,
                    position: PositionSpec::Huge(3),
                    channel: 5,
                    payload: PayloadSpec(7),
                });
            }
            builder.case.ops.push(Op::Inspect);
            let limit = 16 + random.pick(40);
            for _ in 0..limit {
                match random.pick(8) {
                    0..=4 => {
                        let huge = random.pick(6) == 0;
                        let frame = spec(&mut random, huge);
                        builder.accept(frame);
                    }
                    5 | 6 => {
                        let available = builder.next_id;
                        if available == 0 {
                            builder.accept(spec(&mut random, false));
                        } else {
                            builder.duplicate(
                                random.pick(available as usize) as u16,
                                random.byte() % 3,
                            );
                        }
                    }
                    _ => builder.case.ops.push(Op::Inspect),
                }
            }
            builder.case.ops.push(Op::Inspect);
            builder.case
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn inconsistent_first_insert(case: &Case) -> Result<(), Failure> {
        if !case.ops.iter().any(|op| matches!(op, Op::Duplicate { .. })) {
            return Ok(());
        }
        let mut observation = case.execute()?;
        let mut corrupted = false;
        for step in &mut observation.steps {
            if let Step::Inspect { store } = step {
                for stream in &mut store.streams {
                    if let Some(frame) = stream.frames.first_mut() {
                        frame.payload = PayloadSpec(frame.payload.0.wrapping_add(1));
                        corrupted = true;
                        break;
                    }
                }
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
    fn corrupted_first_insert_is_rejected_and_minimized_with_dependencies() {
        let case = Case {
            ops: vec![
                Op::Accept {
                    id: 0,
                    frame: FrameSpec {
                        stream: StreamSpec { node: 0, life: 1 },
                        position: PositionSpec::Small(3),
                        channel: 1,
                        payload: PayloadSpec(1),
                    },
                },
                Op::Accept {
                    id: 1,
                    frame: FrameSpec {
                        stream: StreamSpec { node: 0, life: 1 },
                        position: PositionSpec::Small(5),
                        channel: 2,
                        payload: PayloadSpec(2),
                    },
                },
                Op::Duplicate {
                    target: 0,
                    change: 1,
                },
                Op::Inspect,
            ],
        };
        case.validate().unwrap();
        let failure = inconsistent_first_insert(&case).unwrap_err();
        assert_eq!(failure.invariant, "ingest.first-insert");
        let saved = crate::SavedCase {
            schema_version: 1,
            generator_version: 1,
            seed: 0,
            program: crate::Program::Ingest(case.clone()),
        };
        let minimized = crate::minimize(&saved, &failure, |candidate| {
            let crate::Program::Ingest(case) = &candidate.program else {
                panic!("ingest shrink changed language")
            };
            inconsistent_first_insert(case)
        });
        let crate::Program::Ingest(reduced) = minimized.program else {
            panic!("ingest shrink changed language")
        };
        reduced.validate().unwrap();
        assert!(reduced.ops.len() < case.ops.len());
        assert_eq!(
            inconsistent_first_insert(&reduced).unwrap_err().invariant,
            failure.invariant
        );
        let mut invalid = case.clone();
        invalid.ops.remove(0);
        assert!(
            invalid.validate().is_err(),
            "removed accepted frame remained valid"
        );
        // Dropping the duplicate or the inspect removes the observed failure.
        for index in [2, 3] {
            let mut candidate = case.clone();
            candidate.ops.remove(index);
            assert!(inconsistent_first_insert(&candidate).is_ok());
        }
    }
}
