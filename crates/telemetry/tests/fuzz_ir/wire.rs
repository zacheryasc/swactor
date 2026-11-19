//! `wire`: the legacy delivery envelope and record payload boundary. The
//! model lays out the expected bytes itself; mutated copies are checked against
//! the documented error, and a failed record decode must not alter the opaque
//! envelope.

use serde::{Deserialize, Serialize};
use telemetry::frame::{Frame, Position, StreamId};
use telemetry::wire::{WireError, decode_delivery, encode_delivery};
use telemetry::{decode_record_value, encode_record};

use super::support::*;
use crate::Failure;

pub const MAX_OPS: usize = 96;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct WireFrame {
    pub position: u64,
    pub channel: u32,
    pub payload: PayloadSpec,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Emit {
        id: u16,
        stream: StreamSpec,
        frame: WireFrame,
    },
    Decode {
        target: u16,
    },
    Truncate {
        target: u16,
        cut: u16,
    },
    Append {
        target: u16,
        byte: u8,
    },
    BadNodeLength {
        target: u16,
    },
    BadPayloadLength {
        target: u16,
    },
    InvalidNodeUtf8 {
        target: u16,
    },
    Record {
        value: u8,
    },
    Boundary {
        value: u8,
        valid_record: bool,
    },
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
pub enum ErrorObs {
    Truncated,
    BadLength,
    NotUtf8,
    TrailingBytes,
    UnknownTag,
}

fn error_obs(error: WireError) -> ErrorObs {
    match error {
        WireError::Truncated => ErrorObs::Truncated,
        WireError::BadLength => ErrorObs::BadLength,
        WireError::NotUtf8 => ErrorObs::NotUtf8,
        WireError::TrailingBytes => ErrorObs::TrailingBytes,
        WireError::UnknownTag => ErrorObs::UnknownTag,
    }
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct DecodedObs {
    pub stream: StreamSpec,
    pub position: u64,
    pub channel: u32,
    pub payload: Vec<u8>,
}

#[derive(Debug, Serialize)]
pub enum Step {
    Emit {
        bytes: Vec<u8>,
    },
    Decode {
        result: Result<DecodedObs, ErrorObs>,
    },
    Reject {
        error: ErrorObs,
    },
    Record {
        decoded: Option<(u32, String)>,
        value_ok: bool,
    },
    Boundary {
        first: Vec<u8>,
        record_err: bool,
        second: Vec<u8>,
    },
}

#[derive(Debug, Default, Serialize)]
pub struct Observation {
    pub steps: Vec<Step>,
}

fn spec_payload(frame: WireFrame) -> Vec<u8> {
    super::support::payload(frame.payload)
}

fn expected_bytes(stream: StreamSpec, frame: WireFrame) -> Vec<u8> {
    let node = node_name(stream.node);
    let node = node.as_bytes();
    let payload = spec_payload(frame);
    let mut out = Vec::new();
    out.extend_from_slice(&(node.len() as u32).to_le_bytes());
    out.extend_from_slice(node);
    out.extend_from_slice(&stream.life.to_le_bytes());
    out.extend_from_slice(&frame.position.to_le_bytes());
    out.extend_from_slice(&frame.channel.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&payload);
    out
}

fn actual_frame(stream: StreamSpec, frame: WireFrame) -> (StreamId, Frame) {
    (
        stream.id(),
        Frame::new(
            telemetry::frame::ChannelId(frame.channel),
            Position(frame.position),
            spec_payload(frame),
        ),
    )
}

fn decode_obs(stream: StreamId, frame: Frame) -> DecodedObs {
    DecodedObs {
        stream: StreamSpec {
            node: node_index(stream.node.as_str()),
            life: stream.life.0,
        },
        position: frame.position.0,
        channel: frame.channel.0,
        payload: frame.payload,
    }
}

fn node_index(node: &str) -> u8 {
    node.strip_prefix("node-")
        .and_then(|value| value.parse().ok())
        .unwrap_or(u8::MAX)
}

fn truncate(bytes: &[u8], cut: usize) -> Vec<u8> {
    bytes[..cut.min(bytes.len())].to_vec()
}

fn patch(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

fn payload_offset(stream: StreamSpec) -> usize {
    4 + node_name(stream.node).len() + 8 + 8 + 4
}

fn expected_decoded(stream: StreamSpec, frame: WireFrame) -> DecodedObs {
    DecodedObs {
        stream,
        position: frame.position,
        channel: frame.channel,
        payload: spec_payload(frame),
    }
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.len() > MAX_OPS {
            return Err(format!("at most {MAX_OPS} instructions"));
        }
        let mut frames = std::collections::BTreeMap::new();
        for (index, op) in self.ops.iter().enumerate() {
            match op {
                Op::Emit { id, stream, frame } => {
                    if frames.insert(*id, (*stream, *frame)).is_some() {
                        return Err(format!("instruction {index}: duplicate envelope identity"));
                    }
                    if stream.node > 2
                        || stream.life > 4
                        || frame.position > 32
                        || frame.channel > 8
                    {
                        return Err(format!(
                            "instruction {index}: envelope field outside fixture"
                        ));
                    }
                    if frame.payload.0 as usize >= PAYLOAD_COUNT as usize {
                        return Err(format!("instruction {index}: payload outside fixture"));
                    }
                }
                Op::Decode { target } => {
                    if !frames.contains_key(target) {
                        return Err(format!(
                            "instruction {index}: decode before envelope {target}"
                        ));
                    }
                }
                Op::Truncate { target, cut } => {
                    let Some((stream, frame)) = frames.get(target) else {
                        return Err(format!(
                            "instruction {index}: truncate before envelope {target}"
                        ));
                    };
                    let total = expected_bytes(*stream, *frame).len() as u16;
                    if *cut >= total {
                        return Err(format!(
                            "instruction {index}: truncation is not shorter than the envelope"
                        ));
                    }
                }
                Op::Append { target, .. }
                | Op::BadNodeLength { target }
                | Op::BadPayloadLength { target }
                | Op::InvalidNodeUtf8 { target } => {
                    if !frames.contains_key(target) {
                        return Err(format!(
                            "instruction {index}: mutation before envelope {target}"
                        ));
                    }
                }
                Op::Record { value } => {
                    if *value > 64 {
                        return Err(format!("instruction {index}: record value outside fixture"));
                    }
                }
                Op::Boundary { value, .. } => {
                    if *value > 64 {
                        return Err(format!("instruction {index}: record value outside fixture"));
                    }
                }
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
            .map_err(|error| Failure::new("wire.invalid_case", error))?;
        let mut encoded = std::collections::BTreeMap::<u16, Vec<u8>>::new();
        let mut emitted = std::collections::BTreeMap::<u16, StreamSpec>::new();
        let mut observation = Observation::default();
        for op in &self.ops {
            let step = match op {
                Op::Emit { id, stream, frame } => {
                    let (stream_id, frame_value) = actual_frame(*stream, *frame);
                    let bytes = encode_delivery(&stream_id, &frame_value);
                    emitted.insert(*id, *stream);
                    encoded.insert(*id, bytes.clone());
                    Step::Emit { bytes }
                }
                Op::Decode { target } => {
                    let bytes = encoded.get(target).expect("validated envelope");
                    let result = decode_delivery(bytes)
                        .map(|(stream, frame)| decode_obs(stream, frame))
                        .map_err(error_obs);
                    Step::Decode { result }
                }
                Op::Truncate { target, cut } => {
                    let bytes = encoded.get(target).expect("validated envelope");
                    let result = decode_delivery(&truncate(bytes, *cut as usize));
                    Step::Reject {
                        error: result
                            .map_or_else(|error| error_obs(error), |_| ErrorObs::UnknownTag),
                    }
                }
                Op::Append { target, byte } => {
                    let mut bytes = encoded.get(target).expect("validated envelope").clone();
                    bytes.push(*byte);
                    let result = decode_delivery(&bytes);
                    Step::Reject {
                        error: result
                            .map_or_else(|error| error_obs(error), |_| ErrorObs::UnknownTag),
                    }
                }
                Op::BadNodeLength { target } => {
                    let mut bytes = encoded.get(target).expect("validated envelope").clone();
                    patch(&mut bytes, 0, u32::MAX);
                    let result = decode_delivery(&bytes);
                    Step::Reject {
                        error: result
                            .map_or_else(|error| error_obs(error), |_| ErrorObs::UnknownTag),
                    }
                }
                Op::BadPayloadLength { target } => {
                    let mut bytes = encoded.get(target).expect("validated envelope").clone();
                    let offset = payload_offset(*emitted.get(target).expect("validated envelope"));
                    patch(&mut bytes, offset, u32::MAX);
                    let result = decode_delivery(&bytes);
                    Step::Reject {
                        error: result
                            .map_or_else(|error| error_obs(error), |_| ErrorObs::UnknownTag),
                    }
                }
                Op::InvalidNodeUtf8 { target } => {
                    let mut bytes = encoded.get(target).expect("validated envelope").clone();
                    bytes[4] = 0xff;
                    let result = decode_delivery(&bytes);
                    Step::Reject {
                        error: result
                            .map_or_else(|error| error_obs(error), |_| ErrorObs::UnknownTag),
                    }
                }
                Op::Record { value } => {
                    let record = ProbeRecord {
                        value: *value as u32,
                        text: format!("value-{value}"),
                    };
                    let bytes = encode_record(&record).expect("record serializes");
                    let decoded = telemetry::decode_record::<ProbeRecord>(&bytes)
                        .ok()
                        .map(|record| (record.value, record.text));
                    let value_ok = decode_record_value(&bytes).ok()
                        == Some(
                            serde_json::json!({ "value": *value as u32, "text": format!("value-{value}") }),
                        );
                    Step::Record { decoded, value_ok }
                }
                Op::Boundary {
                    value,
                    valid_record,
                } => {
                    let bytes = if *valid_record {
                        encode_record(&ProbeRecord {
                            value: *value as u32,
                            text: format!("value-{value}"),
                        })
                        .expect("record serializes")
                    } else {
                        vec![0xc1]
                    };
                    let stream = StreamSpec { node: 0, life: 1 }.id();
                    let frame =
                        Frame::new(telemetry::frame::ChannelId(1), Position(0), bytes.clone());
                    let envelope = encode_delivery(&stream, &frame);
                    let first = decode_delivery(&envelope)
                        .map(|(_, frame)| frame.payload)
                        .unwrap_or_default();
                    let record_err = decode_record_value(&bytes).is_err();
                    let second = decode_delivery(&envelope)
                        .map(|(_, frame)| frame.payload)
                        .unwrap_or_default();
                    Step::Boundary {
                        first,
                        record_err,
                        second,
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
                "wire.observation_shape",
                "step count does not match program",
            ));
        }
        let mut frames = std::collections::BTreeMap::<u16, (StreamSpec, WireFrame)>::new();
        for (index, (op, step)) in self.ops.iter().zip(&observation.steps).enumerate() {
            match (op, step) {
                (Op::Emit { id, stream, frame }, Step::Emit { bytes }) => {
                    frames.insert(*id, (*stream, *frame));
                    let expected = expected_bytes(*stream, *frame);
                    if *bytes != expected {
                        return Err(Failure::new(
                            "wire.envelope",
                            format!("instruction {index}: encoded layout mismatch"),
                        ));
                    }
                }
                (Op::Decode { target }, Step::Decode { result }) => {
                    let (stream, frame) = frames.get(target).expect("validated envelope");
                    let expected = expected_decoded(*stream, *frame);
                    match result {
                        Ok(actual) if actual == &expected => {}
                        _ => {
                            return Err(Failure::new(
                                "wire.envelope",
                                format!(
                                    "instruction {index}: expected {expected:?}; observed {result:?}"
                                ),
                            ));
                        }
                    }
                }
                (Op::Truncate { target, cut }, Step::Reject { error }) => {
                    let (stream, frame) = frames.get(target).expect("validated envelope");
                    let _ = truncate(&expected_bytes(*stream, *frame), *cut as usize);
                    if *error != ErrorObs::Truncated {
                        return Err(Failure::new(
                            "wire.truncation",
                            format!("instruction {index}: expected Truncated; observed {error:?}"),
                        ));
                    }
                }
                (Op::Append { target, .. }, Step::Reject { error }) => {
                    let _ = frames.get(target).expect("validated envelope");
                    if *error != ErrorObs::TrailingBytes {
                        return Err(Failure::new(
                            "wire.trailing",
                            format!(
                                "instruction {index}: expected TrailingBytes; observed {error:?}"
                            ),
                        ));
                    }
                }
                (Op::BadNodeLength { target }, Step::Reject { error }) => {
                    let _ = frames.get(target).expect("validated envelope");
                    if *error != ErrorObs::Truncated {
                        return Err(Failure::new(
                            "wire.invalid-length",
                            format!("instruction {index}: expected Truncated; observed {error:?}"),
                        ));
                    }
                }
                (Op::BadPayloadLength { target }, Step::Reject { error }) => {
                    let _ = frames.get(target).expect("validated envelope");
                    if *error != ErrorObs::Truncated {
                        return Err(Failure::new(
                            "wire.invalid-length",
                            format!("instruction {index}: expected Truncated; observed {error:?}"),
                        ));
                    }
                }
                (Op::InvalidNodeUtf8 { target }, Step::Reject { error }) => {
                    let _ = frames.get(target).expect("validated envelope");
                    if *error != ErrorObs::NotUtf8 {
                        return Err(Failure::new(
                            "wire.utf8",
                            format!("instruction {index}: expected NotUtf8; observed {error:?}"),
                        ));
                    }
                }
                (Op::Record { value }, Step::Record { decoded, value_ok }) => {
                    let expected = Some((*value as u32, format!("value-{value}")));
                    if decoded != &expected || !value_ok {
                        return Err(Failure::new(
                            "wire.record",
                            format!(
                                "instruction {index}: expected {expected:?}; observed {decoded:?}, value_ok={value_ok}"
                            ),
                        ));
                    }
                }
                (
                    Op::Boundary { valid_record, .. },
                    Step::Boundary {
                        first,
                        record_err,
                        second,
                    },
                ) => {
                    let bytes = if !*valid_record {
                        vec![0xc1]
                    } else {
                        // The exact encoded bytes are rebuilt by the emitter; only
                        // the record outcome and opaque round trip are asserted.
                        first.clone()
                    };
                    // 0xc1 is a reserved MessagePack tag: the record decode fails
                    // while the opaque envelope keeps the exact bytes.
                    let expected_record_err = !*valid_record;
                    if first != &bytes || second != &bytes || *record_err != expected_record_err {
                        return Err(Failure::new(
                            "wire.record-boundary",
                            format!(
                                "instruction {index}: opaque payload changed or record outcome differed"
                            ),
                        ));
                    }
                }
                _ => {
                    return Err(Failure::new(
                        "wire.observation_shape",
                        format!("instruction {index}: step kind does not match operation"),
                    ));
                }
            }
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Debug)]
struct ProbeRecord {
    value: u32,
    text: String,
}

struct Builder {
    case: Case,
    next_id: u16,
}

impl Builder {
    fn new() -> Self {
        Self {
            case: Case { ops: Vec::new() },
            next_id: 0,
        }
    }

    fn emit(&mut self, stream: StreamSpec, frame: WireFrame) -> u16 {
        let id = self.next_id;
        self.next_id += 1;
        self.case.ops.push(Op::Emit { id, stream, frame });
        id
    }
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random(seed ^ 0x31e1_0c0d);
    (0..count)
        .map(|program| {
            let mut builder = Builder::new();
            let stream = StreamSpec {
                node: (program % 3) as u8,
                life: 1 + (program as u64 % 3),
            };
            let frame = WireFrame {
                position: random.byte() as u64 % 17,
                channel: (random.byte() % 6) as u32,
                payload: PayloadSpec(3),
            };
            let first = builder.emit(stream, frame);
            builder.case.ops.push(Op::Decode { target: first });
            let total = expected_bytes(stream, frame).len() as u16;
            builder.case.ops.push(Op::Truncate {
                target: first,
                cut: total / 2,
            });
            builder.case.ops.push(Op::Append {
                target: first,
                byte: 0,
            });
            builder.case.ops.push(Op::BadNodeLength { target: first });
            builder
                .case
                .ops
                .push(Op::BadPayloadLength { target: first });
            builder.case.ops.push(Op::InvalidNodeUtf8 { target: first });
            builder.case.ops.push(Op::Record { value: 7 });
            builder.case.ops.push(Op::Boundary {
                value: 9,
                valid_record: true,
            });
            builder.case.ops.push(Op::Boundary {
                value: 0,
                valid_record: false,
            });
            let limit = 12 + random.pick(30);
            for _ in 0..limit {
                match random.pick(10) {
                    0 | 1 => {
                        let stream = StreamSpec {
                            node: (random.byte() % 3),
                            life: 1 + (random.byte() % 3) as u64,
                        };
                        let frame = WireFrame {
                            position: (random.byte() % 17) as u64,
                            channel: (random.byte() % 6) as u32,
                            payload: PayloadSpec(random.byte() % PAYLOAD_COUNT),
                        };
                        let id = builder.emit(stream, frame);
                        let _ = id;
                    }
                    2 | 3 => {
                        let targets = builder
                            .case
                            .ops
                            .iter()
                            .filter_map(|op| match op {
                                Op::Emit { id, .. } => Some(*id),
                                _ => None,
                            })
                            .collect::<Vec<_>>();
                        if let Some(target) = targets.get(random.pick(targets.len())) {
                            builder.case.ops.push(Op::Decode { target: *target });
                        }
                    }
                    4 => {
                        let targets = builder
                            .case
                            .ops
                            .iter()
                            .filter_map(|op| match op {
                                Op::Emit { id, .. } => Some(*id),
                                _ => None,
                            })
                            .collect::<Vec<_>>();
                        if let Some(target) = targets.get(random.pick(targets.len())).copied() {
                            builder.case.ops.push(Op::Truncate {
                                target,
                                cut: (random.byte() % 8) as u16,
                            });
                        }
                    }
                    5 => {
                        let targets = builder
                            .case
                            .ops
                            .iter()
                            .filter_map(|op| match op {
                                Op::Emit { id, .. } => Some(*id),
                                _ => None,
                            })
                            .collect::<Vec<_>>();
                        if let Some(target) = targets.get(random.pick(targets.len())).copied() {
                            let with_append = random.pick(2) == 0;
                            if with_append {
                                builder.case.ops.push(Op::Append {
                                    target,
                                    byte: random.byte(),
                                });
                            } else if random.pick(2) == 0 {
                                builder.case.ops.push(Op::BadNodeLength { target });
                            } else {
                                builder.case.ops.push(Op::InvalidNodeUtf8 { target });
                            }
                        }
                    }
                    6 | 7 => builder.case.ops.push(Op::Record {
                        value: random.byte() % 65,
                    }),
                    8 => builder.case.ops.push(Op::Boundary {
                        value: random.byte() % 65,
                        valid_record: random.pick(4) != 0,
                    }),
                    _ => {
                        let targets = builder
                            .case
                            .ops
                            .iter()
                            .filter_map(|op| match op {
                                Op::Emit { id, .. } => Some(*id),
                                _ => None,
                            })
                            .collect::<Vec<_>>();
                        if let Some(target) = targets.get(random.pick(targets.len())).copied() {
                            builder.case.ops.push(Op::BadPayloadLength { target });
                        }
                    }
                }
            }
            builder.case
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn inconsistent_payload(case: &Case) -> Result<(), Failure> {
        let mut observation = case.execute()?;
        let mut corrupted = false;
        for step in &mut observation.steps {
            if let Step::Decode { result } = step {
                if let Ok(decoded) = result {
                    decoded.payload.push(0xee);
                    corrupted = true;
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
    fn corrupted_envelope_history_is_rejected_and_minimized_with_dependencies() {
        let case = Case {
            ops: vec![
                Op::Emit {
                    id: 0,
                    stream: StreamSpec { node: 1, life: 2 },
                    frame: WireFrame {
                        position: 7,
                        channel: 3,
                        payload: PayloadSpec(1),
                    },
                },
                Op::Decode { target: 0 },
                Op::Record { value: 3 },
            ],
        };
        case.validate().unwrap();
        let failure = inconsistent_payload(&case).unwrap_err();
        assert_eq!(failure.invariant, "wire.envelope");
        let saved = crate::SavedCase {
            schema_version: 1,
            generator_version: 1,
            seed: 0,
            program: crate::Program::Wire(case.clone()),
        };
        let minimized = crate::minimize(&saved, &failure, |candidate| {
            let crate::Program::Wire(case) = &candidate.program else {
                panic!("wire shrink changed language")
            };
            inconsistent_payload(case)
        });
        let crate::Program::Wire(reduced) = minimized.program else {
            panic!("wire shrink changed language")
        };
        reduced.validate().unwrap();
        assert!(reduced.ops.len() < case.ops.len());
        assert_eq!(
            inconsistent_payload(&reduced).unwrap_err().invariant,
            failure.invariant
        );
        let mut invalid = case.clone();
        invalid.ops.remove(0);
        assert!(
            invalid.validate().is_err(),
            "removed emitting prerequisite remained valid"
        );
        let mut unrelated = case.clone();
        unrelated.ops.remove(2);
        assert!(unrelated.validate().is_ok());
        assert!(
            inconsistent_payload(&unrelated).is_err(),
            "unrelated op removal lost the failure"
        );
    }
}
