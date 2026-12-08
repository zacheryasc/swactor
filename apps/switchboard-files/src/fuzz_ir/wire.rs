//! `wire`: real record framing and body transfer over in-memory streams.

use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::io::{AsyncRead, ReadBuf};

use super::{Failure, support::Random};
use crate::{
    Config, FileInfo, Listing, Operation, Request, Response, file_engine, read_record,
    receive_body, run_file_task, send_body, write_record,
};

// Deliberately independent of the production encoder and decoder.
const HEADER: usize = 4;
const MODEL_MAX_RECORD: usize = 128 * 1024;
const MODEL_MARKER: u8 = 0xA5;
const MAX_OPS: usize = 48;
const MAX_BYTES: usize = 4096;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Op {
    Record {
        target: Target,
        fault: Fault,
        split: u8,
    },
    Send {
        size: u16,
        source: Vec<u8>,
        split: u8,
    },
    Receive {
        size: u16,
        wire: Vec<u8>,
        split: u8,
    },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Target {
    Request,
    Response,
    Config,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Fault {
    None,
    TruncatedHeader,
    TruncatedBody,
    Oversized,
    Malformed,
    Empty,
    UnknownField,
    MissingField,
    WrongType,
}

#[derive(Debug, Serialize)]
pub struct Observation {
    pub steps: Vec<StepObs>,
}

#[derive(Debug, Serialize)]
pub struct StepObs {
    pub outcome: Outcome,
}

#[derive(Debug, Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Outcome {
    Record { parsed: Result<Value, String> },
    Send { output: Vec<u8>, failed: bool },
    Receive { output: Vec<u8>, failed: bool },
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.is_empty() || self.ops.len() > MAX_OPS {
            return Err(format!("wire ops must be 1..={MAX_OPS}"));
        }
        for op in &self.ops {
            match op {
                Op::Record { split, .. } => {
                    if !(1..=64).contains(split) {
                        return Err("wire split must be 1..=64".to_owned());
                    }
                }
                Op::Send {
                    size,
                    source,
                    split,
                }
                | Op::Receive {
                    size,
                    wire: source,
                    split,
                } => {
                    if *size as usize > MAX_BYTES || source.len() > MAX_BYTES {
                        return Err("wire bytes exceed 4096".to_owned());
                    }
                    if !(1..=64).contains(split) {
                        return Err("wire split must be 1..=64".to_owned());
                    }
                }
            }
        }
        Ok(())
    }

    pub fn execute(&self) -> Result<Observation, Failure> {
        let engine = file_engine().map_err(|error| {
            Failure::fixture("wire.fixture", format!("create engine: {error:#}"))
        })?;
        let clock = engine.handle();
        let ops = self.ops.clone();
        let steps = run_file_task(&super::support::tasks(&engine), async move {
            let mut steps = Vec::with_capacity(ops.len());
            for op in &ops {
                steps.push(step(&clock, op).await);
            }
            Ok(steps)
        })
        .map_err(|error| Failure::fixture("wire.fixture", format!("run wire: {error:#}")))?;
        Ok(Observation { steps })
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        if observation.steps.len() != self.ops.len() {
            return Err(Failure::model(
                "wire.steps",
                format!(
                    "observed {} steps for {} operations",
                    observation.steps.len(),
                    self.ops.len()
                ),
            ));
        }
        for (index, (op, step)) in self.ops.iter().zip(&observation.steps).enumerate() {
            if let Err(detail) = check_step(op, &step.outcome) {
                return Err(Failure::model(
                    "wire.transition",
                    format!("step {index} {op:?}: {detail}"),
                ));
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

async fn step(clock: &swactor_engine::EngineHandle, op: &Op) -> StepObs {
    let outcome = match op {
        Op::Record {
            target,
            fault,
            split,
        } => Outcome::Record {
            parsed: record(clock, *target, *fault, *split).await,
        },
        Op::Send {
            size,
            source,
            split,
        } => {
            let mut source = Chunked {
                bytes: source.clone(),
                chunk: usize::from(*split),
            };
            let mut output = Vec::new();
            let failed = send_body(clock, &mut source, &mut output, u64::from(*size), |_, _| {})
                .await
                .is_err();
            Outcome::Send { output, failed }
        }
        Op::Receive { size, wire, split } => {
            let mut wire = Chunked {
                bytes: wire.clone(),
                chunk: usize::from(*split),
            };
            let mut output = Vec::new();
            let failed = receive_body(clock, &mut wire, &mut output, u64::from(*size), |_, _| {})
                .await
                .is_err();
            Outcome::Receive { output, failed }
        }
    };
    StepObs { outcome }
}

async fn record(
    clock: &swactor_engine::EngineHandle,
    target: Target,
    fault: Fault,
    split: u8,
) -> Result<Value, String> {
    let (canonical, encoded) = canonical(clock, target).await;
    let bytes = match fault {
        Fault::None => encoded,
        Fault::TruncatedHeader => encoded[..2].to_vec(),
        Fault::TruncatedBody => encoded[..encoded.len() - 1].to_vec(),
        Fault::Oversized => {
            let mut bytes = ((MODEL_MAX_RECORD + 1) as u32).to_be_bytes().to_vec();
            bytes.extend_from_slice(b"{}");
            bytes
        }
        Fault::Malformed => record_bytes(b"{"),
        Fault::Empty => record_bytes(b""),
        Fault::UnknownField => {
            let mut value: Value = serde_json::from_slice(&encoded[HEADER..]).expect("valid json");
            value
                .as_object_mut()
                .expect("object")
                .insert("extra".to_owned(), Value::Bool(true));
            record_value(&value)
        }
        Fault::MissingField => {
            let mut value: Value = serde_json::from_slice(&encoded[HEADER..]).expect("valid json");
            let object = value.as_object_mut().expect("object");
            let field = match target {
                Target::Request => "operation".to_owned(),
                Target::Response => object.keys().next().expect("response tag").clone(),
                Target::Config => "host".to_owned(),
            };
            object.remove(&field);
            record_value(&value)
        }
        Fault::WrongType => {
            let mut value: Value = serde_json::from_slice(&encoded[HEADER..]).expect("valid json");
            let object = value.as_object_mut().expect("object");
            let field = match target {
                Target::Request => "grant".to_owned(),
                Target::Response => object.keys().next().expect("response tag").clone(),
                Target::Config => "host".to_owned(),
            };
            object.insert(field, Value::from(5));
            record_value(&value)
        }
    };
    let mut reader = Chunked {
        bytes,
        chunk: usize::from(split),
    };
    let decoded = match target {
        Target::Request => decode::<Request>(clock, &mut reader).await,
        Target::Response => decode::<Response>(clock, &mut reader).await,
        Target::Config => decode::<Config>(clock, &mut reader).await,
    };
    if matches!(fault, Fault::None | Fault::UnknownField) {
        let expected = canonical.clone();
        if let Ok(parsed) = &decoded
            && parsed != &expected
        {
            return Err(format!(
                "parsed value {parsed:?} differs from canonical {expected:?}"
            ));
        }
    }
    decoded
}

async fn canonical(clock: &swactor_engine::EngineHandle, target: Target) -> (Value, Vec<u8>) {
    let mut encoded = Vec::new();
    let value = match target {
        Target::Request => {
            let value = Request {
                grant: Some("11".repeat(32)),
                operation: Operation::List,
            };
            write_record(clock, &mut encoded, &value)
                .await
                .expect("encode request");
            serde_json::to_value(value).expect("json")
        }
        Target::Response => {
            let value = Response::Files {
                listing: Listing {
                    files: vec![FileInfo {
                        name: "file.txt".to_owned(),
                        size: 7,
                    }],
                    more: false,
                },
            };
            write_record(clock, &mut encoded, &value)
                .await
                .expect("encode response");
            serde_json::to_value(value).expect("json")
        }
        Target::Config => {
            let value = Config {
                host: iroh::SecretKey::from_bytes(&[7; 32]).public(),
                relay: "https://relay.example/".parse().expect("relay"),
                grant: "22".repeat(32),
            };
            write_record(clock, &mut encoded, &value)
                .await
                .expect("encode config");
            serde_json::to_value(value).expect("json")
        }
    };
    (value, encoded)
}

fn record_value(value: &Value) -> Vec<u8> {
    record_bytes(&serde_json::to_vec(value).expect("json"))
}

fn record_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut encoded = (bytes.len() as u32).to_be_bytes().to_vec();
    encoded.extend_from_slice(bytes);
    encoded
}

async fn decode<T: DeserializeOwned + Serialize>(
    clock: &swactor_engine::EngineHandle,
    reader: &mut (impl AsyncRead + Unpin),
) -> Result<Value, String> {
    match read_record::<T>(clock, reader).await {
        Ok(value) => Ok(serde_json::to_value(value).expect("json")),
        Err(error) => Err(error.to_string()),
    }
}

fn check_step(op: &Op, outcome: &Outcome) -> Result<(), String> {
    match (op, outcome) {
        (Op::Record { target, fault, .. }, Outcome::Record { parsed }) => {
            let expected_ok = matches!(fault, Fault::None | Fault::UnknownField)
                && !(matches!(fault, Fault::UnknownField) && matches!(target, Target::Config));
            match (expected_ok, parsed) {
                (true, Ok(_)) => Ok(()),
                (false, Err(_)) => Ok(()),
                (expected, observed) => Err(format!(
                    "expected success={expected}, observed {observed:?}"
                )),
            }
        }
        (Op::Send { size, source, .. }, Outcome::Send { output, failed }) => {
            let size = usize::from(*size);
            let expected_failed = source.len() != size;
            if *failed != expected_failed {
                return Err(format!(
                    "send expected failed={expected_failed}, observed failed={failed}"
                ));
            }
            let copied = source.len().min(size);
            let mut expected = source[..copied].to_vec();
            if !expected_failed {
                expected.push(MODEL_MARKER);
            }
            if output != &expected {
                return Err(format!("send wrote {output:?}, expected {expected:?}"));
            }
            Ok(())
        }
        (Op::Receive { size, wire, .. }, Outcome::Receive { output, failed }) => {
            let size = usize::from(*size);
            let expected_failed = wire.len() < size
                || wire.len() == size
                || wire[size] != MODEL_MARKER
                || wire.len() > size + 1;
            if *failed != expected_failed {
                return Err(format!(
                    "receive expected failed={expected_failed}, observed failed={failed}"
                ));
            }
            let copied = wire.len().min(size);
            if output != &wire[..copied] {
                return Err(format!(
                    "receive wrote {output:?}, expected {:?}",
                    &wire[..copied]
                ));
            }
            Ok(())
        }
        _ => Err("observation kind does not match operation".to_owned()),
    }
}

struct Chunked {
    bytes: Vec<u8>,
    chunk: usize,
}

impl AsyncRead for Chunked {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.bytes.is_empty() {
            return Poll::Ready(Ok(()));
        }
        let count = self.chunk.min(buf.remaining()).min(self.bytes.len());
        buf.put_slice(&self.bytes[..count]);
        self.bytes.drain(..count);
        Poll::Ready(Ok(()))
    }
}

pub fn seeds() -> Vec<Case> {
    let mut ops = Vec::new();
    for target in [Target::Request, Target::Response, Target::Config] {
        ops.push(Op::Record {
            target,
            fault: Fault::None,
            split: 1,
        });
    }
    for fault in [
        Fault::TruncatedHeader,
        Fault::TruncatedBody,
        Fault::Oversized,
        Fault::Malformed,
        Fault::Empty,
        Fault::UnknownField,
        Fault::MissingField,
        Fault::WrongType,
    ] {
        ops.push(Op::Record {
            target: Target::Request,
            fault,
            split: 3,
        });
    }
    ops.extend([
        Op::Send {
            size: 5,
            source: b"hello".to_vec(),
            split: 2,
        },
        Op::Send {
            size: 5,
            source: b"hi".to_vec(),
            split: 1,
        },
        Op::Send {
            size: 2,
            source: b"hello".to_vec(),
            split: 1,
        },
        Op::Send {
            size: 0,
            source: Vec::new(),
            split: 1,
        },
        Op::Receive {
            size: 5,
            wire: b"hello\xa5".to_vec(),
            split: 2,
        },
        Op::Receive {
            size: 5,
            wire: b"hello".to_vec(),
            split: 3,
        },
        Op::Receive {
            size: 5,
            wire: b"hello\xa5\x00".to_vec(),
            split: 4,
        },
        Op::Receive {
            size: 5,
            wire: b"hel".to_vec(),
            split: 1,
        },
        Op::Receive {
            size: 0,
            wire: b"\xa5".to_vec(),
            split: 1,
        },
    ]);
    vec![
        Case { ops },
        Case {
            ops: vec![Op::Record {
                target: Target::Config,
                fault: Fault::UnknownField,
                split: 2,
            }],
        },
        Case {
            ops: vec![
                Op::Record {
                    target: Target::Response,
                    fault: Fault::MissingField,
                    split: 1,
                },
                Op::Record {
                    target: Target::Response,
                    fault: Fault::WrongType,
                    split: 2,
                },
                Op::Record {
                    target: Target::Config,
                    fault: Fault::TruncatedBody,
                    split: 3,
                },
                Op::Record {
                    target: Target::Config,
                    fault: Fault::Oversized,
                    split: 4,
                },
            ],
        },
    ]
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random::new(seed);
    (0..count)
        .map(|_| {
            let length = 4 + random.below(20) as usize;
            let ops = (0..length)
                .map(|_| match random.below(3) {
                    0 => Op::Record {
                        target: match random.below(3) {
                            0 => Target::Request,
                            1 => Target::Response,
                            _ => Target::Config,
                        },
                        fault: match random.below(10) {
                            0 => Fault::None,
                            1 => Fault::TruncatedHeader,
                            2 => Fault::TruncatedBody,
                            3 => Fault::Oversized,
                            4 => Fault::Malformed,
                            5 => Fault::Empty,
                            6 => Fault::UnknownField,
                            7 => Fault::MissingField,
                            8 => Fault::WrongType,
                            _ => Fault::None,
                        },
                        split: 1 + random.below(8) as u8,
                    },
                    1 => {
                        let size = random.below(16) as u16;
                        Op::Send {
                            size,
                            source: random.bytes(16),
                            split: 1 + random.below(8) as u8,
                        }
                    }
                    _ => {
                        let size = random.below(16) as u16;
                        let mut wire = random.bytes(16);
                        if random.bool() {
                            wire.push(MODEL_MARKER);
                        }
                        if random.bool() {
                            wire.push(0);
                        }
                        Op::Receive {
                            size,
                            wire,
                            split: 1 + random.below(8) as u8,
                        }
                    }
                })
                .collect();
            Case { ops }
        })
        .collect()
}

pub(super) fn corrupt(_case: &Case, observation: &mut Observation) {
    if let Some(step) = observation.steps.first_mut() {
        step.outcome = Outcome::Record {
            parsed: Err("corrupted".to_owned()),
        };
    }
}

#[test]
fn seeds_traverse_wire_outcomes() {
    super::support::install_mint(|engine| engine.task_spawner());
    let mut record = [false; 2];
    let mut send = [false; 2];
    let mut receive = [false; 2];
    for case in seeds() {
        let observation = case.execute().expect("wire seed executes");
        for step in observation.steps {
            match step.outcome {
                Outcome::Record { parsed } => record[usize::from(parsed.is_ok())] = true,
                Outcome::Send { failed, .. } => send[usize::from(failed)] = true,
                Outcome::Receive { failed, .. } => receive[usize::from(failed)] = true,
            }
        }
    }
    assert!(
        record.into_iter().all(|seen| seen),
        "record success and failure are exercised"
    );
    assert!(
        send.into_iter().all(|seen| seen),
        "send success and failure are exercised"
    );
    assert!(
        receive.into_iter().all(|seen| seen),
        "receive success and failure are exercised"
    );
}
