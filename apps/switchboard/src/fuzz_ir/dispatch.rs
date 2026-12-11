//! `dispatch`: real `Service::request` authorization and response sequencing
//! for shell, telemetry, copy, and describe frames, driven by live ACL
//! mutations. The oracle is an independent capability model; the SUT is the
//! production request path.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;

use switchboard::access::{Access, Capability};

use super::Failure;
use super::session::{caller, fixture_service};
use super::support::{Directory, Random};
use crate::protocol::{Frame, read_frame, write_frame};
use crate::remote_shell::Service;

const MAX_OPS: usize = 128;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub seed: u64,
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    Grant { caps: u8 },
    Revoke { caps: u8 },
    Drop,
    Exchange { frame: Kind },
    Inspect,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Describe,
    Ping,
    SessionPing,
    Echo,
    Sample,
    CopyPut,
    Open,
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

impl Kind {
    async fn encode(self, target: &str) -> Vec<u8> {
        let mut bytes = Vec::new();
        match self {
            Self::Describe => write_frame(&mut bytes, &Frame::Describe)
                .await
                .expect("encode describe"),
            Self::Ping => write_frame(&mut bytes, &Frame::Ping)
                .await
                .expect("encode ping"),
            Self::SessionPing => {
                write_frame(&mut bytes, &Frame::SessionId(1))
                    .await
                    .expect("encode session id");
                write_frame(&mut bytes, &Frame::Ping)
                    .await
                    .expect("encode ping");
            }
            Self::Echo => write_frame(&mut bytes, &Frame::Echo(7))
                .await
                .expect("encode echo"),
            Self::Sample => {
                write_frame(
                    &mut bytes,
                    &Frame::Sample {
                        kind: 0,
                        bytes: 0,
                        duration_ms: 1_000,
                    },
                )
                .await
                .expect("encode sample");
            }
            Self::CopyPut => {
                write_frame(
                    &mut bytes,
                    &Frame::CopyPut {
                        target: target.to_owned(),
                        path: "destination".to_owned(),
                        name: "destination".to_owned(),
                        bytes: 1,
                    },
                )
                .await
                .expect("encode copy put");
            }
            Self::Open => {
                write_frame(
                    &mut bytes,
                    &Frame::Exec {
                        target: target.to_owned(),
                        program: "/bin/true".to_owned(),
                        args: Vec::new(),
                    },
                )
                .await
                .expect("encode exec");
            }
        }
        bytes
    }

    fn name(self) -> &'static str {
        match self {
            Self::Describe => "describe",
            Self::Ping => "ping",
            Self::SessionPing => "session-ping",
            Self::Echo => "echo",
            Self::Sample => "sample",
            Self::CopyPut => "copy-put",
            Self::Open => "open",
        }
    }
}

fn model_caps(mask: u8) -> BTreeSet<Capability> {
    caps(mask)
}

fn frame_name(frame: &Frame) -> &'static str {
    match frame {
        Frame::Name(_) => "name",
        Frame::SessionId(_) => "session-id",
        Frame::EchoReply(_) => "echo-reply",
        Frame::Ready => "ready",
        Frame::Stdout(_) => "stdout",
        Frame::Stderr(_) => "stderr",
        Frame::Exit(_) => "exit",
        Frame::Error(_) => "error",
        Frame::SampleDone(_) => "sample-done",
        _ => "other",
    }
}

pub fn seeds() -> Vec<Case> {
    let all = [
        Kind::Describe,
        Kind::Ping,
        Kind::SessionPing,
        Kind::Echo,
        Kind::Sample,
        Kind::CopyPut,
        Kind::Open,
    ];
    vec![
        Case {
            seed: 0,
            // Denied first, then every capability, then revoked.
            ops: all
                .iter()
                .map(|frame| Op::Exchange { frame: *frame })
                .chain([Op::Grant { caps: 15 }])
                .chain(all.iter().map(|frame| Op::Exchange { frame: *frame }))
                .chain([
                    Op::Revoke { caps: 1 },
                    Op::Exchange {
                        frame: Kind::SessionPing,
                    },
                    Op::Revoke { caps: 4 },
                    Op::Exchange { frame: Kind::Echo },
                    Op::Drop,
                    Op::Exchange {
                        frame: Kind::SessionPing,
                    },
                ])
                .collect(),
        },
        Case {
            seed: 1,
            ops: vec![
                Op::Grant { caps: 1 },
                Op::Exchange {
                    frame: Kind::SessionPing,
                },
                Op::Exchange { frame: Kind::Open },
                Op::Inspect,
            ],
        },
        Case {
            seed: 2,
            ops: vec![
                Op::Grant { caps: 4 },
                Op::Exchange { frame: Kind::Echo },
                Op::Exchange {
                    frame: Kind::Sample,
                },
                Op::Inspect,
            ],
        },
        Case {
            seed: 3,
            ops: vec![
                Op::Grant { caps: 2 },
                Op::Exchange {
                    frame: Kind::CopyPut,
                },
                Op::Revoke { caps: 255 },
                Op::Exchange {
                    frame: Kind::CopyPut,
                },
                Op::Inspect,
            ],
        },
    ]
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random((seed ^ 0x6469_7370_6174) | 1);
    (0..count)
        .map(|index| {
            let mut ops = Vec::new();
            for _ in 0..(4 + index % 6) {
                ops.push(match random.below(6) {
                    0 => Op::Grant {
                        caps: random.below(16) as u8,
                    },
                    1 => Op::Revoke {
                        caps: if random.below(4) == 0 {
                            255
                        } else {
                            random.below(16) as u8
                        },
                    },
                    2 => Op::Drop,
                    3 => Op::Exchange {
                        frame: Kind::Describe,
                    },
                    4 => Op::Exchange {
                        frame: match random.below(7) {
                            0 => Kind::Describe,
                            1 => Kind::Ping,
                            2 => Kind::SessionPing,
                            3 => Kind::Echo,
                            4 => Kind::Sample,
                            5 => Kind::CopyPut,
                            _ => Kind::Open,
                        },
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
            return Err("dispatch operation count out of bounds".into());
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

struct Model {
    caps: BTreeSet<Capability>,
    blocked: bool,
}

impl Model {
    fn allows(&self, cap: Capability) -> bool {
        !self.blocked && self.caps.contains(&cap)
    }

    fn expected(&self, frame: Kind) -> Expected {
        match frame {
            Kind::Describe => Expected {
                ok: true,
                frames: vec!["name"],
                prefix: false,
            },
            Kind::Ping => Expected::default(),
            Kind::SessionPing if self.allows(Capability::Shell) => Expected {
                ok: false,
                frames: vec!["session-id"],
                prefix: false,
            },
            Kind::SessionPing => Expected {
                ok: true,
                ..Expected::default()
            },
            Kind::Echo if self.allows(Capability::Telemetry) => Expected {
                ok: true,
                frames: vec!["echo-reply"],
                prefix: false,
            },
            Kind::Echo => Expected {
                ok: true,
                ..Expected::default()
            },
            Kind::Sample if self.allows(Capability::Telemetry) => Expected {
                ok: false,
                frames: vec!["ready"],
                prefix: false,
            },
            Kind::Sample => Expected {
                ok: true,
                ..Expected::default()
            },
            Kind::CopyPut if self.allows(Capability::Copy) => {
                // Allowed copy frames leave the test-only request path through
                // its shell/exec guard because the production copy arm is
                // compiled out of unit builds.
                Expected::default()
            }
            Kind::CopyPut => Expected {
                ok: true,
                ..Expected::default()
            },
            Kind::Open if self.allows(Capability::Shell) => Expected {
                ok: true,
                frames: vec!["ready"],
                prefix: true,
            },
            Kind::Open => Expected {
                ok: true,
                ..Expected::default()
            },
        }
    }
}

#[derive(Default)]
struct Expected {
    ok: bool,
    frames: Vec<&'static str>,
    prefix: bool,
}

async fn exchange(
    service: &Service,
    target: &str,
    kind: Kind,
) -> Result<(bool, Vec<String>), Failure> {
    let bytes = kind.encode(target).await;
    let (mut recv, mut send) = tokio::io::duplex(4096);
    send.write_all(&bytes)
        .await
        .expect("queue dispatch request bytes");
    let mut output = Vec::new();
    let result = service.request(&mut recv, &mut output, 0, &caller()).await;
    drop(send);
    let mut frames = Vec::new();
    let mut cursor = output.as_slice();
    while !cursor.is_empty() {
        match read_frame(&mut cursor).await {
            Ok(Some(frame)) => frames.push(frame_name(&frame).to_owned()),
            Ok(None) => break,
            Err(error) => {
                frames.push(format!("undecodable:{error}"));
                break;
            }
        }
    }
    Ok((result.is_ok(), frames))
}

async fn apply(service: &Service, model: &mut Model, op: &Op) -> Result<String, Failure> {
    match op {
        Op::Grant { caps: mask } => {
            service
                .access
                .grant(caller(), Some(caps(*mask)), None)
                .map_err(|error| {
                    Failure::new("switchboard.dispatch", format!("grant: {error:#}"))
                })?;
            model.caps = model_caps(*mask);
            model.blocked = false;
            Ok(format!("grant:{mask}"))
        }
        Op::Revoke { caps: mask } => {
            let which = (*mask != 255).then(|| caps(*mask));
            service
                .access
                .revoke(caller(), which.clone())
                .map_err(|error| {
                    Failure::new("switchboard.dispatch", format!("revoke: {error:#}"))
                })?;
            match which {
                Some(which) => model.caps.retain(|cap| !which.contains(cap)),
                None => model.caps.clear(),
            }
            Ok(format!("revoke:{mask}"))
        }
        Op::Drop => {
            service.access.drop_peer(caller()).map_err(|error| {
                Failure::new("switchboard.dispatch", format!("drop: {error:#}"))
            })?;
            model.caps.clear();
            model.blocked = true;
            Ok("drop".into())
        }
        Op::Exchange { frame } => {
            let target = service.driver.listen_addr();
            let expected = model.expected(*frame);
            let (ok, frames) = exchange(service, &target, *frame).await?;
            let actual: Vec<&str> = frames.iter().map(String::as_str).collect();
            let frames_match = if expected.prefix {
                actual.starts_with(&expected.frames)
            } else {
                actual == expected.frames
            };
            if ok != expected.ok || !frames_match {
                return Err(Failure::new(
                    "switchboard.dispatch",
                    format!(
                        "{}: expected ok={} frames={:?}, observed ok={ok} frames={frames:?}",
                        frame.name(),
                        expected.ok,
                        expected.frames
                    ),
                ));
            }
            Ok(format!("{}:ok={ok}:{frames:?}", frame.name()))
        }
        Op::Inspect => Ok(format!(
            "model:{}:{}",
            model
                .caps
                .iter()
                .map(|cap| *cap as u8)
                .collect::<Vec<_>>()
                .len(),
            model.blocked
        )),
    }
}

type DispatchSink = Arc<Mutex<Option<Result<Vec<String>, Failure>>>>;

pub fn run(case: &Case) -> Result<Vec<String>, Failure> {
    case.validate()
        .map_err(|detail| Failure::new("invalid_case", detail))?;
    let (engine, tasks, _runtime) = super::support::test_engine(2)
        .map_err(|error| Failure::new("switchboard.startup", error))?;
    let directory = Directory::new("dispatch");
    let service = fixture_service(&engine, tasks.clone(), |node| {
        Access::load(directory.path(), node, BTreeSet::new()).expect("load dispatch ACL")
    })?;
    let owned = case.clone();
    let result: DispatchSink = Arc::new(Mutex::new(None));
    let sink = Arc::clone(&result);
    let service_for_run = Arc::clone(&service);
    crate::test_support::run(tasks, async move {
        let mut model = Model {
            caps: BTreeSet::new(),
            blocked: false,
        };
        let mut observations = Vec::new();
        let mut failure = None;
        for op in &owned.ops {
            match apply(&service_for_run, &mut model, op).await {
                Ok(observation) => observations.push(observation),
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        if let Some(error) = failure {
            *sink.lock().unwrap() = Some(Err(error));
        } else {
            *sink.lock().unwrap() = Some(Ok(observations));
        }
        service_for_run.driver.close().await;
    });
    drop(engine);
    result
        .lock()
        .unwrap()
        .take()
        .expect("dispatch observation slot")
}
