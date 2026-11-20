//! Codec-boundary programs for distribution messages. The fixture authors the
//! expected field values; production codecs are only the SUT. Malformed bytes
//! are materialized in the case, so replay never reinterprets a newer codec.

use crate::Failure;
use distribution::messages::actor_codec_registry;
use distribution::messages::{
    Ack, IndirectAck, JoinRequest, JoinResponse, MembershipGossip, MembershipPeer, MetadataGossip,
    Ping, PingReq, RegistryGossip, distribution_codec_registry,
};
use distribution::swim::actor::SwimIn;
use distribution::types::{MemberState, NodeId, NodeRecord};
use serde::{Deserialize, Serialize};
use std::any::TypeId;
use swactor_transport::NetworkMessage;

const MAX_OPS: usize = 128;
const MAX_BYTES: usize = 4096;

fn node(seed: u8) -> NodeId {
    NodeId([seed; 32])
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessageSpec {
    Ping {
        from: u8,
        sequence: u64,
        piggyback: Vec<u8>,
    },
    Ack {
        from: u8,
        sequence: u64,
        piggyback: Vec<u8>,
    },
    PingReq {
        from: u8,
        target: u8,
        sequence: u64,
        piggyback: Vec<u8>,
    },
    IndirectAck {
        target: u8,
        sequence: u64,
        piggyback: Vec<u8>,
    },
    JoinRequest {
        from: u8,
    },
    JoinResponse {
        members: Vec<(u8, bool, u64)>,
    },
    MembershipGossip {
        from: u8,
        peers: Vec<u8>,
        leaving: bool,
    },
    RegistryGossipEmpty,
    MetadataGossipEmpty,
}

impl MessageSpec {
    fn tag(&self) -> &'static str {
        match self {
            Self::Ping { .. } => Ping::type_tag(),
            Self::Ack { .. } => Ack::type_tag(),
            Self::PingReq { .. } => PingReq::type_tag(),
            Self::IndirectAck { .. } => IndirectAck::type_tag(),
            Self::JoinRequest { .. } => JoinRequest::type_tag(),
            Self::JoinResponse { .. } => JoinResponse::type_tag(),
            Self::MembershipGossip { .. } => MembershipGossip::type_tag(),
            Self::RegistryGossipEmpty => RegistryGossip::type_tag(),
            Self::MetadataGossipEmpty => MetadataGossip::type_tag(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Expected {
    Message(MessageSpec),
    Rejected,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Encode {
        message: MessageSpec,
    },
    Decode {
        tag: String,
        bytes: Vec<u8>,
        expected: Expected,
    },
    ActorLocal,
    ActorRoundTrip {
        message: MessageSpec,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Step {
    Encode {
        tag: String,
        decoded: Option<MessageSpec>,
    },
    Decode {
        result: Option<MessageSpec>,
    },
    ActorLocal {
        rejected: bool,
    },
    ActorRoundTrip {
        decoded: Option<MessageSpec>,
    },
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Observation {
    pub steps: Vec<Step>,
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.len() > MAX_OPS {
            return Err(format!("at most {MAX_OPS} wire instructions"));
        }
        for (index, op) in self.ops.iter().enumerate() {
            match op {
                Op::Encode { message } | Op::ActorRoundTrip { message } => {
                    validate_message(message)
                        .map_err(|error| format!("instruction {index}: {error}"))?;
                }
                Op::Decode { tag, bytes, .. } => {
                    if tag.len() > 256 || bytes.len() > MAX_BYTES {
                        return Err(format!("instruction {index}: wire input exceeds bound"));
                    }
                }
                Op::ActorLocal => {}
            }
        }
        Ok(())
    }

    pub fn execute(&self) -> Result<Observation, Failure> {
        self.validate()
            .map_err(|error| Failure::new("wire.invalid_case", error))?;
        let registry = distribution_codec_registry();
        let actors = actor_codec_registry();
        let mut observation = Observation::default();
        for (index, op) in self.ops.iter().enumerate() {
            let step = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match op {
                Op::Encode { message } => {
                    let (tag, bytes) = encode(&registry, message)
                        .map_err(|error| Failure::new("distribution.wire", format!("instruction {index}: {error}")))?;
                    if tag != message.tag() {
                        return Err(Failure::new(
                            "distribution.wire",
                            format!("instruction {index}: encoded tag {tag:?}, expected {:?}", message.tag()),
                        ));
                    }
                    let decoded = decode(&registry, &tag, &bytes)
                        .map_err(|error| Failure::new("distribution.wire", format!("instruction {index}: {error}")))?;
                    if decoded != *message {
                        return Err(Failure::new(
                            "distribution.wire",
                            format!("instruction {index}: round trip {decoded:?} != {message:?}"),
                        ));
                    }
                    Ok(Step::Encode { tag, decoded: Some(decoded) })
                }
                Op::Decode { tag, bytes, expected } => {
                    let result = decode(&registry, tag, bytes);
                    match (expected, &result) {
                        (Expected::Message(expected), Ok(actual)) if expected == actual => {
                            Ok(Step::Decode { result: Some(actual.clone()) })
                        }
                        (Expected::Message(expected), Ok(actual)) => Err(Failure::new(
                            "distribution.wire",
                            format!("instruction {index}: decoded {actual:?}, expected {expected:?}"),
                        )),
                        (Expected::Message(expected), Err(error)) => Err(Failure::new(
                            "distribution.wire",
                            format!("instruction {index}: expected {expected:?}, rejected: {error}"),
                        )),
                        (Expected::Rejected, Ok(actual)) => Err(Failure::new(
                            "distribution.wire",
                            format!("instruction {index}: fabricated event {actual:?} from invalid bytes"),
                        )),
                        (Expected::Rejected, Err(_)) => Ok(Step::Decode { result: None }),
                    }
                }
                Op::ActorLocal => {
                    // Local control variants must never cross the actor wire.
                    for local in [SwimIn::Leave, SwimIn::Join { seeds: Vec::new() }] {
                        if actors.encode(TypeId::of::<SwimIn>(), Box::new(local)).is_ok() {
                            return Err(Failure::new(
                                "distribution.wire",
                                format!("instruction {index}: local-only actor input encoded"),
                            ));
                        }
                    }
                    Ok(Step::ActorLocal { rejected: true })
                }
                Op::ActorRoundTrip { message } => {
                    let (tag, bytes) = encode(&registry, message)
                        .map_err(|error| Failure::new("distribution.wire", format!("instruction {index}: {error}")))?;
                    let any = actors.decode(&tag, &bytes)
                        .map_err(|error| Failure::new("distribution.wire", format!("instruction {index}: {error}")))?;
                    let swim = any
                        .downcast::<SwimIn>()
                        .map_err(|_| Failure::new("distribution.wire", format!("instruction {index}: actor ingress type"))) ?;
                    let actual = swim_to_spec(&swim)
                        .ok_or_else(|| Failure::new("distribution.wire", format!("instruction {index}: unexpected actor variant")))?;
                    if actual != *message {
                        return Err(Failure::new(
                            "distribution.wire",
                            format!("instruction {index}: actor ingress {actual:?} != {message:?}"),
                        ));
                    }
                    Ok(Step::ActorRoundTrip { decoded: Some(actual) })
                }
            }))
            .map_err(|payload| {
                let message = payload
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| payload.downcast_ref::<&str>().copied())
                    .unwrap_or("non-string wire panic");
                Failure::new("wire.panic", message)
            })?;
            observation.steps.push(step?);
        }
        Ok(observation)
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        self.validate()
            .map_err(|error| Failure::new("wire.invalid_case", error))?;
        if observation.steps.len() != self.ops.len() {
            return Err(Failure::new(
                "distribution.wire",
                "observation does not cover every instruction",
            ));
        }
        let registry = distribution_codec_registry();
        for (index, op) in self.ops.iter().enumerate() {
            let expected = match op {
                Op::Encode { message } => {
                    let (tag, _) = encode(&registry, message).map_err(|error| {
                        Failure::new("distribution.wire", format!("instruction {index}: {error}"))
                    })?;
                    Step::Encode {
                        tag,
                        decoded: Some(message.clone()),
                    }
                }
                Op::Decode { expected, .. } => match expected {
                    Expected::Message(message) => Step::Decode {
                        result: Some(message.clone()),
                    },
                    Expected::Rejected => Step::Decode { result: None },
                },
                Op::ActorLocal => Step::ActorLocal { rejected: true },
                Op::ActorRoundTrip { message } => Step::ActorRoundTrip {
                    decoded: Some(message.clone()),
                },
            };
            if observation.steps[index] != expected {
                return Err(Failure::new(
                    "distribution.wire",
                    format!(
                        "instruction {index}: recorded {:?}, expected {expected:?}",
                        observation.steps[index]
                    ),
                ));
            }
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

fn validate_message(message: &MessageSpec) -> Result<(), String> {
    let check_peer = |value: u8| {
        if value < 4 {
            Ok(())
        } else {
            Err("peer outside wire fixture".to_string())
        }
    };
    match message {
        MessageSpec::Ping {
            from, piggyback, ..
        }
        | MessageSpec::Ack {
            from, piggyback, ..
        } => {
            check_peer(*from)?;
            if piggyback.len() > 256 {
                return Err("piggyback exceeds bound".into());
            }
        }
        MessageSpec::PingReq {
            from,
            target,
            piggyback,
            ..
        } => {
            check_peer(*from)?;
            check_peer(*target)?;
            if piggyback.len() > 256 {
                return Err("piggyback exceeds bound".into());
            }
        }
        MessageSpec::IndirectAck {
            target, piggyback, ..
        } => {
            check_peer(*target)?;
            if piggyback.len() > 256 {
                return Err("piggyback exceeds bound".into());
            }
        }
        MessageSpec::JoinRequest { from } => check_peer(*from)?,
        MessageSpec::JoinResponse { members } => {
            if members.len() > 8 {
                return Err("join response members exceed bound".into());
            }
            for (peer_id, _, incarnation) in members {
                check_peer(*peer_id)?;
                if *incarnation > 1024 {
                    return Err("incarnation exceeds bound".into());
                }
            }
        }
        MessageSpec::MembershipGossip { from, peers, .. } => {
            check_peer(*from)?;
            if peers.len() > 8 {
                return Err("gossip peers exceed bound".into());
            }
            for value in peers {
                check_peer(*value)?;
            }
        }
        MessageSpec::RegistryGossipEmpty | MessageSpec::MetadataGossipEmpty => {}
    }
    Ok(())
}

type Codec = swactor_transport::CodecRegistry;

fn encode(registry: &Codec, spec: &MessageSpec) -> Result<(String, Vec<u8>), String> {
    match spec {
        MessageSpec::Ping {
            from,
            sequence,
            piggyback,
        } => registry
            .encode(
                TypeId::of::<Ping>(),
                Box::new(Ping {
                    from: node(*from),
                    sequence: *sequence,
                    piggyback: piggyback.clone(),
                }),
            )
            .map_err(|error| error.to_string()),
        MessageSpec::Ack {
            from,
            sequence,
            piggyback,
        } => registry
            .encode(
                TypeId::of::<Ack>(),
                Box::new(Ack {
                    from: node(*from),
                    sequence: *sequence,
                    piggyback: piggyback.clone(),
                }),
            )
            .map_err(|error| error.to_string()),
        MessageSpec::PingReq {
            from,
            target,
            sequence,
            piggyback,
        } => registry
            .encode(
                TypeId::of::<PingReq>(),
                Box::new(PingReq {
                    from: node(*from),
                    target: node(*target),
                    sequence: *sequence,
                    piggyback: piggyback.clone(),
                }),
            )
            .map_err(|error| error.to_string()),
        MessageSpec::IndirectAck {
            target,
            sequence,
            piggyback,
        } => registry
            .encode(
                TypeId::of::<IndirectAck>(),
                Box::new(IndirectAck {
                    target: node(*target),
                    sequence: *sequence,
                    piggyback: piggyback.clone(),
                }),
            )
            .map_err(|error| error.to_string()),
        MessageSpec::JoinRequest { from } => registry
            .encode(
                TypeId::of::<JoinRequest>(),
                Box::new(JoinRequest { from: node(*from) }),
            )
            .map_err(|error| error.to_string()),
        MessageSpec::JoinResponse { members } => registry
            .encode(
                TypeId::of::<JoinResponse>(),
                Box::new(JoinResponse {
                    members: members
                        .iter()
                        .map(|(peer, alive, incarnation)| NodeRecord {
                            node_id: node(*peer),
                            state: if *alive {
                                MemberState::Alive
                            } else {
                                MemberState::Dead
                            },
                            incarnation: *incarnation,
                        })
                        .collect(),
                }),
            )
            .map_err(|error| error.to_string()),
        MessageSpec::MembershipGossip {
            from,
            peers,
            leaving,
        } => registry
            .encode(
                TypeId::of::<MembershipGossip>(),
                Box::new(MembershipGossip {
                    from: MembershipPeer {
                        node_id: node(*from),
                        direct_addrs: Vec::new(),
                        relay_url: None,
                    },
                    peers: peers
                        .iter()
                        .map(|peer| MembershipPeer {
                            node_id: node(*peer),
                            direct_addrs: Vec::new(),
                            relay_url: None,
                        })
                        .collect(),
                    leaving: *leaving,
                }),
            )
            .map_err(|error| error.to_string()),
        MessageSpec::RegistryGossipEmpty => registry
            .encode(
                TypeId::of::<RegistryGossip>(),
                Box::new(RegistryGossip {
                    entries: Vec::new(),
                    delivery: None,
                }),
            )
            .map_err(|error| error.to_string()),
        MessageSpec::MetadataGossipEmpty => registry
            .encode(
                TypeId::of::<MetadataGossip>(),
                Box::new(MetadataGossip {
                    entries: Vec::new(),
                }),
            )
            .map_err(|error| error.to_string()),
    }
}

fn decode(registry: &Codec, tag: &str, bytes: &[u8]) -> Result<MessageSpec, String> {
    let any = registry
        .decode(tag, bytes)
        .map_err(|error| error.to_string())?;
    if let Some(value) = any.downcast_ref::<Ping>() {
        return Ok(MessageSpec::Ping {
            from: value.from.0[0],
            sequence: value.sequence,
            piggyback: value.piggyback.clone(),
        });
    }
    if let Some(value) = any.downcast_ref::<Ack>() {
        return Ok(MessageSpec::Ack {
            from: value.from.0[0],
            sequence: value.sequence,
            piggyback: value.piggyback.clone(),
        });
    }
    if let Some(value) = any.downcast_ref::<PingReq>() {
        return Ok(MessageSpec::PingReq {
            from: value.from.0[0],
            target: value.target.0[0],
            sequence: value.sequence,
            piggyback: value.piggyback.clone(),
        });
    }
    if let Some(value) = any.downcast_ref::<IndirectAck>() {
        return Ok(MessageSpec::IndirectAck {
            target: value.target.0[0],
            sequence: value.sequence,
            piggyback: value.piggyback.clone(),
        });
    }
    if let Some(value) = any.downcast_ref::<JoinRequest>() {
        return Ok(MessageSpec::JoinRequest {
            from: value.from.0[0],
        });
    }
    if let Some(value) = any.downcast_ref::<JoinResponse>() {
        return Ok(MessageSpec::JoinResponse {
            members: value
                .members
                .iter()
                .map(|member| {
                    (
                        member.node_id.0[0],
                        member.state == MemberState::Alive,
                        member.incarnation,
                    )
                })
                .collect(),
        });
    }
    if let Some(value) = any.downcast_ref::<MembershipGossip>() {
        return Ok(MessageSpec::MembershipGossip {
            from: value.from.node_id.0[0],
            peers: value.peers.iter().map(|peer| peer.node_id.0[0]).collect(),
            leaving: value.leaving,
        });
    }
    if let Some(value) = any.downcast_ref::<RegistryGossip>()
        && value.entries.is_empty()
        && value.delivery.is_none()
    {
        return Ok(MessageSpec::RegistryGossipEmpty);
    }
    if let Some(value) = any.downcast_ref::<MetadataGossip>()
        && value.entries.is_empty()
    {
        return Ok(MessageSpec::MetadataGossipEmpty);
    }
    Err("decoded a variant outside the wire language".into())
}

fn swim_to_spec(swim: &SwimIn) -> Option<MessageSpec> {
    match swim {
        SwimIn::Ping(value) => Some(MessageSpec::Ping {
            from: value.from.0[0],
            sequence: value.sequence,
            piggyback: value.piggyback.clone(),
        }),
        SwimIn::Ack(value) => Some(MessageSpec::Ack {
            from: value.from.0[0],
            sequence: value.sequence,
            piggyback: value.piggyback.clone(),
        }),
        SwimIn::PingReq(value) => Some(MessageSpec::PingReq {
            from: value.from.0[0],
            target: value.target.0[0],
            sequence: value.sequence,
            piggyback: value.piggyback.clone(),
        }),
        SwimIn::IndirectAck(value) => Some(MessageSpec::IndirectAck {
            target: value.target.0[0],
            sequence: value.sequence,
            piggyback: value.piggyback.clone(),
        }),
        SwimIn::JoinRequest(value) => Some(MessageSpec::JoinRequest {
            from: value.from.0[0],
        }),
        SwimIn::JoinResponse(value) => Some(MessageSpec::JoinResponse {
            members: value
                .members
                .iter()
                .map(|member| {
                    (
                        member.node_id.0[0],
                        member.state == MemberState::Alive,
                        member.incarnation,
                    )
                })
                .collect(),
        }),
        SwimIn::MembershipGossip(value) => Some(MessageSpec::MembershipGossip {
            from: value.from.node_id.0[0],
            peers: value.peers.iter().map(|peer| peer.node_id.0[0]).collect(),
            leaving: value.leaving,
        }),
        _ => None,
    }
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut cases = seeds(seed);
    let mut random = Random(seed | 1);
    for _ in 0..count.min(64) {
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

fn seeds(seed: u64) -> Vec<Case> {
    let mut cases = Vec::new();
    let registry = distribution_codec_registry();
    let ping = MessageSpec::Ping {
        from: 1,
        sequence: 42,
        piggyback: vec![0, 255, 1],
    };
    let (tag, bytes) = encode(&registry, &ping).unwrap();
    let mut truncated = bytes.clone();
    truncated.truncate(bytes.len() / 2);
    let mut trailing = bytes.clone();
    trailing.push(b'!');
    let mut wrong_tag = bytes.clone();
    wrong_tag[0] = b'[';
    let malformed = vec![
        (tag.clone(), truncated, Expected::Rejected),
        (tag.clone(), trailing, Expected::Rejected),
        (tag.clone(), Vec::new(), Expected::Rejected),
        (tag.clone(), br#"{"from":[]}"#.to_vec(), Expected::Rejected),
        (
            "swactor_dist::Unknown".to_owned(),
            bytes.clone(),
            Expected::Rejected,
        ),
        (tag.clone(), wrong_tag, Expected::Rejected),
    ];
    let mut ops = vec![
        Op::Encode {
            message: ping.clone(),
        },
        Op::Decode {
            tag: tag.clone(),
            bytes: bytes.clone(),
            expected: Expected::Message(ping.clone()),
        },
        Op::ActorRoundTrip {
            message: ping.clone(),
        },
        Op::ActorLocal,
    ];
    ops.extend(
        malformed
            .into_iter()
            .map(|(tag, bytes, expected)| Op::Decode {
                tag,
                bytes,
                expected,
            }),
    );
    cases.push(Case { ops });
    cases.push(Case {
        ops: vec![
            Op::Encode {
                message: MessageSpec::JoinResponse {
                    members: vec![(0, true, 3), (1, false, 4)],
                },
            },
            Op::Encode {
                message: MessageSpec::MembershipGossip {
                    from: 0,
                    peers: vec![2, 1],
                    leaving: false,
                },
            },
            Op::Encode {
                message: MessageSpec::RegistryGossipEmpty,
            },
            Op::Encode {
                message: MessageSpec::MetadataGossipEmpty,
            },
            Op::ActorLocal,
        ],
    });
    let _ = seed;
    cases
}

fn generated(random: &mut Random) -> Case {
    let mut ops = Vec::new();
    for _ in 0..(2 + random.pick(8)) {
        let spec = match random.pick(5) {
            0 => MessageSpec::Ping {
                from: random.pick(4) as u8,
                sequence: random.next(),
                piggyback: vec![random.next() as u8; random.pick(8)],
            },
            1 => MessageSpec::Ack {
                from: random.pick(4) as u8,
                sequence: random.next(),
                piggyback: Vec::new(),
            },
            2 => MessageSpec::JoinRequest {
                from: random.pick(4) as u8,
            },
            3 => MessageSpec::JoinResponse {
                members: vec![(
                    random.pick(4) as u8,
                    random.next() & 1 == 0,
                    1 + random.next() % 8,
                )],
            },
            _ => MessageSpec::MembershipGossip {
                from: random.pick(4) as u8,
                peers: vec![random.pick(4) as u8],
                leaving: random.next() & 1 == 0,
            },
        };
        match random.pick(3) {
            0 => ops.push(Op::Encode { message: spec }),
            1 => ops.push(Op::ActorRoundTrip { message: spec }),
            _ => {
                let registry = distribution_codec_registry();
                if let Ok((tag, bytes)) = encode(&registry, &spec) {
                    let mut corrupted = bytes;
                    if !corrupted.is_empty() {
                        let index = random.pick(corrupted.len());
                        corrupted[index] ^= 0xff;
                    }
                    ops.push(Op::Decode {
                        tag,
                        bytes: corrupted,
                        expected: Expected::Rejected,
                    });
                }
            }
        }
    }
    if ops.is_empty() {
        ops.push(Op::ActorLocal);
    }
    Case { ops }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_bytes_do_not_fabricate_and_corrupt_history_is_rejected() {
        let case = seeds(1).remove(0);
        case.validate().unwrap();
        let mut observation = case.execute().unwrap();
        case.check(&observation).unwrap();
        let first = observation.steps.len() - 1;
        observation.steps[first] = Step::Decode {
            result: Some(MessageSpec::Ping {
                from: 1,
                sequence: 42,
                piggyback: vec![],
            }),
        };
        let failure = case.check(&observation).unwrap_err();
        assert_eq!(failure.invariant, "distribution.wire");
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
            let mut observation = case.execute()?;
            if let Some(last) = observation.steps.last_mut() {
                *last = Step::Decode {
                    result: Some(MessageSpec::Ping {
                        from: 1,
                        sequence: 42,
                        piggyback: vec![],
                    }),
                };
            }
            case.check(&observation)
        });
        let crate::Program::Wire(reduced) = minimized.program else {
            panic!("wire shrink changed language")
        };
        reduced.validate().unwrap();
        assert!(reduced.ops.len() < case.ops.len());
    }
}
