//! Shared symbolic fixtures for dashboard programs.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use telemetry::frame::ChannelContent;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct NodeSpec(pub u8);

impl NodeSpec {
    pub fn name(self) -> String {
        format!("node-{}", self.0)
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct LifeSpec(pub u64);

impl LifeSpec {
    pub fn value(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct ActorSpec(pub u8);

impl ActorSpec {
    pub fn address(self) -> String {
        format!("actor-{:02}", self.0)
    }
}

pub fn actor_type(value: u8) -> String {
    format!("Type{value}")
}

pub fn message_type(value: u8) -> String {
    format!("Msg{value}")
}

pub fn name(value: u8) -> String {
    format!("name-{value}")
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum ChanSpec {
    RuntimeActors,
    SwitchboardNode,
    HostCpu,
    ProcessStdout,
    Mystery(u8),
}

impl ChanSpec {
    pub fn name(self) -> String {
        match self {
            Self::RuntimeActors => "runtime.actors".to_owned(),
            Self::SwitchboardNode => "switchboard.node".to_owned(),
            Self::HostCpu => "host.cpu".to_owned(),
            Self::ProcessStdout => "proc.running.stdout".to_owned(),
            Self::Mystery(value) => format!("mystery.{value}"),
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum ContentSpec {
    Json,
    Bytes,
    Text,
    MessagePack,
}

impl ContentSpec {
    pub fn content(self) -> ChannelContent {
        match self {
            Self::Json => ChannelContent::JsonRecord {
                schema: Some("probe".to_owned()),
            },
            Self::Bytes => ChannelContent::Bytes,
            Self::Text => ChannelContent::TextStream,
            Self::MessagePack => ChannelContent::MessagePackRecord {
                schema: Some("probe".to_owned()),
            },
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum PayloadSpec {
    Empty,
    Text,
    Binary,
    Json(u8),
    InvalidJson,
    Large,
    Huge,
}

impl PayloadSpec {
    pub fn bytes(self) -> Vec<u8> {
        match self {
            Self::Empty => Vec::new(),
            Self::Text => b"plain text".to_vec(),
            Self::Binary => vec![0xff, 0x00, 0x80],
            Self::Json(value) => format!(r#"{{"v":{value}}}"#).into_bytes(),
            Self::InvalidJson => b"{\"v\":".to_vec(),
            Self::Large => vec![b'A'; 131_072],
            Self::Huge => vec![b'B'; 300_000],
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ActorDelta {
    pub actor: ActorSpec,
    pub delta: u16,
    pub mailbox_depth: u16,
    pub message_type: u8,
    pub poisoned: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ActorInit {
    pub actor: ActorSpec,
    pub actor_type: u8,
    pub name: u8,
    pub mailbox_depth: u16,
    pub messages_processed: u32,
    pub message_type: u8,
    pub poisoned: bool,
    pub counts: Vec<(u8, u32)>,
}

pub fn activity_payload(
    worker: u8,
    interval_ms: u16,
    generation: u16,
    sequence: u16,
    actors: &[ActorDelta],
) -> Value {
    json!({
        "protocol": "swactor.actor-telemetry.v1",
        "kind": "activity",
        "worker_id": worker,
        "interval_ms": interval_ms,
        "generation": generation,
        "sequence": sequence,
        "actors": actors.iter().map(|actor| json!({
            "address": actor.actor.address(),
            "messages_processed_delta": actor.delta,
            "mailbox_depth": actor.mailbox_depth,
            "last_msg_type": message_type(actor.message_type),
            "poisoned": actor.poisoned,
        })).collect::<Vec<_>>(),
    })
}

pub fn census_payload(
    worker: Option<u8>,
    generation: u16,
    sequence: u16,
    actors: &[ActorInit],
) -> Value {
    let mut value = json!({
        "protocol": "swactor.actor-telemetry.v1",
        "kind": "census",
        "generation": generation,
        "sequence": sequence,
        "actors": actors.iter().map(|actor| json!({
            "address": actor.actor.address(),
            "actor_type": actor_type(actor.actor_type),
            "name": name(actor.name),
            "worker_id": actor.actor.0 as u32 % 2,
            "mailbox_depth": actor.mailbox_depth,
            "messages_processed": actor.messages_processed,
            "message_type": message_type(actor.message_type),
            "poisoned": actor.poisoned,
            "message_type_counts": actor.counts.iter()
                .map(|(ty, count)| json!([message_type(*ty), count]))
                .collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
    });
    if let Some(worker) = worker {
        value["worker_id"] = json!(worker);
    }
    value
}

pub fn vital_stopped_payload(actor: ActorSpec, generation: u16, sequence: u16) -> Value {
    json!({
        "protocol": "swactor.actor-telemetry.v1",
        "kind": "vital",
        "event": "stopped",
        "generation": generation,
        "sequence": sequence,
        "actor": { "address": actor.address() },
    })
}

pub struct Random(pub u64);

impl Random {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn pick(&mut self, bound: usize) -> usize {
        assert!(bound > 0, "pick called with an empty domain");
        (self.next() % bound as u64) as usize
    }

    pub fn byte(&mut self) -> u8 {
        self.next() as u8
    }
}
