//! Shared symbolic fixtures for the telemetry programs.
//!
//! The model and executor both resolve these symbols; neither derives channel
//! ids, positions, or payload bytes from the production allocator.

use serde::{Deserialize, Serialize};
use telemetry::frame::{ChannelContent, ChannelId, StreamId};

pub const NAME_COUNT: u8 = 4;
pub const PAYLOAD_COUNT: u8 = 8;

const NAMES: [&str; 4] = ["alpha", "alpha.beta", "beta", "gamma.delta"];
const PREFIXES: [&str; 4] = ["al", "alpha.", "b", "gamma."];

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamSpec {
    pub node: u8,
    pub life: u64,
}

impl StreamSpec {
    pub fn id(self) -> StreamId {
        StreamId::new(node_name(self.node), telemetry::frame::Lifetime(self.life))
    }
}

pub fn node_name(node: u8) -> String {
    format!("node-{node}")
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Name(pub u8);

pub fn name(name: Name) -> &'static str {
    NAMES[name.0 as usize % NAMES.len()]
}

pub fn prefix(value: u8) -> &'static str {
    PREFIXES[value as usize % PREFIXES.len()]
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum ContentSpec {
    Bytes,
    Text,
    Json { schema: u8 },
    MessagePack { schema: u8 },
}

impl ContentSpec {
    pub fn content(self) -> ChannelContent {
        match self {
            Self::Bytes => ChannelContent::Bytes,
            Self::Text => ChannelContent::TextStream,
            Self::Json { schema } => ChannelContent::JsonRecord {
                schema: Some(format!("schema-{schema}")),
            },
            Self::MessagePack { schema } => ChannelContent::MessagePackRecord {
                schema: Some(format!("schema-{schema}")),
            },
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct PayloadSpec(pub u8);

pub fn payload(spec: PayloadSpec) -> Vec<u8> {
    match spec.0 % PAYLOAD_COUNT {
        0 => Vec::new(),
        1 => b"a".to_vec(),
        2 => b"line\n".to_vec(),
        3 => vec![0xff, 0x00],
        4 => vec![0x80; 9],
        5 => b"0123456789abcdef".to_vec(),
        6 => vec![7; 40],
        _ => b"\xf0\x9f\x92\xa9".to_vec(),
    }
}

pub fn channel(id: u32) -> ChannelId {
    ChannelId(id)
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum ContentClass {
    Bytes,
    Text,
    Json,
    MessagePack,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum SourceSpec {
    All,
    Remote,
    Orchestrator,
    Bootstrap,
    NodeSelf,
    NodeOther,
    StreamSelf,
    StreamOtherLife,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum ChanSpec {
    All,
    Name(Name),
    Prefix(u8),
    Content(ContentClass),
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RequestSpec {
    pub source: SourceSpec,
    pub channel: ChanSpec,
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
        (self.next() % bound as u64) as usize
    }

    pub fn byte(&mut self) -> u8 {
        self.next() as u8
    }
}
