//! `fleet`: catalog-qualified actor records, generation/sequence acceptance,
//! newer-life supersession, live/stale pools and the detail endpoint's
//! actor projection over the real `ControlPlaneView` with an explicit clock.
//! Only selected projection fields are modeled; rates, history and receipts
//! are acknowledged as outside this language.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use crate::control_plane::ControlPlaneView;
use crate::{FrameEvent, StreamEvent};

use super::support::*;
use crate::fuzz_ir::Failure;

pub const MAX_OPS: usize = 200;
const LIVE_TTL_MS: u64 = 8_000;
const STALE_POOL_CAP: usize = 50;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum OriginSpec {
    None,
    Orchestrator,
    Remote,
}

impl OriginSpec {
    fn value(self) -> Option<String> {
        match self {
            Self::None => None,
            Self::Orchestrator => Some("orchestrator".to_owned()),
            Self::Remote => Some("remote-node".to_owned()),
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum NoiseSpec {
    SwitchboardNode,
    HostCpu,
    ProcessStdout,
    MalformedRaw,
    MalformedJson,
    BytesRecord,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Activity {
        node: NodeSpec,
        life: LifeSpec,
        origin: OriginSpec,
        at_ms: u32,
        generation: u16,
        sequence: u16,
        worker: u8,
        interval_ms: u16,
        actors: Vec<ActorDelta>,
    },
    Census {
        node: NodeSpec,
        life: LifeSpec,
        origin: OriginSpec,
        at_ms: u32,
        generation: u16,
        sequence: u16,
        worker: Option<u8>,
        actors: Vec<ActorInit>,
    },
    Stopped {
        node: NodeSpec,
        life: LifeSpec,
        origin: OriginSpec,
        at_ms: u32,
        generation: u16,
        sequence: u16,
        actor: ActorSpec,
    },
    Noise {
        node: NodeSpec,
        life: LifeSpec,
        origin: OriginSpec,
        at_ms: u32,
        spec: NoiseSpec,
    },
    Snapshot {
        at_ms: u32,
    },
    Detail {
        node: NodeSpec,
        life: LifeSpec,
        actor: ActorSpec,
        at_ms: u32,
    },
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct TotalsObs {
    pub provisioning_nodes: u32,
    pub live_nodes: u32,
    pub stale_nodes: u32,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct RosterObs {
    pub address: String,
    pub name: Option<String>,
    pub actor_type: Option<String>,
    pub message_type: Option<String>,
    pub state: String,
    pub mailbox_depth: u32,
    pub messages_processed: u64,
    pub worker_id: Option<u32>,
    pub poisoned: bool,
    pub last_msg_type: Option<String>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct CardObs {
    pub key: String,
    pub node: String,
    pub life: u64,
    pub origin: Option<String>,
    pub label: Option<String>,
    pub live: bool,
    pub last_seen_ms_ago: u64,
    pub actors: u32,
    pub mailbox_depth: u32,
    pub poisoned: u32,
    pub roster: Vec<RosterObs>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct SnapshotObs {
    pub provisioning: usize,
    pub totals: TotalsObs,
    pub live: Vec<CardObs>,
    pub stale: Vec<CardObs>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct DetailObs {
    pub key: String,
    pub node: String,
    pub life: u64,
    pub origin: Option<String>,
    pub label: Option<String>,
    pub address: String,
    pub name: Option<String>,
    pub actor_type: Option<String>,
    pub message_type: Option<String>,
    pub worker_id: Option<u32>,
    pub state: String,
    pub poisoned: bool,
    pub mailbox_depth: u32,
    pub messages_processed: u64,
    pub last_msg_type: Option<String>,
    pub message_type_counts: Vec<(String, u64)>,
}

#[derive(Debug, Serialize)]
pub enum Step {
    Ingest,
    Snapshot { snapshot: SnapshotObs },
    Detail { detail: Box<Option<DetailObs>> },
}

#[derive(Debug, Default, Serialize)]
pub struct Observation {
    pub steps: Vec<Step>,
}

#[derive(Clone)]
struct ActorModel {
    address: String,
    name: Option<String>,
    actor_type: Option<String>,
    message_type: Option<String>,
    worker_id: Option<u32>,
    mailbox_depth: u32,
    messages_processed: u64,
    poisoned: bool,
    last_msg_type: Option<String>,
    message_type_counts: Vec<(String, u64)>,
    snapshot_generation: u64,
}

impl ActorModel {
    fn new(address: String) -> Self {
        Self {
            address,
            name: None,
            actor_type: None,
            message_type: None,
            worker_id: None,
            mailbox_depth: 0,
            messages_processed: 0,
            poisoned: false,
            last_msg_type: None,
            message_type_counts: Vec::new(),
            snapshot_generation: 0,
        }
    }

    fn apply_json(&mut self, value: &Value, default_worker: Option<u32>) {
        if let Some(name) = string(value, "name").filter(|name| !name.is_empty()) {
            self.name = Some(name);
        }
        if let Some(actor_type) = string(value, "actor_type").filter(|value| !value.is_empty()) {
            self.actor_type = Some(actor_type);
        }
        if let Some(message_type) = string(value, "message_type").filter(|value| !value.is_empty())
        {
            self.message_type = Some(message_type);
        }
        if let Some(worker) = u32_value(value, "worker_id") {
            self.worker_id = Some(worker);
        } else if self.worker_id.is_none() {
            self.worker_id = default_worker;
        }
        if let Some(depth) = u32_value(value, "mailbox_depth") {
            self.mailbox_depth = depth;
        }
        if let Some(processed) = u64_value(value, "messages_processed") {
            self.messages_processed = processed;
        }
        if let Some(last) = string(value, "last_msg_type").filter(|last| !last.is_empty()) {
            self.last_msg_type = Some(last);
        }
        if let Some(poisoned) = value.get("poisoned").and_then(Value::as_bool) {
            self.poisoned = poisoned;
        }
        if let Some(counts) = value.get("message_type_counts").and_then(Value::as_array) {
            self.message_type_counts = counts
                .iter()
                .filter_map(|item| {
                    let pair = item.as_array()?;
                    let ty = pair.first()?.as_str()?.to_owned();
                    let count = pair.get(1)?.as_u64()?;
                    Some((ty, count))
                })
                .collect();
        }
    }

    fn obs(&self) -> RosterObs {
        RosterObs {
            address: self.address.clone(),
            name: self.name.clone(),
            actor_type: self.actor_type.clone(),
            message_type: self.message_type.clone(),
            state: if self.poisoned { "poisoned" } else { "running" }.to_owned(),
            mailbox_depth: self.mailbox_depth,
            messages_processed: self.messages_processed,
            worker_id: self.worker_id,
            poisoned: self.poisoned,
            last_msg_type: self.last_msg_type.clone(),
        }
    }
}

#[derive(Default)]
struct StreamModel {
    node: String,
    life: u64,
    last_seen: u64,
    origin: Option<String>,
    label: Option<String>,
    actors: BTreeMap<String, ActorModel>,
    generation: Option<u64>,
    sequence: Option<u64>,
    snapshot_generation: u64,
}

impl StreamModel {
    fn accept_protocol(&mut self, value: &Value) -> bool {
        if let Some(generation) = value.get("generation").and_then(Value::as_u64) {
            match self.generation {
                Some(current) if generation < current => return false,
                Some(current) if generation > current => {
                    self.actors.clear();
                    self.sequence = None;
                }
                _ => {}
            }
            self.generation = Some(generation);
        }
        if let Some(sequence) = value.get("sequence").and_then(Value::as_u64) {
            if let Some(previous) = self.sequence
                && sequence <= previous
            {
                return false;
            }
            self.sequence = Some(sequence);
        }
        true
    }

    fn apply_actor(&mut self, value: &Value, default_worker: Option<u32>) -> Option<String> {
        let address = string(value, "address")?;
        let actor = self
            .actors
            .entry(address.clone())
            .or_insert_with(|| ActorModel::new(address.clone()));
        actor.apply_json(value, default_worker);
        Some(address)
    }

    fn apply_activity(&mut self, value: &Value, default_worker: Option<u32>) {
        let Some(actors) = value.get("actors").and_then(Value::as_array) else {
            return;
        };
        for record in actors {
            let Some(address) = string(record, "address") else {
                continue;
            };
            let actor = self
                .actors
                .entry(address.clone())
                .or_insert_with(|| ActorModel::new(address));
            if let Some(worker) = default_worker {
                actor.worker_id = Some(worker);
            }
            actor.messages_processed = actor.messages_processed.saturating_add(
                record
                    .get("messages_processed_delta")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
            );
            if let Some(depth) = u32_value(record, "mailbox_depth") {
                actor.mailbox_depth = depth;
            }
            if let Some(last) = string(record, "last_msg_type").filter(|last| !last.is_empty()) {
                actor.last_msg_type = Some(last);
            }
            if let Some(poisoned) = record.get("poisoned").and_then(Value::as_bool) {
                actor.poisoned = poisoned;
            }
        }
    }

    fn apply_actors(&mut self, value: &Value) {
        let wrapper_worker = u32_value(value, "worker_id");
        let Some(actors) = value.get("actors").and_then(Value::as_array) else {
            self.apply_actor(value, wrapper_worker);
            return;
        };
        self.snapshot_generation = self.snapshot_generation.wrapping_add(1);
        let generation = self.snapshot_generation;
        for actor in actors {
            if let Some(address) = self.apply_actor(actor, wrapper_worker)
                && let Some(actor) = self.actors.get_mut(&address)
            {
                actor.snapshot_generation = generation;
            }
        }
        if let Some(worker) = wrapper_worker {
            self.actors.retain(|_, actor| {
                actor.worker_id != Some(worker) || actor.snapshot_generation == generation
            });
        } else {
            self.actors
                .retain(|_, actor| actor.snapshot_generation == generation);
        }
    }

    fn apply_protocol(&mut self, value: &Value) {
        if !self.accept_protocol(value) {
            return;
        }
        match value.get("kind").and_then(Value::as_str) {
            Some("census") => self.apply_actors(value),
            Some("activity") => self.apply_activity(value, u32_value(value, "worker_id")),
            Some("vital") => {
                if value.get("event").and_then(Value::as_str) == Some("stopped") {
                    if let Some(address) = value
                        .get("actor")
                        .and_then(|actor| string(actor, "address"))
                    {
                        self.actors.remove(&address);
                    }
                } else if let Some(actor) = value.get("actor") {
                    self.apply_actor(actor, u32_value(value, "worker_id"));
                }
            }
            _ => self.apply_actors(value),
        }
    }
}

#[derive(Default)]
struct Model {
    streams: BTreeMap<String, StreamModel>,
}

impl Model {
    fn prune(&mut self, fresh: (&str, u64), now: u64) {
        let node = fresh.0;
        let life = fresh.1;
        let superseded = self
            .streams
            .iter()
            .filter(|(_, stream)| stream.node == node && stream.life < life)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        for key in superseded {
            self.streams.remove(&key);
        }
        let mut stale = self
            .streams
            .iter()
            .filter(|(_, stream)| {
                stream.origin.as_deref() != Some("orchestrator")
                    && now.saturating_sub(stream.last_seen) > LIVE_TTL_MS
            })
            .map(|(key, stream)| (key.clone(), stream.last_seen))
            .collect::<Vec<_>>();
        if stale.len() > STALE_POOL_CAP {
            stale.sort_by_key(|(_, seen)| *seen);
            let excess = stale.len() - STALE_POOL_CAP;
            for (key, _) in stale.into_iter().take(excess) {
                self.streams.remove(&key);
            }
        }
    }

    fn ingest(
        &mut self,
        node: NodeSpec,
        life: LifeSpec,
        origin: OriginSpec,
        now: u64,
        apply: impl FnOnce(&mut StreamModel),
    ) {
        let node_name = node.name();
        let life = life.value();
        if self
            .streams
            .values()
            .any(|stream| stream.node == node_name && stream.life > life)
        {
            return;
        }
        let key = format!("{node_name}#{life}");
        let stream = self.streams.entry(key).or_default();
        stream.node = node_name.clone();
        stream.life = life;
        stream.last_seen = now;
        if let Some(origin) = origin.value() {
            stream.origin = Some(origin);
        }
        apply(stream);
        self.prune((&node_name, life), now);
    }

    fn snapshot(&self, now: u64) -> SnapshotObs {
        let mut live = Vec::new();
        let mut stale = Vec::new();
        for (key, stream) in &self.streams {
            let last_seen_ms_ago = now.saturating_sub(stream.last_seen);
            let live_card =
                stream.origin.as_deref() == Some("orchestrator") || last_seen_ms_ago <= LIVE_TTL_MS;
            let card = card(key, stream, last_seen_ms_ago, live_card);
            if live_card {
                live.push(card);
            } else {
                stale.push(card);
            }
        }
        live.sort_by(|left, right| {
            let left_orchestrator = left.origin.as_deref() == Some("orchestrator");
            let right_orchestrator = right.origin.as_deref() == Some("orchestrator");
            right_orchestrator
                .cmp(&left_orchestrator)
                .then_with(|| left.node.cmp(&right.node))
                .then_with(|| left.life.cmp(&right.life))
        });
        stale.sort_by_key(|right| std::cmp::Reverse(right.last_seen_ms_ago));
        stale.truncate(STALE_POOL_CAP);
        SnapshotObs {
            provisioning: 0,
            totals: TotalsObs {
                provisioning_nodes: 0,
                live_nodes: live.len() as u32,
                stale_nodes: stale.len() as u32,
            },
            live,
            stale,
        }
    }

    fn detail(&self, node: NodeSpec, life: LifeSpec, actor: ActorSpec) -> Option<DetailObs> {
        let key = format!("{}#{}", node.name(), life.value());
        let stream = self.streams.get(&key)?;
        let actor = stream.actors.get(&actor.address())?;
        Some(DetailObs {
            key: key.clone(),
            node: node.name(),
            life: life.value(),
            origin: stream.origin.clone(),
            label: stream.label.clone(),
            address: actor.address.clone(),
            name: actor.name.clone(),
            actor_type: actor.actor_type.clone(),
            message_type: actor.message_type.clone(),
            worker_id: actor.worker_id,
            state: if actor.poisoned {
                "poisoned"
            } else {
                "running"
            }
            .to_owned(),
            poisoned: actor.poisoned,
            mailbox_depth: actor.mailbox_depth,
            messages_processed: actor.messages_processed,
            last_msg_type: actor.last_msg_type.clone(),
            message_type_counts: actor.message_type_counts.clone(),
        })
    }
}

fn card(key: &str, stream: &StreamModel, last_seen_ms_ago: u64, live: bool) -> CardObs {
    let roster = stream
        .actors
        .values()
        .map(ActorModel::obs)
        .collect::<Vec<_>>();
    CardObs {
        key: key.to_owned(),
        node: key.split('#').next().unwrap_or_default().to_owned(),
        life: key
            .split_once('#')
            .and_then(|(_, life)| life.parse().ok())
            .unwrap_or(0),
        origin: stream.origin.clone(),
        label: stream.label.clone(),
        live,
        last_seen_ms_ago,
        actors: roster.len() as u32,
        mailbox_depth: roster
            .iter()
            .map(|actor| actor.mailbox_depth)
            .fold(0u32, u32::saturating_add),
        poisoned: roster.iter().filter(|actor| actor.poisoned).count() as u32,
        roster,
    }
}

fn string(value: &Value, key: &str) -> Option<String> {
    value.get(key).and_then(Value::as_str).map(str::to_owned)
}

fn u32_value(value: &Value, key: &str) -> Option<u32> {
    value
        .get(key)
        .and_then(Value::as_u64)
        .and_then(|value| u32::try_from(value).ok())
}

fn u64_value(value: &Value, key: &str) -> Option<u64> {
    value.get(key).and_then(Value::as_u64)
}

fn payload_for(op: &Op) -> Vec<u8> {
    let value = match op {
        Op::Activity {
            worker,
            interval_ms,
            generation,
            sequence,
            actors,
            ..
        } => activity_payload(*worker, *interval_ms, *generation, *sequence, actors),
        Op::Census {
            worker,
            generation,
            sequence,
            actors,
            ..
        } => census_payload(*worker, *generation, *sequence, actors),
        Op::Stopped {
            generation,
            sequence,
            actor,
            ..
        } => vital_stopped_payload(*actor, *generation, *sequence),
        Op::Noise { spec, .. } => match spec {
            NoiseSpec::SwitchboardNode => json!({ "node": "node-0", "uptime_ms": 7 }),
            NoiseSpec::HostCpu => json!({ "total_percent": 12.5, "cores_percent": [1.0, 2.0] }),
            NoiseSpec::ProcessStdout => json!({ "source": "stdout", "line": "hello" }),
            NoiseSpec::MalformedRaw | NoiseSpec::MalformedJson => json!({ "unrelated": true }),
            NoiseSpec::BytesRecord => json!({ "event": "started" }),
        },
        Op::Snapshot { .. } | Op::Detail { .. } => return Vec::new(),
    };
    serde_json::to_vec(&value).expect("fixture payload serializes")
}

fn event_for(op: &Op) -> Option<FrameEvent> {
    let (node, life, origin, at_ms, channel, content, payload) = match op {
        Op::Activity {
            node,
            life,
            origin,
            at_ms,
            ..
        } => (
            *node,
            *life,
            *origin,
            *at_ms,
            "runtime.actors",
            ContentSpec::Json,
            payload_for(op),
        ),
        Op::Census {
            node,
            life,
            origin,
            at_ms,
            ..
        } => (
            *node,
            *life,
            *origin,
            *at_ms,
            "runtime.actors",
            ContentSpec::Json,
            payload_for(op),
        ),
        Op::Stopped {
            node,
            life,
            origin,
            at_ms,
            ..
        } => (
            *node,
            *life,
            *origin,
            *at_ms,
            "runtime.actors",
            ContentSpec::Json,
            payload_for(op),
        ),
        Op::Noise {
            node,
            life,
            origin,
            at_ms,
            spec,
        } => {
            let (channel, content, payload) = match spec {
                NoiseSpec::SwitchboardNode => {
                    ("switchboard.node", ContentSpec::Json, payload_for(op))
                }
                NoiseSpec::HostCpu => ("host.cpu", ContentSpec::Json, payload_for(op)),
                NoiseSpec::ProcessStdout => {
                    ("proc.running.stdout", ContentSpec::Json, payload_for(op))
                }
                NoiseSpec::MalformedRaw => {
                    ("runtime.actors", ContentSpec::Bytes, b"{\"v\":".to_vec())
                }
                NoiseSpec::MalformedJson => {
                    ("runtime.actors", ContentSpec::Json, b"{\"v\":".to_vec())
                }
                NoiseSpec::BytesRecord => ("runtime.actors", ContentSpec::Bytes, payload_for(op)),
            };
            (*node, *life, *origin, *at_ms, channel, content, payload)
        }
        Op::Snapshot { .. } | Op::Detail { .. } => return None,
    };
    let _ = at_ms;
    Some(FrameEvent {
        stream: StreamEvent {
            node: node.name(),
            life: life.value(),
            origin: origin.value(),
            label: None,
        },
        channel: channel.to_owned(),
        position: at_ms as u64,
        payload,
        content: content.content(),
    })
}

fn decode_value(op: &Op) -> Option<Value> {
    match op {
        Op::Activity { .. } | Op::Census { .. } | Op::Stopped { .. } => {
            serde_json::from_slice(&payload_for(op)).ok()
        }
        Op::Noise { spec, .. } => match spec {
            NoiseSpec::MalformedRaw | NoiseSpec::BytesRecord => None,
            NoiseSpec::MalformedJson => None,
            _ => serde_json::from_slice(&payload_for(op)).ok(),
        },
        Op::Snapshot { .. } | Op::Detail { .. } => None,
    }
}

fn instant(start: Instant, at_ms: u32) -> Instant {
    start + Duration::from_millis(at_ms as u64)
}

fn parse_card(value: &Value) -> Result<CardObs, String> {
    let stream = value.get("stream").ok_or("card has no stream")?;
    let summary = value
        .get("actor_summary")
        .ok_or("card has no actor_summary")?;
    let roster = value
        .get("roster")
        .and_then(Value::as_array)
        .ok_or("card has no roster")?
        .iter()
        .map(|row| {
            Ok(RosterObs {
                address: string(row, "address").ok_or("roster row has no address")?,
                name: string(row, "name"),
                actor_type: string(row, "actor_type"),
                message_type: string(row, "message_type"),
                state: string(row, "state").ok_or("roster row has no state")?,
                mailbox_depth: u32_value(row, "mailbox_depth")
                    .ok_or("roster row has no mailbox_depth")?,
                messages_processed: u64_value(row, "messages_processed")
                    .ok_or("roster row has no messages_processed")?,
                worker_id: u32_value(row, "worker_id"),
                poisoned: row
                    .get("poisoned")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                last_msg_type: string(row, "last_msg_type"),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(CardObs {
        key: string(stream, "key").ok_or("stream has no key")?,
        node: string(stream, "node").ok_or("stream has no node")?,
        life: stream
            .get("life")
            .and_then(Value::as_u64)
            .ok_or("stream has no life")?,
        origin: string(stream, "origin"),
        label: string(stream, "label"),
        live: value
            .get("live")
            .and_then(Value::as_bool)
            .ok_or("card has no live")?,
        last_seen_ms_ago: value
            .get("last_seen_ms_ago")
            .and_then(Value::as_u64)
            .ok_or("card has no last_seen_ms_ago")?,
        actors: u32_value(summary, "actors").ok_or("summary has no actors")?,
        mailbox_depth: u32_value(summary, "mailbox_depth").ok_or("summary has no mailbox_depth")?,
        poisoned: u32_value(summary, "poisoned").ok_or("summary has no poisoned")?,
        roster,
    })
}

fn parse_snapshot(value: &Value) -> Result<SnapshotObs, String> {
    let totals = value.get("totals").ok_or("snapshot has no totals")?;
    Ok(SnapshotObs {
        provisioning: value
            .get("provisioning")
            .and_then(Value::as_array)
            .ok_or("snapshot has no provisioning")?
            .len(),
        totals: TotalsObs {
            provisioning_nodes: u32_value(totals, "provisioning_nodes")
                .ok_or("totals missing provisioning_nodes")?,
            live_nodes: u32_value(totals, "live_nodes").ok_or("totals missing live_nodes")?,
            stale_nodes: u32_value(totals, "stale_nodes").ok_or("totals missing stale_nodes")?,
        },
        live: value
            .get("live")
            .and_then(Value::as_array)
            .ok_or("snapshot has no live")?
            .iter()
            .map(parse_card)
            .collect::<Result<Vec<_>, String>>()?,
        stale: value
            .get("stale")
            .and_then(Value::as_array)
            .ok_or("snapshot has no stale")?
            .iter()
            .map(parse_card)
            .collect::<Result<Vec<_>, String>>()?,
    })
}

fn parse_detail(value: Option<&Value>) -> Option<DetailObs> {
    let value = value?;
    let stream = value.get("stream")?;
    Some(DetailObs {
        key: string(stream, "key")?,
        node: string(stream, "node")?,
        life: stream.get("life")?.as_u64()?,
        origin: string(stream, "origin"),
        label: string(stream, "label"),
        address: string(value, "address")?,
        name: string(value, "name"),
        actor_type: string(value, "actor_type"),
        message_type: string(value, "message_type"),
        worker_id: u32_value(value, "worker_id"),
        state: string(value, "state")?,
        poisoned: value.get("poisoned")?.as_bool()?,
        mailbox_depth: u32_value(value, "mailbox_depth")?,
        messages_processed: u64_value(value, "messages_processed")?,
        last_msg_type: string(value, "last_msg_type"),
        message_type_counts: value
            .get("message_type_counts")
            .and_then(Value::as_array)?
            .iter()
            .map(|entry| {
                Some((
                    string(entry, "message_type")?,
                    entry.get("count")?.as_u64()?,
                ))
            })
            .collect::<Option<Vec<_>>>()?,
    })
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.len() > MAX_OPS {
            return Err(format!("at most {MAX_OPS} instructions"));
        }
        for (index, op) in self.ops.iter().enumerate() {
            match op {
                Op::Activity {
                    node,
                    life,
                    at_ms,
                    actors,
                    ..
                } => {
                    if node.0 > 63 || life.value() == 0 || life.value() > 4 {
                        return Err(format!(
                            "instruction {index}: fixture identity outside range"
                        ));
                    }
                    if *at_ms > 120_000 || actors.len() > 3 {
                        return Err(format!("instruction {index}: activity bounds exceeded"));
                    }
                }
                Op::Census {
                    node,
                    life,
                    at_ms,
                    actors,
                    ..
                } => {
                    if node.0 > 63 || life.value() == 0 || life.value() > 4 {
                        return Err(format!(
                            "instruction {index}: fixture identity outside range"
                        ));
                    }
                    if *at_ms > 120_000 || actors.len() > 3 {
                        return Err(format!("instruction {index}: census bounds exceeded"));
                    }
                }
                Op::Stopped {
                    node,
                    life,
                    at_ms,
                    actor,
                    ..
                } => {
                    if node.0 > 63 || life.value() == 0 || life.value() > 4 || actor.0 > 8 {
                        return Err(format!(
                            "instruction {index}: fixture identity outside range"
                        ));
                    }
                    if *at_ms > 120_000 {
                        return Err(format!("instruction {index}: time outside fixture"));
                    }
                }
                Op::Noise {
                    node, life, at_ms, ..
                } => {
                    if node.0 > 63 || life.value() == 0 || life.value() > 4 || *at_ms > 120_000 {
                        return Err(format!(
                            "instruction {index}: noise identity/time outside fixture"
                        ));
                    }
                }
                Op::Snapshot { at_ms } => {
                    if *at_ms > 120_000 {
                        return Err(format!("instruction {index}: time outside fixture"));
                    }
                }
                Op::Detail {
                    node,
                    life,
                    actor,
                    at_ms,
                } => {
                    if node.0 > 63 || life.value() == 0 || life.value() > 4 || actor.0 > 8 {
                        return Err(format!(
                            "instruction {index}: detail identity outside range"
                        ));
                    }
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
            .map_err(|error| Failure::new("fleet.invalid_case", error))?;
        let view = ControlPlaneView::default();
        let start = Instant::now();
        let mut observation = Observation::default();
        for op in &self.ops {
            let step = match op {
                Op::Activity { .. } | Op::Census { .. } | Op::Stopped { .. } | Op::Noise { .. } => {
                    let event = event_for(op).expect("ingest op has an event");
                    view.ingest_at(&event, instant(start, at_ms(op)));
                    Step::Ingest
                }
                Op::Snapshot { at_ms } => {
                    let value = view.snapshot_at(instant(start, *at_ms));
                    Step::Snapshot {
                        snapshot: parse_snapshot(&value)
                            .map_err(|error| Failure::new("dashboard.snapshot-shape", error))?,
                    }
                }
                Op::Detail {
                    node,
                    life,
                    actor,
                    at_ms,
                } => {
                    let key = format!("{}#{}", node.name(), life.value());
                    let query = format!(
                        "stream={}&actor={}",
                        key.replace('#', "%23"),
                        actor.address()
                    );
                    let value = view.detail_at(&query, instant(start, *at_ms));
                    Step::Detail {
                        detail: Box::new(parse_detail(value.as_ref())),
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
                "fleet.observation_shape",
                "step count does not match program",
            ));
        }
        let mut model = Model::default();
        for (index, (op, step)) in self.ops.iter().zip(&observation.steps).enumerate() {
            match (op, step) {
                (
                    op @ (Op::Activity {
                        node,
                        life,
                        origin,
                        at_ms,
                        ..
                    }
                    | Op::Census {
                        node,
                        life,
                        origin,
                        at_ms,
                        ..
                    }
                    | Op::Stopped {
                        node,
                        life,
                        origin,
                        at_ms,
                        ..
                    }
                    | Op::Noise {
                        node,
                        life,
                        origin,
                        at_ms,
                        ..
                    }),
                    Step::Ingest,
                ) => {
                    let value = decode_value(op);
                    model.ingest(*node, *life, *origin, *at_ms as u64, |stream| {
                        if let Some(value) = value {
                            stream.apply_protocol(&value);
                        }
                    });
                }
                (Op::Snapshot { at_ms }, Step::Snapshot { snapshot }) => {
                    let expected = model.snapshot(*at_ms as u64);
                    if *snapshot != expected {
                        return Err(classify_snapshot(index, &expected, snapshot));
                    }
                }
                (
                    Op::Detail {
                        node, life, actor, ..
                    },
                    Step::Detail { detail },
                ) => {
                    let expected = model.detail(*node, *life, *actor);
                    if detail.as_ref() != &expected {
                        return Err(Failure::new(
                            "dashboard.detail",
                            format!(
                                "instruction {index}: expected {expected:?}; observed {detail:?}"
                            ),
                        ));
                    }
                }
                _ => {
                    return Err(Failure::new(
                        "fleet.observation_shape",
                        format!("instruction {index}: step kind does not match operation"),
                    ));
                }
            }
        }
        Ok(())
    }
}

fn at_ms(op: &Op) -> u32 {
    match op {
        Op::Activity { at_ms, .. }
        | Op::Census { at_ms, .. }
        | Op::Stopped { at_ms, .. }
        | Op::Noise { at_ms, .. }
        | Op::Snapshot { at_ms }
        | Op::Detail { at_ms, .. } => *at_ms,
    }
}

fn classify_snapshot(index: usize, expected: &SnapshotObs, actual: &SnapshotObs) -> Failure {
    let invariant = if expected
        .live
        .iter()
        .chain(&expected.stale)
        .zip(actual.live.iter().chain(&actual.stale))
        .any(|(expected, actual)| expected.life != actual.life || expected.key != actual.key)
    {
        "dashboard.lifetime"
    } else if expected.totals != actual.totals
        || expected.live.len() != actual.live.len()
        || expected.stale.len() != actual.stale.len()
    {
        "dashboard.staleness"
    } else if expected
        .live
        .iter()
        .chain(&expected.stale)
        .zip(actual.live.iter().chain(&actual.stale))
        .any(|(expected, actual)| expected.roster != actual.roster)
    {
        "dashboard.projection"
    } else {
        "dashboard.snapshot-bound"
    };
    Failure::new(
        invariant,
        format!("instruction {index}: expected {expected:?}; observed {actual:?}"),
    )
}

struct Builder {
    ops: Vec<Op>,
    generation: BTreeMap<String, (u16, u16)>,
}

impl Builder {
    fn new() -> Self {
        Self {
            ops: Vec::new(),
            generation: BTreeMap::new(),
        }
    }

    fn next_sequence(&mut self, node: NodeSpec, life: LifeSpec) -> (u16, u16) {
        let entry = self
            .generation
            .entry(format!("{}#{}", node.name(), life.value()))
            .or_insert((7, 0));
        entry.1 = entry.1.wrapping_add(1);
        *entry
    }

    fn activity(
        &mut self,
        node: NodeSpec,
        life: LifeSpec,
        origin: OriginSpec,
        at_ms: u32,
        worker: u8,
        actors: Vec<ActorDelta>,
    ) {
        let (generation, sequence) = self.next_sequence(node, life);
        self.ops.push(Op::Activity {
            node,
            life,
            origin,
            at_ms,
            generation,
            sequence,
            worker,
            interval_ms: 1000,
            actors,
        });
    }

    fn census(
        &mut self,
        node: NodeSpec,
        life: LifeSpec,
        origin: OriginSpec,
        at_ms: u32,
        worker: Option<u8>,
        actors: Vec<ActorInit>,
    ) {
        let (generation, sequence) = self.next_sequence(node, life);
        self.ops.push(Op::Census {
            node,
            life,
            origin,
            at_ms,
            generation,
            sequence,
            worker,
            actors,
        });
    }

    fn stopped(
        &mut self,
        node: NodeSpec,
        life: LifeSpec,
        origin: OriginSpec,
        at_ms: u32,
        actor: ActorSpec,
    ) {
        let (generation, sequence) = self.next_sequence(node, life);
        self.ops.push(Op::Stopped {
            node,
            life,
            origin,
            at_ms,
            generation,
            sequence,
            actor,
        });
    }
}

fn init(
    actor: u8,
    mailbox_depth: u16,
    messages_processed: u32,
    counts: Vec<(u8, u32)>,
) -> ActorInit {
    ActorInit {
        actor: ActorSpec(actor),
        actor_type: actor % 3,
        name: actor,
        mailbox_depth,
        messages_processed,
        message_type: actor,
        poisoned: false,
        counts,
    }
}

fn delta(actor: u8, messages: u16, depth: u16) -> ActorDelta {
    ActorDelta {
        actor: ActorSpec(actor),
        delta: messages,
        mailbox_depth: depth,
        message_type: actor,
        poisoned: false,
    }
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random(seed ^ 0xfe1e_77a1);
    (0..count)
        .map(|program| {
            let mut builder = Builder::new();
            let node0 = NodeSpec(0);
            match program % 4 {
                0 => {
                    builder.census(
                        node0,
                        LifeSpec(1),
                        OriginSpec::Remote,
                        10,
                        Some(0),
                        vec![init(0, 3, 10, vec![(1, 4)]), init(1, 0, 2, vec![])],
                    );
                    builder.activity(
                        node0,
                        LifeSpec(1),
                        OriginSpec::Remote,
                        20,
                        0,
                        vec![delta(0, 5, 4)],
                    );
                    builder.ops.push(Op::Snapshot { at_ms: 30 });
                    builder.census(
                        node0,
                        LifeSpec(2),
                        OriginSpec::Remote,
                        40,
                        Some(0),
                        vec![init(0, 1, 20, vec![(2, 3)])],
                    );
                    // Delayed old-life activity must not resurrect or
                    // contaminate the current generation.
                    builder.activity(
                        node0,
                        LifeSpec(1),
                        OriginSpec::Remote,
                        50,
                        0,
                        vec![delta(0, 9, 9)],
                    );
                    builder.ops.push(Op::Snapshot { at_ms: 60 });
                    builder.ops.push(Op::Detail {
                        node: node0,
                        life: LifeSpec(2),
                        actor: ActorSpec(0),
                        at_ms: 70,
                    });
                    builder.ops.push(Op::Detail {
                        node: node0,
                        life: LifeSpec(2),
                        actor: ActorSpec(2),
                        at_ms: 80,
                    });
                }
                1 => {
                    for node in 0..60 {
                        builder.census(
                            NodeSpec(node),
                            LifeSpec(1),
                            OriginSpec::Remote,
                            node as u32,
                            Some(node % 2),
                            vec![init(node % 4, 0, node as u32, vec![])],
                        );
                    }
                    builder.census(
                        NodeSpec(61),
                        LifeSpec(1),
                        OriginSpec::Orchestrator,
                        70,
                        Some(0),
                        vec![init(0, 0, 1, vec![])],
                    );
                    builder.ops.push(Op::Snapshot {
                        at_ms: LIVE_TTL_MS as u32,
                    });
                    builder.ops.push(Op::Snapshot {
                        at_ms: LIVE_TTL_MS as u32 + 1,
                    });
                    builder.ops.push(Op::Snapshot {
                        at_ms: LIVE_TTL_MS as u32 + 1_000,
                    });
                }
                2 => {
                    builder.census(
                        node0,
                        LifeSpec(1),
                        OriginSpec::Remote,
                        10,
                        Some(0),
                        vec![init(0, 2, 5, vec![(1, 2)]), init(1, 1, 4, vec![(2, 1)])],
                    );
                    // Raw bytes do not decode; malformed JSON fabricates nothing.
                    builder.ops.push(Op::Noise {
                        node: node0,
                        life: LifeSpec(1),
                        origin: OriginSpec::Remote,
                        at_ms: 20,
                        spec: NoiseSpec::BytesRecord,
                    });
                    builder.ops.push(Op::Noise {
                        node: node0,
                        life: LifeSpec(1),
                        origin: OriginSpec::Remote,
                        at_ms: 30,
                        spec: NoiseSpec::MalformedJson,
                    });
                    builder.ops.push(Op::Noise {
                        node: node0,
                        life: LifeSpec(1),
                        origin: OriginSpec::Remote,
                        at_ms: 40,
                        spec: NoiseSpec::SwitchboardNode,
                    });
                    builder.activity(
                        node0,
                        LifeSpec(1),
                        OriginSpec::Remote,
                        50,
                        0,
                        vec![delta(0, 3, 5)],
                    );
                    builder.stopped(node0, LifeSpec(1), OriginSpec::Remote, 60, ActorSpec(1));
                    builder.ops.push(Op::Snapshot { at_ms: 70 });
                    builder.ops.push(Op::Detail {
                        node: node0,
                        life: LifeSpec(1),
                        actor: ActorSpec(1),
                        at_ms: 80,
                    });
                }
                _ => {
                    let mut at = 0u32;
                    let limit = 20 + random.pick(40);
                    for _ in 0..limit {
                        at += 1 + (random.byte() % 15) as u32;
                        let node = NodeSpec(random.byte() % 4);
                        let life = LifeSpec(1 + (random.byte() % 3) as u64);
                        match random.pick(8) {
                            0..=2 => {
                                let actors = (0..1 + random.pick(2))
                                    .map(|_| {
                                        init(
                                            random.byte() % 4,
                                            (random.byte() % 6) as u16,
                                            random.byte() as u32,
                                            vec![(1, random.byte() as u32)],
                                        )
                                    })
                                    .collect();
                                builder.census(
                                    node,
                                    life,
                                    OriginSpec::Remote,
                                    at,
                                    Some(random.byte() % 2),
                                    actors,
                                );
                            }
                            3 | 4 => {
                                let actors = (0..1 + random.pick(2))
                                    .map(|_| {
                                        delta(
                                            random.byte() % 4,
                                            (random.byte() % 7) as u16,
                                            (random.byte() % 6) as u16,
                                        )
                                    })
                                    .collect();
                                builder.activity(
                                    node,
                                    life,
                                    OriginSpec::Remote,
                                    at,
                                    random.byte() % 2,
                                    actors,
                                );
                            }
                            5 => builder.stopped(
                                node,
                                life,
                                OriginSpec::Remote,
                                at,
                                ActorSpec(random.byte() % 4),
                            ),
                            6 => builder.ops.push(Op::Noise {
                                node,
                                life,
                                origin: OriginSpec::Remote,
                                at_ms: at,
                                spec: [
                                    NoiseSpec::SwitchboardNode,
                                    NoiseSpec::HostCpu,
                                    NoiseSpec::ProcessStdout,
                                    NoiseSpec::MalformedRaw,
                                    NoiseSpec::MalformedJson,
                                ][random.pick(5)],
                            }),
                            _ => builder.ops.push(Op::Snapshot { at_ms: at }),
                        }
                    }
                    builder.ops.push(Op::Snapshot { at_ms: at + 1 });
                }
            }
            Case { ops: builder.ops }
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
            if let Step::Snapshot { snapshot } = step {
                for card in snapshot.live.iter_mut().chain(snapshot.stale.iter_mut()) {
                    if card.life > 1 {
                        card.life = 1;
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
    fn late_lifetime_history_is_rejected_and_minimized_with_dependencies() {
        let case = Case {
            ops: vec![
                Op::Census {
                    node: NodeSpec(0),
                    life: LifeSpec(1),
                    origin: OriginSpec::Remote,
                    at_ms: 10,
                    generation: 7,
                    sequence: 1,
                    worker: Some(0),
                    actors: vec![init(0, 1, 1, vec![])],
                },
                Op::Census {
                    node: NodeSpec(0),
                    life: LifeSpec(2),
                    origin: OriginSpec::Remote,
                    at_ms: 20,
                    generation: 7,
                    sequence: 2,
                    worker: Some(0),
                    actors: vec![init(1, 1, 2, vec![])],
                },
                Op::Snapshot { at_ms: 30 },
                Op::Noise {
                    node: NodeSpec(1),
                    life: LifeSpec(1),
                    origin: OriginSpec::Remote,
                    at_ms: 40,
                    spec: NoiseSpec::HostCpu,
                },
            ],
        };
        case.validate().unwrap();
        let failure = inconsistent_lifetime(&case).unwrap_err();
        assert_eq!(failure.invariant, "dashboard.lifetime");
        let saved = crate::fuzz_ir::SavedCase {
            schema_version: 1,
            generator_version: 1,
            seed: 0,
            program: crate::fuzz_ir::Program::Fleet(case.clone()),
        };
        let minimized = crate::fuzz_ir::minimize(&saved, &failure, |candidate| {
            let crate::fuzz_ir::Program::Fleet(case) = &candidate.program else {
                panic!("fleet shrink changed language")
            };
            inconsistent_lifetime(case)
        });
        let crate::fuzz_ir::Program::Fleet(reduced) = minimized.program else {
            panic!("fleet shrink changed language")
        };
        reduced.validate().unwrap();
        assert!(reduced.ops.len() < case.ops.len());
        assert_eq!(
            inconsistent_lifetime(&reduced).unwrap_err().invariant,
            failure.invariant
        );
        let mut no_snapshot = case.clone();
        no_snapshot.ops.remove(2);
        assert!(inconsistent_lifetime(&no_snapshot).is_ok());
    }
}
