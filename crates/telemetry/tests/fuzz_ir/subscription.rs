//! `subscription`: filtered creation snapshots, broadcast live fanout,
//! bounded subscriber queues, explicit drop counters, and the retained suffix.
//! The model declares every published event (including channel declarations)
//! so capacity accounting includes metadata as well as frames.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use telemetry::frame::{
    ChannelContent, ChannelDescriptor, ChannelFilter, SourceFilter, StreamDescriptor, StreamId,
    StreamOrigin, SubscriptionRequest, TelemetryEvent,
};
use telemetry::{
    CatalogSnapshot, ChannelRegistrationError, TelemetryEndpoint, TelemetrySubscription,
};

use super::support::*;
use crate::Failure;

pub const MAX_OPS: usize = 140;
const MAX_SUBS: u8 = 6;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct SubSlot(pub u8);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub stream: StreamSpec,
    pub mux_capacity: u8,
    pub default_subscriber_capacity: u8,
    pub retention_frames: u8,
    pub retention_bytes: u16,
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Register {
        name: Name,
        content: ContentSpec,
    },
    Submit {
        name: Name,
        payload: PayloadSpec,
    },
    Subscribe {
        slot: SubSlot,
        request: RequestSpec,
        capacity: u8,
        retained: bool,
    },
    Drain {
        slot: SubSlot,
    },
    Drop {
        slot: SubSlot,
    },
    Tick,
    Inspect,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub enum EventObs {
    Decl {
        id: u32,
        name: String,
        content: ContentSpec,
    },
    Frame {
        channel: u32,
        position: u64,
        payload: Vec<u8>,
    },
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct StreamObs {
    pub node: String,
    pub life: u64,
    pub origin_remote: bool,
    pub label_absent: bool,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct ChannelObs {
    pub id: u32,
    pub name: String,
    pub content: ContentSpec,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq, Default)]
pub struct SnapshotObs {
    pub streams: Vec<StreamObs>,
    pub channels: Vec<ChannelObs>,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq, Default)]
pub struct Counters {
    pub assigned: u64,
    pub mux_dropped: u64,
    pub drained: u64,
    pub bitbucketed: u64,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq, Default)]
pub struct TickObs {
    pub drained: usize,
    pub delivered: usize,
    pub dropped_for_subscribers: usize,
    pub subscribers: usize,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct SubscriberObs {
    pub id: u64,
    pub name: String,
    pub dropped: u64,
}

#[derive(Clone, Debug, Serialize)]
pub enum Step {
    Register {
        accepted: Option<u32>,
        catalog: Vec<ChannelObs>,
    },
    Submit {
        accepted: bool,
    },
    Subscribe {
        id: u64,
        snapshot: SnapshotObs,
    },
    Drain {
        events: Vec<EventObs>,
    },
    Drop {
        remaining: usize,
    },
    Tick {
        tick: TickObs,
        counters: Counters,
    },
    Inspect {
        catalog: Vec<ChannelObs>,
        counters: Counters,
        subscribers: Vec<SubscriberObs>,
    },
}

#[derive(Debug, Default, Serialize)]
pub struct Observation {
    pub steps: Vec<Step>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
enum EventKind {
    Decl {
        id: u32,
        name: String,
        content: ContentSpec,
    },
    Frame {
        channel: u32,
        position: u64,
        payload: PayloadSpec,
    },
}

#[derive(Clone)]
struct ChannelModel {
    id: u32,
    name: String,
    content: ContentSpec,
}

#[derive(Clone)]
struct SubModel {
    id: u64,
    name: String,
    capacity: usize,
    replay: VecDeque<EventKind>,
    live: VecDeque<EventKind>,
    dropped: u64,
    alive: bool,
}

struct Model {
    stream: StreamSpec,
    default_capacity: usize,
    retention_frames: usize,
    retention_bytes: usize,
    channels: Vec<ChannelModel>,
    queue: VecDeque<(u32, PayloadSpec)>,
    next_channel: u32,
    next_sub: u64,
    counters: Counters,
    retained: VecDeque<EventKind>,
    retained_bytes: usize,
    subs: BTreeMap<SubSlot, SubModel>,
}

fn event_kind_matches(expected: &EventKind, observed: &EventObs) -> bool {
    match (expected, observed) {
        (
            EventKind::Decl { id, name, content },
            EventObs::Decl {
                id: got_id,
                name: got_name,
                content: got_content,
            },
        ) => id == got_id && name == got_name && content == got_content,
        (
            EventKind::Frame {
                channel,
                position,
                payload,
            },
            EventObs::Frame {
                channel: got_channel,
                position: got_position,
                payload: got_payload,
            },
        ) => {
            channel == got_channel
                && position == got_position
                && super::support::payload(*payload) == *got_payload
        }
        _ => false,
    }
}

fn event_kind_text(expected: &EventKind) -> String {
    match expected {
        EventKind::Decl { id, name, content } => format!("Decl({id},{name},{content:?})"),
        EventKind::Frame {
            channel,
            position,
            payload,
        } => {
            format!("Frame(channel={channel},position={position},payload={payload:?})")
        }
    }
}

fn event_obs_text(observed: &EventObs) -> String {
    match observed {
        EventObs::Decl { id, name, content } => format!("Decl({id},{name},{content:?})"),
        EventObs::Frame {
            channel,
            position,
            payload,
        } => {
            format!(
                "Frame(channel={channel},position={position},payload={} bytes)",
                payload.len()
            )
        }
    }
}

impl Model {
    fn new(case: &Case) -> Self {
        Self {
            stream: case.stream,
            default_capacity: case.default_subscriber_capacity.max(1) as usize,
            retention_frames: case.retention_frames as usize,
            retention_bytes: case.retention_bytes as usize,
            channels: Vec::new(),
            queue: VecDeque::new(),
            next_channel: 1,
            next_sub: 1,
            counters: Counters::default(),
            retained: VecDeque::new(),
            retained_bytes: 0,
            subs: BTreeMap::new(),
        }
    }

    fn channel(&self, name: Name) -> Option<&ChannelModel> {
        let wanted = super::support::name(name);
        self.channels.iter().find(|channel| channel.name == wanted)
    }

    fn request(&self, spec: RequestSpec) -> SubscriptionRequest {
        let sources = match spec.source {
            SourceSpec::All => SourceFilter::All,
            SourceSpec::Remote => SourceFilter::Origin(StreamOrigin::RemoteNode),
            SourceSpec::Orchestrator => SourceFilter::Origin(StreamOrigin::Orchestrator),
            SourceSpec::Bootstrap => SourceFilter::Origin(StreamOrigin::Bootstrap),
            SourceSpec::NodeSelf => {
                SourceFilter::Node(telemetry::frame::NodeId::new(node_name(self.stream.node)))
            }
            SourceSpec::NodeOther => SourceFilter::Node(telemetry::frame::NodeId::new(node_name(
                self.stream.node + 1,
            ))),
            SourceSpec::StreamSelf => SourceFilter::Stream(self.stream.id()),
            SourceSpec::StreamOtherLife => SourceFilter::Stream(StreamId::new(
                node_name(self.stream.node),
                telemetry::frame::Lifetime(self.stream.life + 1),
            )),
        };
        let channels = match spec.channel {
            ChanSpec::All => ChannelFilter::All,
            ChanSpec::Name(name) => ChannelFilter::Name(super::support::name(name).to_owned()),
            ChanSpec::Prefix(value) => {
                ChannelFilter::Prefix(super::support::prefix(value).to_owned())
            }
            ChanSpec::Content(class) => ChannelFilter::Content(match class {
                ContentClass::Bytes => telemetry::frame::ChannelContentKind::Bytes,
                ContentClass::Text => telemetry::frame::ChannelContentKind::TextStream,
                ContentClass::Json => telemetry::frame::ChannelContentKind::JsonRecord,
                ContentClass::MessagePack => {
                    telemetry::frame::ChannelContentKind::MessagePackRecord
                }
            }),
        };
        SubscriptionRequest { sources, channels }
    }

    fn source_matches(&self, source: SourceSpec) -> bool {
        match source {
            SourceSpec::All
            | SourceSpec::Remote
            | SourceSpec::NodeSelf
            | SourceSpec::StreamSelf => true,
            SourceSpec::Orchestrator
            | SourceSpec::Bootstrap
            | SourceSpec::NodeOther
            | SourceSpec::StreamOtherLife => false,
        }
    }

    fn channel_matches(&self, channel: &ChannelModel, spec: ChanSpec) -> bool {
        match spec {
            ChanSpec::All => true,
            ChanSpec::Name(name) => channel.name == super::support::name(name),
            ChanSpec::Prefix(value) => channel.name.starts_with(super::support::prefix(value)),
            ChanSpec::Content(class) => match class {
                ContentClass::Bytes => channel.content == ContentSpec::Bytes,
                ContentClass::Text => channel.content == ContentSpec::Text,
                ContentClass::Json => matches!(channel.content, ContentSpec::Json { .. }),
                ContentClass::MessagePack => {
                    matches!(channel.content, ContentSpec::MessagePack { .. })
                }
            },
        }
    }

    fn snapshot(&self, spec: RequestSpec) -> SnapshotObs {
        let channels = if self.source_matches(spec.source) {
            self.channels
                .iter()
                .filter(|channel| self.channel_matches(channel, spec.channel))
                .map(|channel| ChannelObs {
                    id: channel.id,
                    name: channel.name.clone(),
                    content: channel.content,
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let include_stream = self.source_matches(spec.source)
            && (!channels.is_empty() || matches!(spec.channel, ChanSpec::All));
        SnapshotObs {
            streams: if include_stream {
                vec![StreamObs {
                    node: node_name(self.stream.node),
                    life: self.stream.life,
                    origin_remote: true,
                    label_absent: true,
                }]
            } else {
                Vec::new()
            },
            channels,
        }
    }

    fn publish(&mut self, event: EventKind) -> (usize, usize, usize) {
        let mut delivered = 0;
        let mut dropped = 0;
        let mut subscribers = 0;
        for sub in self.subs.values_mut().filter(|sub| sub.alive) {
            subscribers += 1;
            if sub.live.len() < sub.capacity {
                sub.live.push_back(event.clone());
                delivered += 1;
            } else {
                sub.dropped += 1;
                dropped += 1;
            }
        }
        (delivered, dropped, subscribers)
    }

    fn register(&mut self, name: Name, content: ContentSpec) -> Result<(u32, bool), String> {
        let wanted = super::support::name(name);
        if let Some(existing) = self.channels.iter().find(|channel| channel.name == wanted) {
            return if existing.content == content {
                Ok((existing.id, false))
            } else {
                Err("conflicting registration".into())
            };
        }
        let id = self.next_channel;
        self.next_channel += 1;
        self.channels.push(ChannelModel {
            id,
            name: wanted.to_owned(),
            content,
        });
        self.publish(EventKind::Decl {
            id,
            name: wanted.to_owned(),
            content,
        });
        Ok((id, true))
    }

    fn submit(
        &mut self,
        name: Name,
        payload: PayloadSpec,
        mux_capacity: usize,
    ) -> Result<bool, String> {
        let id = self
            .channel(name)
            .ok_or("submit uses an unregistered channel")?
            .id;
        if self.queue.len() < mux_capacity {
            self.queue.push_back((id, payload));
            Ok(true)
        } else {
            self.counters.mux_dropped += 1;
            Ok(false)
        }
    }

    fn subscribe(
        &mut self,
        slot: SubSlot,
        spec: RequestSpec,
        capacity: u8,
        retained: bool,
    ) -> SubModel {
        let id = self.next_sub;
        self.next_sub += 1;
        let all = spec.source == SourceSpec::All && spec.channel == ChanSpec::All;
        let capacity = if !retained && all {
            capacity.max(1) as usize
        } else {
            self.default_capacity
        };
        let model = SubModel {
            id,
            name: format!("sub-{}", slot.0),
            capacity,
            replay: if retained {
                self.retained.clone()
            } else {
                VecDeque::new()
            },
            live: VecDeque::new(),
            dropped: 0,
            alive: true,
        };
        self.subs.insert(slot, model.clone());
        model
    }

    fn drain(&mut self, slot: SubSlot) -> Option<Vec<EventKind>> {
        let sub = self.subs.get_mut(&slot)?;
        if !sub.alive {
            return None;
        }
        let mut events = Vec::new();
        events.extend(sub.replay.drain(..));
        events.extend(sub.live.drain(..));
        Some(events)
    }

    fn drop_sub(&mut self, slot: SubSlot) -> Option<usize> {
        let sub = self.subs.get_mut(&slot)?;
        if !sub.alive {
            return None;
        }
        sub.alive = false;
        Some(self.subs.values().filter(|sub| sub.alive).count())
    }

    fn tick(&mut self) -> TickObs {
        let drained = self.queue.len();
        let mut frames = VecDeque::new();
        for (channel, payload) in self.queue.drain(..) {
            frames.push_back(EventKind::Frame {
                channel,
                position: self.counters.assigned,
                payload,
            });
            self.counters.assigned += 1;
        }
        self.counters.drained += drained as u64;
        if self.retention_frames > 0 && self.retention_bytes > 0 {
            for event in &frames {
                let EventKind::Frame { payload, .. } = event else {
                    continue;
                };
                let bytes = super::support::payload(*payload).len();
                while !self.retained.is_empty()
                    && (self.retained.len() >= self.retention_frames
                        || bytes > self.retention_bytes.saturating_sub(self.retained_bytes))
                {
                    if let Some(EventKind::Frame { payload, .. }) = self.retained.pop_front() {
                        self.retained_bytes -= super::support::payload(payload).len();
                    }
                }
                if bytes <= self.retention_bytes {
                    self.retained_bytes += bytes;
                    self.retained.push_back(event.clone());
                }
            }
        }
        let mut delivered = 0;
        let mut dropped = 0;
        let mut subscribers = 0;
        for event in frames {
            let (event_delivered, event_dropped, event_subscribers) = self.publish(event);
            delivered += event_delivered;
            dropped += event_dropped;
            subscribers = event_subscribers;
        }
        if subscribers == 0 {
            let retained = self.retained.len().min(drained);
            self.counters.bitbucketed += (drained - retained) as u64;
        }
        TickObs {
            drained,
            delivered,
            dropped_for_subscribers: dropped,
            subscribers,
        }
    }

    fn subscriber_obs(&self) -> Vec<SubscriberObs> {
        let mut subscribers = self
            .subs
            .values()
            .filter(|sub| sub.alive)
            .map(|sub| SubscriberObs {
                id: sub.id,
                name: sub.name.clone(),
                dropped: sub.dropped,
            })
            .collect::<Vec<_>>();
        subscribers.sort_by_key(|subscriber| subscriber.id);
        subscribers
    }
}

fn content_spec(content: &ChannelContent) -> ContentSpec {
    match content {
        ChannelContent::Bytes => ContentSpec::Bytes,
        ChannelContent::TextStream => ContentSpec::Text,
        ChannelContent::JsonRecord { schema } => ContentSpec::Json {
            schema: schema
                .as_deref()
                .and_then(|value| value.strip_prefix("schema-"))
                .and_then(|value| value.parse().ok())
                .unwrap_or(0),
        },
        ChannelContent::MessagePackRecord { schema } => ContentSpec::MessagePack {
            schema: schema
                .as_deref()
                .and_then(|value| value.strip_prefix("schema-"))
                .and_then(|value| value.parse().ok())
                .unwrap_or(0),
        },
    }
}

fn catalog_obs(snapshot: &CatalogSnapshot) -> Vec<ChannelObs> {
    snapshot
        .channels
        .values()
        .map(|descriptor| ChannelObs {
            id: descriptor.id.0,
            name: descriptor.name.clone(),
            content: content_spec(&descriptor.content),
        })
        .collect()
}

fn snapshot_obs(snapshot: &telemetry::TelemetrySnapshot) -> SnapshotObs {
    SnapshotObs {
        streams: snapshot
            .streams
            .iter()
            .map(|descriptor: &StreamDescriptor| StreamObs {
                node: descriptor.stream.node.to_string(),
                life: descriptor.stream.life.0,
                origin_remote: descriptor.origin == StreamOrigin::RemoteNode,
                label_absent: descriptor.label.is_none(),
            })
            .collect(),
        channels: snapshot
            .channels
            .iter()
            .map(|descriptor: &ChannelDescriptor| ChannelObs {
                id: descriptor.id.0,
                name: descriptor.name.clone(),
                content: content_spec(&descriptor.content),
            })
            .collect(),
    }
}

fn event_obs(event: TelemetryEvent, stream: StreamSpec) -> Result<EventObs, Failure> {
    match event {
        TelemetryEvent::ChannelDeclared(descriptor) => {
            if descriptor.stream != stream.id() {
                return Err(Failure::new(
                    "subscription.payload",
                    "declaration changed stream",
                ));
            }
            Ok(EventObs::Decl {
                id: descriptor.id.0,
                name: descriptor.name,
                content: content_spec(&descriptor.content),
            })
        }
        TelemetryEvent::Frame(delivery) => {
            if delivery.channel.stream != stream.id() {
                return Err(Failure::new("subscription.payload", "frame changed stream"));
            }
            Ok(EventObs::Frame {
                channel: delivery.channel.channel.0,
                position: delivery.position.0,
                payload: delivery.payload,
            })
        }
        TelemetryEvent::StreamDeclared(_) => Err(Failure::new(
            "subscription.registration",
            "unexpected StreamDeclared",
        )),
        TelemetryEvent::StreamEnded(_) => Err(Failure::new(
            "subscription.registration",
            "unexpected StreamEnded",
        )),
    }
}

fn counters(endpoint: &TelemetryEndpoint) -> Counters {
    Counters {
        assigned: endpoint.assigned(),
        mux_dropped: endpoint.mux_dropped(),
        drained: endpoint.drained(),
        bitbucketed: endpoint.bitbucketed(),
    }
}

fn tick_obs(tick: telemetry::EndpointTick) -> TickObs {
    TickObs {
        drained: tick.drained,
        delivered: tick.delivered,
        dropped_for_subscribers: tick.dropped_for_subscribers,
        subscribers: tick.subscribers,
    }
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.len() > MAX_OPS {
            return Err(format!("at most {MAX_OPS} instructions"));
        }
        if self.mux_capacity == 0 || self.mux_capacity > 4 {
            return Err("mux capacity outside 1..=4".into());
        }
        if self.default_subscriber_capacity == 0 || self.default_subscriber_capacity > 4 {
            return Err("default subscriber capacity outside 1..=4".into());
        }
        if self.retention_frames > 4 || self.retention_bytes > 32 {
            return Err("retention bound exceeded".into());
        }
        let mut model = Model::new(self);
        let mut slots = std::collections::BTreeSet::new();
        for (index, op) in self.ops.iter().enumerate() {
            match op {
                Op::Register { name, content } => {
                    if name.0 as usize >= NAME_COUNT as usize {
                        return Err(format!("instruction {index}: name outside fixture"));
                    }
                    if let ContentSpec::Json { schema } | ContentSpec::MessagePack { schema } =
                        content
                        && *schema > 1
                    {
                        return Err(format!("instruction {index}: schema outside fixture"));
                    }
                    let _ = model.register(*name, *content);
                }
                Op::Submit { name, payload } => {
                    model
                        .submit(*name, *payload, self.mux_capacity as usize)
                        .map_err(|error| format!("instruction {index}: {error}"))?;
                }
                Op::Subscribe {
                    slot,
                    request,
                    capacity,
                    retained,
                } => {
                    if slot.0 >= MAX_SUBS {
                        return Err(format!(
                            "instruction {index}: subscription slot outside fixture"
                        ));
                    }
                    if !slots.insert(*slot) {
                        return Err(format!("instruction {index}: subscription slot reused"));
                    }
                    if *capacity == 0 || *capacity > 4 {
                        return Err(format!(
                            "instruction {index}: subscription capacity outside 1..=4"
                        ));
                    }
                    let _ = Self::validate_request(*request, index)?;
                    model.subscribe(*slot, *request, *capacity, *retained);
                }
                Op::Drain { slot } => {
                    if model.drain(*slot).is_none() {
                        return Err(format!(
                            "instruction {index}: drain of an absent subscription"
                        ));
                    }
                }
                Op::Drop { slot } => {
                    if model.drop_sub(*slot).is_none() {
                        return Err(format!(
                            "instruction {index}: drop of an absent subscription"
                        ));
                    }
                }
                Op::Tick => {
                    model.tick();
                }
                Op::Inspect => {}
            }
        }
        Ok(())
    }

    fn validate_request(request: RequestSpec, index: usize) -> Result<(), String> {
        if let ChanSpec::Name(name) = request.channel
            && name.0 as usize >= NAME_COUNT as usize
        {
            return Err(format!("instruction {index}: filter name outside fixture"));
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
        if self.retention_frames > 1 {
            let mut reduced = self.clone();
            reduced.retention_frames = 1;
            if reduced.validate().is_ok() {
                result.push(reduced);
            }
        }
        result
    }

    pub fn execute(&self) -> Result<Observation, Failure> {
        self.validate()
            .map_err(|error| Failure::new("subscription.invalid_case", error))?;
        let observation = self.run()?;
        self.check(&observation)
            .map_err(|failure| failure.with_observation(&observation))?;
        Ok(observation)
    }

    fn create_endpoint(&self) -> TelemetryEndpoint {
        TelemetryEndpoint::with_capacity(
            self.stream.id(),
            self.mux_capacity as usize,
            self.default_subscriber_capacity as usize,
        )
        .with_retention(
            self.retention_frames as usize,
            self.retention_bytes as usize,
        )
    }

    fn run(&self) -> Result<Observation, Failure> {
        let endpoint = self.create_endpoint();
        let producer = endpoint.producer();
        let mut model = Model::new(self);
        let mut subscriptions: BTreeMap<SubSlot, TelemetrySubscription> = BTreeMap::new();
        let mut observation = Observation::default();
        for op in &self.ops {
            let step = match op {
                Op::Register { name, content } => {
                    let _ = model.register(*name, *content);
                    let accepted = match producer
                        .try_register_channel(super::support::name(*name), content.content())
                    {
                        Ok(id) => Some(id.0),
                        Err(ChannelRegistrationError::ConflictingName { .. }) => None,
                    };
                    Step::Register {
                        accepted,
                        catalog: catalog_obs(&endpoint.catalog_snapshot()),
                    }
                }
                Op::Submit { name, payload } => {
                    let _ = model.submit(*name, *payload, self.mux_capacity as usize);
                    let id = model
                        .channel(*name)
                        .expect("validated submission channel")
                        .id;
                    let accepted =
                        producer.submit_bytes(channel(id), super::support::payload(*payload));
                    Step::Submit { accepted }
                }
                Op::Subscribe {
                    slot,
                    request,
                    capacity,
                    retained,
                } => {
                    let expected = model.subscribe(*slot, *request, *capacity, *retained);
                    let subscription = if *retained {
                        endpoint
                            .subscribe_retained(format!("sub-{}", slot.0), model.request(*request))
                    } else if request.source == SourceSpec::All && request.channel == ChanSpec::All
                    {
                        endpoint.subscribe_all_with_capacity(
                            format!("sub-{}", slot.0),
                            (*capacity).max(1) as usize,
                        )
                    } else {
                        endpoint.subscribe(format!("sub-{}", slot.0), model.request(*request))
                    };
                    let _ = expected;
                    let id = subscription.id().0;
                    let snapshot = snapshot_obs(subscription.snapshot());
                    subscriptions.insert(*slot, subscription);
                    Step::Subscribe { id, snapshot }
                }
                Op::Drain { slot } => {
                    let _ = model.drain(*slot).ok_or_else(|| {
                        Failure::new("subscription.invalid_case", "drain of absent subscription")
                    })?;
                    let subscription = subscriptions.get(slot).ok_or_else(|| {
                        Failure::new("subscription.invalid_case", "drain of dropped subscription")
                    })?;
                    let events = subscription
                        .drain_available()
                        .into_iter()
                        .map(|event| event_obs(event, self.stream))
                        .collect::<Result<Vec<_>, _>>()?;
                    Step::Drain { events }
                }
                Op::Drop { slot } => {
                    let _ = model.drop_sub(*slot).ok_or_else(|| {
                        Failure::new("subscription.invalid_case", "drop of absent subscription")
                    })?;
                    drop(subscriptions.remove(slot));
                    Step::Drop {
                        remaining: endpoint.subscriber_count(),
                    }
                }
                Op::Tick => {
                    let _ = model.tick();
                    Step::Tick {
                        tick: tick_obs(endpoint.tick()),
                        counters: counters(&endpoint),
                    }
                }
                Op::Inspect => Step::Inspect {
                    catalog: catalog_obs(&endpoint.catalog_snapshot()),
                    counters: counters(&endpoint),
                    subscribers: endpoint
                        .subscriber_snapshots()
                        .into_iter()
                        .map(|snapshot| SubscriberObs {
                            id: snapshot.id.0,
                            name: snapshot.name,
                            dropped: snapshot.dropped,
                        })
                        .collect(),
                },
            };
            observation.steps.push(step);
        }
        Ok(observation)
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        if observation.steps.len() != self.ops.len() {
            return Err(Failure::new(
                "subscription.observation_shape",
                "step count does not match program",
            ));
        }
        let mut model = Model::new(self);
        for (index, (op, step)) in self.ops.iter().zip(&observation.steps).enumerate() {
            match (op, step) {
                (Op::Register { name, content }, Step::Register { accepted, catalog }) => {
                    let expected = model.register(*name, *content).ok().map(|(id, _)| id);
                    if *accepted != expected {
                        return Err(Failure::new(
                            "subscription.registration",
                            format!(
                                "instruction {index}: expected {expected:?}; observed {accepted:?}"
                            ),
                        ));
                    }
                    if *catalog != catalog_obs_model(&model) {
                        return Err(Failure::new(
                            "subscription.registration",
                            format!("instruction {index}: catalog mutation"),
                        ));
                    }
                }
                (Op::Submit { name, payload }, Step::Submit { accepted }) => {
                    let expected = model
                        .submit(*name, *payload, self.mux_capacity as usize)
                        .map_err(|error| Failure::new("subscription.invalid_case", error))?;
                    if *accepted != expected {
                        return Err(Failure::new(
                            "subscription.position",
                            format!(
                                "instruction {index}: expected accepted={expected}; observed {accepted}"
                            ),
                        ));
                    }
                }
                (
                    Op::Subscribe {
                        slot,
                        request,
                        capacity,
                        retained,
                    },
                    Step::Subscribe { id, snapshot },
                ) => {
                    let expected = model.subscribe(*slot, *request, *capacity, *retained);
                    if *id != expected.id {
                        return Err(Failure::new(
                            "subscription.snapshot-filter",
                            format!(
                                "instruction {index}: expected id {}; observed {id}",
                                expected.id
                            ),
                        ));
                    }
                    let expected_snapshot = model.snapshot(*request);
                    if *snapshot != expected_snapshot {
                        return Err(Failure::new(
                            "subscription.snapshot-filter",
                            format!(
                                "instruction {index}: expected {expected_snapshot:?}; observed {snapshot:?}"
                            ),
                        ));
                    }
                }
                (Op::Drain { slot }, Step::Drain { events }) => {
                    let expected = model.drain(*slot).ok_or_else(|| {
                        Failure::new("subscription.invalid_case", "drain of absent subscription")
                    })?;
                    if events.len() != expected.len()
                        || !expected
                            .iter()
                            .zip(events)
                            .all(|(expected, observed)| event_kind_matches(expected, observed))
                    {
                        let invariant = if expected.iter().zip(events).any(|(expected, observed)| {
                            match expected {
                                EventKind::Frame { position, .. } => matches!(
                                    observed,
                                    EventObs::Frame { position: got, .. } if got != position
                                ),
                                _ => false,
                            }
                        }) {
                            "subscription.position"
                        } else if expected.iter().zip(events).any(|(expected, observed)| {
                            let EventKind::Frame { payload, .. } = expected else { return false };
                            matches!(observed, EventObs::Frame { payload: got, .. } if *got != super::support::payload(*payload))
                        }) {
                            "subscription.payload"
                        } else {
                            "subscription.live-fanout"
                        };
                        return Err(Failure::new(
                            invariant,
                            format!(
                                "instruction {index}: expected {}, observed {} events: {:?} vs {:?}",
                                expected.len(),
                                events.len(),
                                expected.iter().map(event_kind_text).collect::<Vec<_>>(),
                                events.iter().map(event_obs_text).collect::<Vec<_>>()
                            ),
                        ));
                    }
                }
                (Op::Drop { slot }, Step::Drop { remaining }) => {
                    let expected = model.drop_sub(*slot).ok_or_else(|| {
                        Failure::new("subscription.invalid_case", "drop of absent subscription")
                    })?;
                    if *remaining != expected {
                        return Err(Failure::new(
                            "subscription.slow-subscriber",
                            format!(
                                "instruction {index}: expected {expected} remaining; observed {remaining}"
                            ),
                        ));
                    }
                }
                (Op::Tick, Step::Tick { tick, counters }) => {
                    let expected = model.tick();
                    if *tick != expected {
                        return Err(Failure::new(
                            "subscription.slow-subscriber",
                            format!(
                                "instruction {index}: expected {expected:?}; observed {tick:?}"
                            ),
                        ));
                    }
                    if *counters != model.counters {
                        return Err(Failure::new(
                            "subscription.retention",
                            format!(
                                "instruction {index}: expected {:?}; observed {counters:?}",
                                model.counters
                            ),
                        ));
                    }
                }
                (
                    Op::Inspect,
                    Step::Inspect {
                        catalog,
                        counters,
                        subscribers,
                    },
                ) => {
                    if *catalog != catalog_obs_model(&model) {
                        return Err(Failure::new(
                            "subscription.registration",
                            "catalog mismatch",
                        ));
                    }
                    if *counters != model.counters {
                        return Err(Failure::new(
                            "subscription.retention",
                            format!("expected {:?}; observed {counters:?}", model.counters),
                        ));
                    }
                    if *subscribers != model.subscriber_obs() {
                        return Err(Failure::new(
                            "subscription.slow-subscriber",
                            format!(
                                "expected {:?}; observed {subscribers:?}",
                                model.subscriber_obs()
                            ),
                        ));
                    }
                }
                _ => {
                    return Err(Failure::new(
                        "subscription.observation_shape",
                        format!("instruction {index}: step kind does not match operation"),
                    ));
                }
            }
        }
        Ok(())
    }
}

fn catalog_obs_model(model: &Model) -> Vec<ChannelObs> {
    model
        .channels
        .iter()
        .map(|channel| ChannelObs {
            id: channel.id,
            name: channel.name.clone(),
            content: channel.content,
        })
        .collect()
}

struct Builder {
    case: Case,
    model: Model,
    next_slot: u8,
}

impl Builder {
    fn new(
        stream: StreamSpec,
        mux_capacity: u8,
        default_subscriber_capacity: u8,
        retention_frames: u8,
        retention_bytes: u16,
    ) -> Self {
        let case = Case {
            stream,
            mux_capacity,
            default_subscriber_capacity,
            retention_frames,
            retention_bytes,
            ops: Vec::new(),
        };
        let model = Model::new(&case);
        Self {
            case,
            model,
            next_slot: 0,
        }
    }

    fn push(&mut self, op: Op) {
        match &op {
            Op::Register { name, content } => {
                let _ = self.model.register(*name, *content);
            }
            Op::Submit { name, payload } => {
                let _ = self
                    .model
                    .submit(*name, *payload, self.case.mux_capacity as usize);
            }
            Op::Subscribe {
                slot,
                request,
                capacity,
                retained,
            } => {
                let _ = self.model.subscribe(*slot, *request, *capacity, *retained);
            }
            Op::Drain { slot } => {
                let _ = self.model.drain(*slot);
            }
            Op::Drop { slot } => {
                let _ = self.model.drop_sub(*slot);
            }
            Op::Tick => {
                let _ = self.model.tick();
            }
            Op::Inspect => {}
        }
        self.case.ops.push(op);
    }

    fn alive_slots(&self) -> Vec<SubSlot> {
        self.model
            .subs
            .iter()
            .filter(|(_, sub)| sub.alive)
            .map(|(slot, _)| *slot)
            .collect()
    }

    fn subscribe_new(
        &mut self,
        request: RequestSpec,
        retained: bool,
        capacity: u8,
    ) -> Option<SubSlot> {
        if self.next_slot >= MAX_SUBS {
            return None;
        }
        let slot = SubSlot(self.next_slot);
        self.next_slot += 1;
        self.push(Op::Subscribe {
            slot,
            request,
            capacity,
            retained,
        });
        Some(slot)
    }

    fn subscribe(&mut self, request: RequestSpec, retained: bool, capacity: u8) {
        let _ = self.subscribe_new(request, retained, capacity);
    }
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random(seed ^ 0x5ab5_c21b);
    (0..count)
        .map(|program| {
            let stream = StreamSpec {
                node: random.byte() % 3,
                life: 1 + (program as u64 % 3),
            };
            let mut builder = if program == 0 {
                // Stable pressure/retention boundary cases for every campaign.
                Builder::new(stream, 2, 2, 2, 12)
            } else {
                Builder::new(
                    stream,
                    1 + (random.pick(3) as u8),
                    1 + (random.pick(3) as u8),
                    random.pick(4) as u8,
                    [0, 5, 12, 24, 32][random.pick(5)],
                )
            };
            let a = Name(0);
            let b = Name(1);
            builder.push(Op::Register {
                name: a,
                content: ContentSpec::Text,
            });
            builder.push(Op::Submit {
                name: a,
                payload: PayloadSpec(1),
            });
            builder.push(Op::Tick);
            builder.subscribe(
                RequestSpec {
                    source: SourceSpec::All,
                    channel: ChanSpec::All,
                },
                false,
                2,
            );
            builder.push(Op::Register {
                name: a,
                content: ContentSpec::Text,
            });
            builder.push(Op::Drain { slot: SubSlot(0) });
            builder.push(Op::Register {
                name: b,
                content: ContentSpec::Json { schema: 1 },
            });
            builder.subscribe(
                RequestSpec {
                    source: SourceSpec::All,
                    channel: ChanSpec::Name(a),
                },
                false,
                1,
            );
            builder.push(Op::Submit {
                name: b,
                payload: PayloadSpec(3),
            });
            builder.push(Op::Tick);
            builder.push(Op::Drain { slot: SubSlot(1) });
            if program % 3 == 0 {
                builder.push(Op::Submit {
                    name: b,
                    payload: PayloadSpec(6),
                });
                builder.push(Op::Submit {
                    name: b,
                    payload: PayloadSpec(4),
                });
                builder.push(Op::Tick);
                if let Some(slot) = builder.subscribe_new(
                    RequestSpec {
                        source: SourceSpec::All,
                        channel: ChanSpec::Content(ContentClass::Json),
                    },
                    true,
                    1,
                ) {
                    builder.push(Op::Drain { slot });
                }
            }
            if let Some(slow) = builder.subscribe_new(
                RequestSpec {
                    source: SourceSpec::All,
                    channel: ChanSpec::All,
                },
                false,
                1,
            ) {
                builder.push(Op::Submit {
                    name: b,
                    payload: PayloadSpec(5),
                });
                builder.push(Op::Submit {
                    name: b,
                    payload: PayloadSpec(7),
                });
                builder.push(Op::Tick);
                builder.push(Op::Drain { slot: slow });
                if let Some(first) = builder.alive_slots().first().copied() {
                    builder.push(Op::Drain { slot: first });
                }
            }
            let limit = 30 + random.pick(70);
            for _ in 0..limit {
                let op = match random.pick(12) {
                    0 | 1 | 2 => {
                        let name = Name((random.byte() % 2) as u8);
                        let existing = builder.model.channel(name).map(|channel| channel.content);
                        let content = match random.pick(4) {
                            0 => ContentSpec::Bytes,
                            1 => ContentSpec::Text,
                            2 => ContentSpec::Json {
                                schema: (random.byte() % 2),
                            },
                            _ => ContentSpec::MessagePack {
                                schema: (random.byte() % 2),
                            },
                        };
                        if random.pick(3) == 0 {
                            Op::Register {
                                name,
                                content: existing.unwrap_or(content),
                            }
                        } else {
                            Op::Register { name, content }
                        }
                    }
                    3 | 4 => {
                        let name = Name((random.byte() % 2) as u8);
                        Op::Submit {
                            name,
                            payload: PayloadSpec(random.byte() % PAYLOAD_COUNT),
                        }
                    }
                    5 => {
                        if builder.next_slot < MAX_SUBS {
                            let request = RequestSpec {
                                source: [
                                    SourceSpec::All,
                                    SourceSpec::Remote,
                                    SourceSpec::Orchestrator,
                                    SourceSpec::NodeSelf,
                                    SourceSpec::StreamOtherLife,
                                ][random.pick(5)],
                                channel: match random.pick(6) {
                                    0 => ChanSpec::All,
                                    1 => ChanSpec::Name(Name((random.byte() % 2) as u8)),
                                    2 => ChanSpec::Prefix(random.byte()),
                                    3 => ChanSpec::Content(ContentClass::Text),
                                    4 => ChanSpec::Content(ContentClass::Json),
                                    _ => ChanSpec::Content(ContentClass::Bytes),
                                },
                            };
                            let retained = random.pick(3) == 0;
                            let capacity = 1 + (random.byte() % 4);
                            builder.subscribe(request, retained, capacity);
                        }
                        Op::Tick
                    }
                    6 | 7 => {
                        let alive = builder.alive_slots();
                        if alive.is_empty() {
                            Op::Tick
                        } else {
                            Op::Drain {
                                slot: alive[random.pick(alive.len())],
                            }
                        }
                    }
                    8 => {
                        let alive = builder.alive_slots();
                        if alive.is_empty() {
                            Op::Inspect
                        } else {
                            Op::Drop {
                                slot: alive[random.pick(alive.len())],
                            }
                        }
                    }
                    9 | 10 => Op::Tick,
                    _ => Op::Inspect,
                };
                builder.push(op);
            }
            builder.push(Op::Inspect);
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
            if let Step::Drain { events } = step {
                for event in events.iter_mut() {
                    if let EventObs::Frame { payload, .. } = event
                        && !payload.is_empty()
                    {
                        payload.push(0xee);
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
    fn corrupted_payload_history_is_rejected_and_minimized_with_dependencies() {
        let case = Case {
            stream: StreamSpec { node: 0, life: 1 },
            mux_capacity: 2,
            default_subscriber_capacity: 2,
            retention_frames: 2,
            retention_bytes: 16,
            ops: vec![
                Op::Register {
                    name: Name(0),
                    content: ContentSpec::Text,
                },
                Op::Subscribe {
                    slot: SubSlot(0),
                    request: RequestSpec {
                        source: SourceSpec::All,
                        channel: ChanSpec::All,
                    },
                    capacity: 2,
                    retained: false,
                },
                Op::Submit {
                    name: Name(0),
                    payload: PayloadSpec(1),
                },
                Op::Tick,
                Op::Drain { slot: SubSlot(0) },
                Op::Inspect,
            ],
        };
        case.validate().unwrap();
        let failure = inconsistent_payload(&case).unwrap_err();
        assert_eq!(failure.invariant, "subscription.payload");
        let saved = crate::SavedCase {
            schema_version: 1,
            generator_version: 1,
            seed: 0,
            program: crate::Program::Subscription(case.clone()),
        };
        let minimized = crate::minimize(&saved, &failure, |candidate| {
            let crate::Program::Subscription(case) = &candidate.program else {
                panic!("subscription shrink changed language")
            };
            inconsistent_payload(case)
        });
        let crate::Program::Subscription(reduced) = minimized.program else {
            panic!("subscription shrink changed language")
        };
        reduced.validate().unwrap();
        assert!(reduced.ops.len() < case.ops.len());
        assert_eq!(
            inconsistent_payload(&reduced).unwrap_err().invariant,
            failure.invariant
        );
        for prerequisite in [0, 1] {
            let mut invalid = case.clone();
            invalid.ops.remove(prerequisite);
            assert!(
                invalid.validate().is_err(),
                "removed prerequisite {prerequisite} remained valid"
            );
        }
    }
}
