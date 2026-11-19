//! `catalog`: registration identity plus the bounded mux queue and its
//! stream-wide position counter. No subscribers exist in this language, so a
//! tick proves drain/no-subscriber accounting without mixing in fanout.

use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use telemetry::frame::StreamOrigin;
use telemetry::{CatalogSnapshot, ChannelRegistrationError, TelemetryEndpoint};

use super::support::*;
use crate::Failure;

pub const MAX_OPS: usize = 96;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub stream: StreamSpec,
    pub mux_capacity: u8,
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Register { name: Name, content: ContentSpec },
    Submit { name: Name, payload: PayloadSpec },
    Tick,
    Inspect,
}

#[derive(Clone, Debug, Serialize)]
pub enum Step {
    Register {
        result: RegResult,
        catalog: CatalogObs,
    },
    Submit {
        accepted: bool,
    },
    Tick {
        tick: TickObs,
        counters: Counters,
    },
    Inspect {
        catalog: CatalogObs,
        counters: Counters,
    },
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
pub enum RegResult {
    Accepted(u32),
    Conflict,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct CatalogObs {
    pub stream_ok: bool,
    pub origin_remote: bool,
    pub label_absent: bool,
    pub channels: Vec<ChannelObs>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct ChannelObs {
    pub id: u32,
    pub name: String,
    pub content: ContentSpec,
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

#[derive(Debug, Default, Serialize)]
pub struct Observation {
    pub steps: Vec<Step>,
}

#[derive(Clone)]
struct ChannelModel {
    id: u32,
    name: String,
    content: ContentSpec,
}

struct Model {
    capacity: usize,
    channels: Vec<ChannelModel>,
    queue: VecDeque<(u32, PayloadSpec)>,
    next_id: u32,
    counters: Counters,
}

impl Model {
    fn new(case: &Case) -> Self {
        Self {
            capacity: case.mux_capacity.max(1) as usize,
            channels: Vec::new(),
            queue: VecDeque::new(),
            next_id: 1,
            counters: Counters::default(),
        }
    }

    fn channel(&self, name: Name) -> Option<&ChannelModel> {
        let wanted = super::support::name(name);
        self.channels.iter().find(|channel| channel.name == wanted)
    }

    fn register(&mut self, name: Name, content: ContentSpec) -> Result<u32, ()> {
        let wanted = super::support::name(name);
        if let Some(existing) = self.channels.iter().find(|channel| channel.name == wanted) {
            return if existing.content == content {
                Ok(existing.id)
            } else {
                Err(())
            };
        }
        let id = self.next_id;
        self.next_id += 1;
        self.channels.push(ChannelModel {
            id,
            name: wanted.to_owned(),
            content,
        });
        Ok(id)
    }

    fn enqueue(&mut self, name: Name, payload: PayloadSpec) -> Result<bool, String> {
        let id = self
            .channel(name)
            .ok_or("submit uses an unregistered channel")?
            .id;
        if self.queue.len() < self.capacity {
            self.queue.push_back((id, payload));
            Ok(true)
        } else {
            self.counters.mux_dropped += 1;
            Ok(false)
        }
    }

    fn tick(&mut self) -> TickObs {
        let drained = self.queue.len();
        self.queue.clear();
        self.counters.assigned += drained as u64;
        self.counters.drained += drained as u64;
        // No subscribers: every drained frame is bitbucketed.
        self.counters.bitbucketed += drained as u64;
        TickObs {
            drained,
            delivered: 0,
            dropped_for_subscribers: 0,
            subscribers: 0,
        }
    }

    fn catalog(&self) -> CatalogObs {
        CatalogObs {
            stream_ok: true,
            origin_remote: true,
            label_absent: true,
            channels: self
                .channels
                .iter()
                .map(|channel| ChannelObs {
                    id: channel.id,
                    name: channel.name.clone(),
                    content: channel.content,
                })
                .collect(),
        }
    }
}

fn catalog_obs(snapshot: &CatalogSnapshot, stream: StreamSpec) -> CatalogObs {
    let descriptor = snapshot.streams.get(&stream.id());
    CatalogObs {
        stream_ok: descriptor
            .map(|descriptor| descriptor.stream == stream.id())
            .unwrap_or(false),
        origin_remote: descriptor
            .map(|descriptor| descriptor.origin == StreamOrigin::RemoteNode)
            .unwrap_or(false),
        label_absent: descriptor
            .and_then(|descriptor| descriptor.label.as_ref())
            .is_none(),
        channels: snapshot
            .channels
            .values()
            .map(|descriptor| ChannelObs {
                id: descriptor.id.0,
                name: descriptor.name.clone(),
                content: content_spec(&descriptor.content),
            })
            .collect(),
    }
}

fn content_spec(content: &telemetry::frame::ChannelContent) -> ContentSpec {
    use telemetry::frame::ChannelContent;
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

fn reg_result(result: Result<telemetry::frame::ChannelId, ChannelRegistrationError>) -> RegResult {
    match result {
        Ok(id) => RegResult::Accepted(id.0),
        Err(ChannelRegistrationError::ConflictingName { .. }) => RegResult::Conflict,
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
        let mut model = Model::new(self);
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
                Op::Submit { name, .. } => {
                    model
                        .enqueue(*name, PayloadSpec(0))
                        .map_err(|error| format!("instruction {index}: {error}"))?;
                }
                Op::Tick => {
                    model.tick();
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
        if self.mux_capacity > 1 {
            let mut reduced = self.clone();
            reduced.mux_capacity = 1;
            if reduced.validate().is_ok() {
                result.push(reduced);
            }
        }
        result
    }

    pub fn execute(&self) -> Result<Observation, Failure> {
        self.validate()
            .map_err(|error| Failure::new("catalog.invalid_case", error))?;
        let observation = self.run()?;
        self.check(&observation)
            .map_err(|failure| failure.with_observation(&observation))?;
        Ok(observation)
    }

    fn run(&self) -> Result<Observation, Failure> {
        let endpoint =
            TelemetryEndpoint::with_capacity(self.stream.id(), self.mux_capacity as usize, 1);
        let producer = endpoint.producer();
        let mut model = Model::new(self);
        let mut observation = Observation::default();
        for op in &self.ops {
            let step =
                match op {
                    Op::Register { name, content } => {
                        let _ = model.register(*name, *content);
                        Step::Register {
                            result: reg_result(producer.try_register_channel(
                                super::support::name(*name),
                                content.content(),
                            )),
                            catalog: catalog_obs(&endpoint.catalog_snapshot(), self.stream),
                        }
                    }
                    Op::Submit { name, payload } => {
                        let _ = model.enqueue(*name, *payload);
                        let id = model
                            .channel(*name)
                            .expect("validated submission channel")
                            .id;
                        let accepted =
                            producer.submit_bytes(channel(id), super::support::payload(*payload));
                        Step::Submit { accepted }
                    }
                    Op::Tick => {
                        let _ = model.tick();
                        let tick = endpoint.tick();
                        Step::Tick {
                            tick: tick_obs(tick),
                            counters: counters(&endpoint),
                        }
                    }
                    Op::Inspect => Step::Inspect {
                        catalog: catalog_obs(&endpoint.catalog_snapshot(), self.stream),
                        counters: counters(&endpoint),
                    },
                };
            observation.steps.push(step);
        }
        Ok(observation)
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        if observation.steps.len() != self.ops.len() {
            return Err(Failure::new(
                "catalog.observation_shape",
                "step count does not match program",
            ));
        }
        let mut model = Model::new(self);
        for (index, (op, step)) in self.ops.iter().zip(&observation.steps).enumerate() {
            match (op, step) {
                (Op::Register { name, content }, Step::Register { result, catalog }) => {
                    let expected = match model.register(*name, *content) {
                        Ok(id) => RegResult::Accepted(id),
                        Err(()) => RegResult::Conflict,
                    };
                    if *result != expected {
                        return Err(Failure::new(
                            "catalog.registration",
                            format!(
                                "instruction {index}: expected {expected:?}; observed {result:?}"
                            ),
                        ));
                    }
                    if *catalog != model.catalog() {
                        return Err(Failure::new(
                            "catalog.catalog",
                            format!(
                                "instruction {index}: expected {:?}; observed {catalog:?}",
                                model.catalog()
                            ),
                        ));
                    }
                }
                (Op::Submit { name, payload }, Step::Submit { accepted }) => {
                    let expected = model.enqueue(*name, *payload).map_err(|error| {
                        Failure::new(
                            "catalog.invalid_case",
                            format!("instruction {index}: {error}"),
                        )
                    })?;
                    if *accepted != expected {
                        return Err(Failure::new(
                            "catalog.queue",
                            format!(
                                "instruction {index}: expected accepted={expected}; observed {accepted}"
                            ),
                        ));
                    }
                }
                (Op::Tick, Step::Tick { tick, counters }) => {
                    let expected = model.tick();
                    if *tick != expected {
                        return Err(Failure::new(
                            "catalog.position",
                            format!(
                                "instruction {index}: expected {expected:?}; observed {tick:?}"
                            ),
                        ));
                    }
                    if *counters != model.counters {
                        return Err(Failure::new(
                            "catalog.position",
                            format!(
                                "instruction {index}: expected {:?}; observed {counters:?}",
                                model.counters
                            ),
                        ));
                    }
                }
                (Op::Inspect, Step::Inspect { catalog, counters }) => {
                    if *catalog != model.catalog() {
                        return Err(Failure::new(
                            "catalog.catalog",
                            format!(
                                "instruction {index}: expected {:?}; observed {catalog:?}",
                                model.catalog()
                            ),
                        ));
                    }
                    if *counters != model.counters {
                        return Err(Failure::new(
                            "catalog.position",
                            format!(
                                "instruction {index}: expected {:?}; observed {counters:?}",
                                model.counters
                            ),
                        ));
                    }
                }
                _ => {
                    return Err(Failure::new(
                        "catalog.observation_shape",
                        format!("instruction {index}: step kind does not match operation"),
                    ));
                }
            }
        }
        Ok(())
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

fn counters(endpoint: &TelemetryEndpoint) -> Counters {
    Counters {
        assigned: endpoint.assigned(),
        mux_dropped: endpoint.mux_dropped(),
        drained: endpoint.drained(),
        bitbucketed: endpoint.bitbucketed(),
    }
}

struct Builder {
    case: Case,
    model: Model,
}

impl Builder {
    fn new(stream: StreamSpec, mux_capacity: u8) -> Self {
        let case = Case {
            stream,
            mux_capacity,
            ops: Vec::new(),
        };
        let model = Model::new(&case);
        Self { case, model }
    }

    fn push(&mut self, op: Op) {
        match &op {
            Op::Register { name, content } => {
                let _ = self.model.register(*name, *content);
            }
            Op::Submit { name, payload } => {
                let _ = self.model.enqueue(*name, *payload);
            }
            Op::Tick => {
                let _ = self.model.tick();
            }
            Op::Inspect => {}
        }
        self.case.ops.push(op);
    }
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random(seed ^ 0xca7a_1065);
    (0..count)
        .map(|program| {
            let stream = StreamSpec {
                node: random.byte() % 3,
                life: 1 + (program as u64 % 3),
            };
            let capacity = 1 + (random.pick(3) as u8);
            let mut builder = Builder::new(stream, capacity);
            let a = Name(0);
            let b = Name(1);
            builder.push(Op::Register {
                name: a,
                content: ContentSpec::Text,
            });
            builder.push(Op::Submit {
                name: a,
                payload: PayloadSpec(random.byte()),
            });
            builder.push(Op::Tick);
            builder.push(Op::Register {
                name: a,
                content: ContentSpec::Text,
            });
            builder.push(Op::Register {
                name: a,
                content: ContentSpec::Bytes,
            });
            builder.push(Op::Register {
                name: b,
                content: ContentSpec::Json { schema: 1 },
            });
            builder.push(Op::Inspect);
            let limit = 24 + random.pick(56);
            for _ in 0..limit {
                let op = match random.pick(8) {
                    0 | 1 => {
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
                    2 | 3 | 4 => {
                        let name = Name((random.byte() % 2) as u8);
                        Op::Submit {
                            name,
                            payload: PayloadSpec(random.byte() % PAYLOAD_COUNT),
                        }
                    }
                    5 | 6 => Op::Tick,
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

    fn inconsistent_position(case: &Case) -> Result<(), Failure> {
        let mut observation = case.execute()?;
        let mut corrupted = false;
        for step in &mut observation.steps {
            if let Step::Tick { tick, .. } = step
                && tick.drained > 0
            {
                tick.drained -= 1;
                corrupted = true;
                break;
            }
        }
        if !corrupted {
            return Ok(());
        }
        case.check(&observation)
    }

    #[test]
    fn corrupted_position_history_is_rejected_and_minimized_with_dependencies() {
        let case = Case {
            stream: StreamSpec { node: 0, life: 1 },
            mux_capacity: 2,
            ops: vec![
                Op::Register {
                    name: Name(0),
                    content: ContentSpec::Text,
                },
                Op::Submit {
                    name: Name(0),
                    payload: PayloadSpec(1),
                },
                Op::Submit {
                    name: Name(0),
                    payload: PayloadSpec(2),
                },
                Op::Submit {
                    name: Name(0),
                    payload: PayloadSpec(3),
                },
                Op::Tick,
                Op::Inspect,
            ],
        };
        case.validate().unwrap();
        let failure = inconsistent_position(&case).unwrap_err();
        assert_eq!(failure.invariant, "catalog.position");
        let saved = crate::SavedCase {
            schema_version: 1,
            generator_version: 1,
            seed: 0,
            program: crate::Program::Catalog(case.clone()),
        };
        let minimized = crate::minimize(&saved, &failure, |candidate| {
            let crate::Program::Catalog(case) = &candidate.program else {
                panic!("catalog shrink changed language")
            };
            inconsistent_position(case)
        });
        let crate::Program::Catalog(reduced) = minimized.program else {
            panic!("catalog shrink changed language")
        };
        reduced.validate().unwrap();
        assert!(reduced.ops.len() < case.ops.len());
        assert_eq!(
            inconsistent_position(&reduced).unwrap_err().invariant,
            failure.invariant
        );
        // The registration, a frame, and the observed tick cannot be dropped.
        let mut invalid = case.clone();
        invalid.ops.remove(0);
        assert!(
            invalid.validate().is_err(),
            "removed registration remained valid"
        );
        // Removing the observed tick removes the failure itself, which the
        // minimizer must reject as progress.
        let mut no_tick = case.clone();
        no_tick.ops.remove(4);
        assert!(inconsistent_position(&no_tick).is_ok());
    }
}
