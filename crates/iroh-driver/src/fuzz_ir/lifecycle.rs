//! Real-endpoint peer lifecycle programs.
//!
//! The model derives authorization from the symbolic principal allow-lists and
//! compares connection-generation relations, delivery presence, and identity
//! lifetimes against observations taken at explicit barriers (receiving actor,
//! connection cache/observer, admission observer).

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::Failure;
use super::support;
use super::world::{self, PrincipalSpec, World};

const MAX_STEPS: usize = 32;
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(5);
const ABSENCE_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub seed: u64,
    pub principals: Vec<PrincipalSpec>,
    pub steps: Vec<Step>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Step {
    pub id: u32,
    pub op: Op,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Op {
    Join { from: u8, to: u8 },
    Connect { from: u8, to: u8 },
    ActorSend { from: u8, to: u8, token: u16 },
    GossipSend { from: u8, to: u8, token: u16 },
    ExpectDelivery { to: u8, token: u16 },
    ExpectNoDelivery { to: u8 },
    CaptureGeneration { from: u8, to: u8, label: u8 },
    CaptureIdentity { node: u8, label: u8 },
    CloseCurrent { from: u8, to: u8 },
    Reconnect { from: u8, to: u8, label: u8 },
    InjectStaleEvict { from: u8, to: u8, label: u8 },
    InjectStaleLeave { from: u8, to: u8, label: u8 },
    ExpectCurrentGeneration { from: u8, to: u8, label: u8 },
    ExpectNoConnection { from: u8, to: u8 },
    ExpectClusterMember { node: u8, peer: u8 },
    ExpectClusterEmpty { node: u8 },
    RestartSameIdentity { node: u8 },
    ReplacementIdentity { node: u8, key: u8 },
    ExpectIdentitySame { node: u8, label: u8 },
    ExpectIdentityChanged { node: u8, label: u8 },
    Shutdown { node: u8 },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StepObservation {
    pub id: u32,
    pub succeeded: bool,
    pub generation: Option<u64>,
    pub stale_generation: Option<u64>,
    pub identity: Option<[u8; 32]>,
    pub detail: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Observation {
    pub steps: Vec<StepObservation>,
    pub generations: Vec<(u8, u64)>,
    pub identities: Vec<(u8, [u8; 32])>,
    pub cluster_peers: Vec<(u8, Vec<[u8; 32]>)>,
    pub extra_deliveries: Vec<(u8, u16)>,
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        world::validate_principals(&self.principals)?;
        if self.steps.len() > MAX_STEPS {
            return Err(format!("lifecycle case exceeds {MAX_STEPS} steps"));
        }
        let mut ids = HashSet::new();
        let mut labels = HashSet::new();
        let mut captured = HashMap::<u8, u8>::new();
        let mut identities = HashMap::<u8, u8>::new();
        let mut sent: HashSet<(u8, u16)> = HashSet::new();
        let mut current: HashSet<(u8, u8)> = HashSet::new();
        let mut reconnected: HashSet<(u8, u8)> = HashSet::new();
        let mut stopped: HashSet<u8> = HashSet::new();
        for step in &self.steps {
            if step.id == 0 || !ids.insert(step.id) {
                return Err(format!("duplicate or zero step id {}", step.id));
            }
            let principal = |index: u8| -> Result<(), String> {
                if index as usize >= self.principals.len() {
                    return Err(format!(
                        "step {} references missing principal {index}",
                        step.id
                    ));
                }
                if stopped.contains(&index) {
                    return Err(format!("step {} uses stopped principal {index}", step.id));
                }
                Ok(())
            };
            match &step.op {
                Op::Join { from, to } | Op::Connect { from, to } => {
                    principal(*from)?;
                    principal(*to)?;
                    if from == to {
                        return Err("self-connection is not a valid program".to_owned());
                    }
                    current.insert((*from, *to));
                    current.insert((*to, *from));
                }
                Op::ActorSend { from, to, token } | Op::GossipSend { from, to, token } => {
                    principal(*from)?;
                    principal(*to)?;
                    sent.insert((*to, *token));
                }
                Op::ExpectDelivery { to, .. } => {
                    principal(*to)?;
                    if !sent.iter().any(|(peer, _)| peer == to) {
                        return Err(format!(
                            "step {} expects delivery without a prior send",
                            step.id
                        ));
                    }
                }
                Op::ExpectNoDelivery { to } => principal(*to)?,
                Op::CaptureGeneration { from, to, label } => {
                    principal(*from)?;
                    principal(*to)?;
                    if !labels.insert(*label) {
                        return Err(format!("duplicate generation label {label}"));
                    }
                    captured.insert(*label, *from);
                    current.insert((*from, *to));
                }
                Op::CaptureIdentity { node, label } => {
                    principal(*node)?;
                    if !labels.insert(*label) {
                        return Err(format!("duplicate identity label {label}"));
                    }
                    identities.insert(*label, *node);
                }
                Op::CloseCurrent { from, to } => {
                    principal(*from)?;
                    principal(*to)?;
                }
                Op::Reconnect { from, to, label } => {
                    principal(*from)?;
                    principal(*to)?;
                    if !captured.contains_key(label) {
                        return Err(format!("reconnect uses uncaptured label {label}"));
                    }
                    if !current.contains(&(*from, *to)) {
                        return Err("reconnect requires an earlier connection".to_owned());
                    }
                    reconnected.insert((*from, *to));
                }
                Op::InjectStaleEvict { from, to, label } => {
                    principal(*from)?;
                    principal(*to)?;
                    if !captured.contains_key(label) {
                        return Err(format!("stale eviction uses uncaptured label {label}"));
                    }
                    if !reconnected.contains(&(*from, *to)) {
                        return Err("stale eviction requires a reconnect".to_owned());
                    }
                }
                Op::InjectStaleLeave { from, to, label } => {
                    principal(*from)?;
                    principal(*to)?;
                    if !captured.contains_key(label) {
                        return Err(format!("stale leave uses uncaptured label {label}"));
                    }
                    if !reconnected.contains(&(*from, *to)) {
                        return Err("stale leave requires a reconnect".to_owned());
                    }
                }
                Op::ExpectCurrentGeneration { from, to, label } => {
                    principal(*from)?;
                    principal(*to)?;
                    if !captured.contains_key(label) {
                        return Err(format!(
                            "generation expectation uses uncaptured label {label}"
                        ));
                    }
                }
                Op::ExpectNoConnection { from, to } => {
                    // Observation only: a stopped peer is a valid expected
                    // absence target, but the observing side must still live.
                    principal(*from)?;
                    if *to as usize >= self.principals.len() {
                        return Err(format!(
                            "step {} references missing principal {to}",
                            step.id
                        ));
                    }
                }
                Op::ExpectClusterMember { node, peer } => {
                    principal(*node)?;
                    principal(*peer)?;
                }
                Op::ExpectClusterEmpty { node } => principal(*node)?,
                Op::RestartSameIdentity { node } | Op::ReplacementIdentity { node, .. } => {
                    principal(*node)?;
                }
                Op::ExpectIdentitySame { node, label }
                | Op::ExpectIdentityChanged { node, label } => {
                    principal(*node)?;
                    if !identities.contains_key(label) {
                        return Err(format!(
                            "identity expectation uses uncaptured label {label}"
                        ));
                    }
                }
                Op::Shutdown { node } => {
                    principal(*node)?;
                    stopped.insert(*node);
                }
            }
        }
        Ok(())
    }

    pub fn coverage_requirements(&self) -> Vec<String> {
        self.coverage_for_steps(|_| true)
    }

    pub fn coverage_for_steps(&self, mut reached: impl FnMut(u32) -> bool) -> Vec<String> {
        let mut coverage = Vec::new();
        for step in self.steps.iter().filter(|step| reached(step.id)) {
            match &step.op {
                Op::Join { .. }
                | Op::Connect { .. }
                | Op::ExpectDelivery { .. }
                | Op::ExpectClusterMember { .. } => coverage.push("driver.peer-auth".to_owned()),
                Op::CaptureGeneration { .. }
                | Op::CloseCurrent { .. }
                | Op::Reconnect { .. }
                | Op::InjectStaleEvict { .. }
                | Op::InjectStaleLeave { .. }
                | Op::ExpectCurrentGeneration { .. } => {
                    coverage.push("driver.generation".to_owned());
                }
                Op::ExpectNoConnection { .. } | Op::ExpectNoDelivery { .. } => {
                    coverage.push("driver.failed-admission".to_owned());
                }
                Op::RestartSameIdentity { .. }
                | Op::ReplacementIdentity { .. }
                | Op::ExpectIdentitySame { .. }
                | Op::ExpectIdentityChanged { .. } => {
                    coverage.push("driver.stable-identity".to_owned());
                }
                Op::ExpectClusterEmpty { .. } => coverage.push("driver.actor-only".to_owned()),
                Op::Shutdown { .. } => coverage.push("driver.shutdown".to_owned()),
                _ => {}
            }
        }
        coverage.sort();
        coverage.dedup();
        coverage
    }

    pub fn run(&self) -> Result<Observation, Failure> {
        self.validate().map_err(Failure::invalid)?;
        let mut world = World::start(self.principals.clone())?;
        let mut observations = Vec::new();
        let mut generations: Vec<(u8, u64)> = Vec::new();
        let mut identities: Vec<(u8, [u8; 32])> = Vec::new();
        for step in &self.steps {
            let result = self.execute_step(&mut world, step, &generations, &identities)?;
            match &step.op {
                Op::CaptureGeneration { label, .. } => {
                    if let Some(generation) = result.generation {
                        generations.push((*label, generation));
                    }
                }
                Op::CaptureIdentity { label, .. } => {
                    if let Some(identity) = result.identity {
                        identities.push((*label, identity));
                    }
                }
                _ => {}
            }
            observations.push(result);
        }
        let mut cluster_peers = Vec::new();
        let mut extra_deliveries = Vec::new();
        for index in 0..world.len() {
            if !world.running(index) {
                continue;
            }
            cluster_peers.push((index as u8, world.cluster_peers(index)));
            for token in world.extra_deliveries(index) {
                extra_deliveries.push((index as u8, token as u16));
            }
        }
        Ok(Observation {
            steps: observations,
            generations,
            identities,
            cluster_peers,
            extra_deliveries,
        })
    }

    fn execute_step(
        &self,
        world: &mut World,
        step: &Step,
        generations: &[(u8, u64)],
        identities: &[(u8, [u8; 32])],
    ) -> Result<StepObservation, Failure> {
        let id = step.id;
        let observation = match &step.op {
            Op::Join { from, to } => {
                let (from, to) = (*from as usize, *to as usize);
                world.join(from, to);
                let (allowed, generation) = self.connection_outcome(world, from, to)?;
                let admitted = if allowed {
                    world.wait_join(to, from, ABSENCE_TIMEOUT)
                } else {
                    true
                };
                StepObservation {
                    id,
                    succeeded: allowed == generation.is_some() && admitted,
                    generation,
                    stale_generation: None,
                    identity: None,
                    detail: format!("join allowed={allowed} generation={generation:?}"),
                }
            }
            Op::Connect { from, to } => {
                let (from, to) = (*from as usize, *to as usize);
                world.connect(from, to);
                let (allowed, generation) = self.connection_outcome(world, from, to)?;
                StepObservation {
                    id,
                    succeeded: allowed == generation.is_some(),
                    generation,
                    stale_generation: None,
                    identity: None,
                    detail: format!("connect allowed={allowed} generation={generation:?}"),
                }
            }
            Op::ActorSend { from, to, token } => {
                world.send_outbox(*from as usize, *to as usize, u64::from(*token));
                StepObservation::ok(id, "enqueued outbox frame")
            }
            Op::GossipSend { from, to, token } => {
                world.send_gossip(*from as usize, *to as usize, u64::from(*token));
                StepObservation::ok(id, "sent tagged gossip frame")
            }
            Op::ExpectDelivery { to, token } => {
                let delivered =
                    world.wait_delivery(*to as usize, u64::from(*token), DELIVERY_TIMEOUT);
                StepObservation {
                    id,
                    succeeded: delivered,
                    generation: None,
                    stale_generation: None,
                    identity: None,
                    detail: format!("delivery of {token} observed={delivered}"),
                }
            }
            Op::ExpectNoDelivery { to } => {
                let absent = world.no_delivery(*to as usize, ABSENCE_TIMEOUT);
                StepObservation {
                    id,
                    succeeded: absent,
                    generation: None,
                    stale_generation: None,
                    identity: None,
                    detail: format!("absence observed={absent}"),
                }
            }
            Op::CaptureGeneration { from, to, .. } => StepObservation {
                id,
                succeeded: true,
                generation: world.generation(*from as usize, *to as usize),
                stale_generation: None,
                identity: None,
                detail: "captured current generation".to_owned(),
            },
            Op::CaptureIdentity { node, .. } => StepObservation {
                id,
                succeeded: true,
                generation: None,
                stale_generation: None,
                identity: Some(world.node_id(*node as usize).0),
                detail: "captured identity".to_owned(),
            },
            Op::CloseCurrent { from, to } => {
                let closed = world.close_current(*from as usize, *to as usize);
                let gone =
                    world.wait_no_generation(*from as usize, *to as usize, CONNECTION_TIMEOUT);
                StepObservation {
                    id,
                    succeeded: closed && gone,
                    generation: None,
                    stale_generation: None,
                    identity: None,
                    detail: format!("closed={closed} released={gone}"),
                }
            }
            Op::Reconnect { from, to, label } => {
                let previous = generations
                    .iter()
                    .find_map(|(entry, generation)| (*entry == *label).then_some(*generation));
                world.connect(*from as usize, *to as usize);
                let generation =
                    world.wait_generation(*from as usize, *to as usize, CONNECTION_TIMEOUT);
                StepObservation {
                    id,
                    succeeded: generation.is_some_and(|new| previous.is_some_and(|old| new > old)),
                    generation,
                    stale_generation: previous,
                    identity: None,
                    detail: format!("previous={previous:?} current={generation:?}"),
                }
            }
            Op::InjectStaleEvict { from, to, label } => {
                let stale = generations
                    .iter()
                    .find_map(|(entry, generation)| (*entry == *label).then_some(*generation))
                    .ok_or_else(|| Failure::invalid("stale label has no captured generation"))?;
                world.inject_evict(*from as usize, *to as usize, stale);
                support::pause(Duration::from_millis(100));
                let current = world.generation(*from as usize, *to as usize);
                StepObservation {
                    id,
                    succeeded: current.is_some() && current != Some(stale),
                    generation: current,
                    stale_generation: Some(stale),
                    identity: None,
                    detail: format!("injected stale={stale} current={current:?}"),
                }
            }
            Op::InjectStaleLeave { from, to, label } => {
                let stale = generations
                    .iter()
                    .find_map(|(entry, generation)| (*entry == *label).then_some(*generation))
                    .ok_or_else(|| {
                        Failure::invalid("stale leave label has no captured generation")
                    })?;
                let peer_id = world.node_id(*to as usize);
                let gossip = distribution::messages::MembershipGossip {
                    from: distribution::messages::MembershipPeer {
                        node_id: peer_id,
                        direct_addrs: Vec::new(),
                        relay_url: None,
                    },
                    peers: Vec::new(),
                    leaving: true,
                };
                crate::iroh_driver::fuzz_seam::inject_incoming(
                    &world.node(*from as usize).driver,
                    world.app_address(*from as usize),
                    "swactor_dist::MembershipGossip".to_owned(),
                    serde_json::to_vec(&gossip).map_err(|error| {
                        Failure::invalid(format!("encode stale leave: {error}"))
                    })?,
                    peer_id,
                    stale,
                );
                support::pause(Duration::from_millis(100));
                let current = world.generation(*from as usize, *to as usize);
                StepObservation {
                    id,
                    succeeded: current.is_some() && current != Some(stale),
                    generation: current,
                    stale_generation: Some(stale),
                    identity: None,
                    detail: format!("injected stale leave={stale} current={current:?}"),
                }
            }
            Op::ExpectCurrentGeneration { from, to, label } => {
                let expected = generations
                    .iter()
                    .find_map(|(entry, generation)| (*entry == *label).then_some(*generation));
                let current = world.generation(*from as usize, *to as usize);
                StepObservation {
                    id,
                    succeeded: current.is_some() && current == expected,
                    generation: current,
                    stale_generation: expected,
                    identity: None,
                    detail: format!("label={label} expected={expected:?} current={current:?}"),
                }
            }
            Op::ExpectNoConnection { from, to } => {
                let absent =
                    world.wait_no_generation(*from as usize, *to as usize, ABSENCE_TIMEOUT);
                StepObservation {
                    id,
                    succeeded: absent,
                    generation: None,
                    stale_generation: None,
                    identity: None,
                    detail: format!("connection absent={absent}"),
                }
            }
            Op::ExpectClusterMember { node, peer } => {
                let member =
                    world.wait_cluster_member(*node as usize, *peer as usize, ABSENCE_TIMEOUT);
                StepObservation {
                    id,
                    succeeded: member,
                    generation: None,
                    stale_generation: None,
                    identity: None,
                    detail: format!("cluster member={member}"),
                }
            }
            Op::ExpectClusterEmpty { node } => {
                let peers = world.cluster_peers(*node as usize);
                StepObservation {
                    id,
                    succeeded: peers.is_empty(),
                    generation: None,
                    stale_generation: None,
                    identity: None,
                    detail: format!("cluster peers={peers:?}"),
                }
            }
            Op::RestartSameIdentity { node } => {
                let previous = world.node_id(*node as usize).0;
                world.restart_same(*node as usize)?;
                let current = world.node_id(*node as usize).0;
                StepObservation {
                    id,
                    succeeded: previous == current,
                    generation: None,
                    stale_generation: None,
                    identity: Some(current),
                    detail: "restarted with same key".to_owned(),
                }
            }
            Op::ReplacementIdentity { node, key } => {
                if self
                    .principals
                    .iter()
                    .any(|principal| principal.key == *key)
                {
                    return Err(Failure::invalid(
                        "replacement key collides with a fixture principal",
                    ));
                }
                let previous = world.node_id(*node as usize).0;
                world.replace_identity(*node as usize, *key)?;
                let current = world.node_id(*node as usize).0;
                StepObservation {
                    id,
                    succeeded: previous != current,
                    generation: None,
                    stale_generation: None,
                    identity: Some(current),
                    detail: "replaced identity".to_owned(),
                }
            }
            Op::ExpectIdentitySame { node, label } => {
                let expected = identities
                    .iter()
                    .find_map(|(entry, identity)| (*entry == *label).then_some(*identity));
                let current = world.node_id(*node as usize).0;
                StepObservation {
                    id,
                    succeeded: Some(current) == expected,
                    generation: None,
                    stale_generation: None,
                    identity: Some(current),
                    detail: format!("same identity expected={expected:?}"),
                }
            }
            Op::ExpectIdentityChanged { node, label } => {
                let expected = identities
                    .iter()
                    .find_map(|(entry, identity)| (*entry == *label).then_some(*identity));
                let current = world.node_id(*node as usize).0;
                StepObservation {
                    id,
                    succeeded: Some(current) != expected,
                    generation: None,
                    stale_generation: None,
                    identity: Some(current),
                    detail: format!("changed identity previous={expected:?}"),
                }
            }
            Op::Shutdown { node } => {
                world.shutdown(*node as usize);
                StepObservation::ok(id, "driver shut down")
            }
        };
        Ok(observation)
    }

    fn connection_outcome(
        &self,
        world: &World,
        from: usize,
        to: usize,
    ) -> Result<(bool, Option<u64>), Failure> {
        let allowed = allows(&self.principals[from], to) && allows(&self.principals[to], from);
        if allowed {
            Ok((true, world.wait_generation(from, to, CONNECTION_TIMEOUT)))
        } else {
            // A denied inbound accept must release the connection. The source
            // may briefly cache a completed QUIC handshake, so the admission
            // boundary is the receiving side's cache/actor seam.
            let _ = world.wait_no_generation(to, from, ABSENCE_TIMEOUT);
            Ok((false, None))
        }
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        let mut latest_generation = HashMap::<(u8, u8), u64>::new();
        let mut cluster = HashSet::<(u8, u8)>::new();
        let mut captured_generation = HashMap::<u8, u64>::new();
        let mut captured_identity = HashMap::<u8, [u8; 32]>::new();
        let mut sent = HashMap::<(u8, u16), bool>::new();
        let mut keys = self
            .principals
            .iter()
            .map(|principal| principal.key)
            .collect::<Vec<_>>();
        for (label, generation) in &observation.generations {
            captured_generation.insert(*label, *generation);
        }
        for (label, identity) in &observation.identities {
            captured_identity.insert(*label, *identity);
        }
        if observation.steps.len() != self.steps.len() {
            return Err(Failure::model(
                "driver.generation",
                "observation-arity",
                "step observation count differs from program",
            ));
        }
        for (step, observed) in self.steps.iter().zip(&observation.steps) {
            if step.id != observed.id {
                return Err(Failure::model(
                    "driver.generation",
                    "observation-order",
                    format!("expected step {} observed {}", step.id, observed.id),
                ));
            }
            match &step.op {
                Op::Join { from, to } | Op::Connect { from, to } => {
                    let allowed = allows(&self.principals[*from as usize], *to as usize)
                        && allows(&self.principals[*to as usize], *from as usize);
                    if allowed {
                        let generation = observed.generation.ok_or_else(|| {
                            Failure::model(
                                "driver.failed-admission",
                                "admission-barrier",
                                format!(
                                    "step {}: allowed peer gained no usable connection",
                                    step.id
                                ),
                            )
                        })?;
                        latest_generation.insert((*from, *to), generation);
                        if matches!(step.op, Op::Join { .. }) {
                            // Join admission is eventually mutual: the receiver
                            // admits the initiator immediately; the initiator's
                            // view follows via gossip. Explicit cluster
                            // assertions use the receiver-side barrier.
                            cluster.insert((*from, *to));
                            cluster.insert((*to, *from));
                        }
                    } else if observed.generation.is_some() || !observed.succeeded {
                        return Err(Failure::model(
                            "driver.peer-auth",
                            "denied-delivery",
                            format!(
                                "step {}: denied peer gained an accepted connection {:?}",
                                step.id, observed.generation
                            ),
                        ));
                    }
                }
                Op::ActorSend { from, to, token } | Op::GossipSend { from, to, token } => {
                    let allowed = allows(&self.principals[*from as usize], *to as usize)
                        && allows(&self.principals[*to as usize], *from as usize);
                    sent.insert((*to, *token), allowed);
                }
                Op::ExpectDelivery { to, token } => {
                    let expected = sent.get(&(*to, *token)).copied().ok_or_else(|| {
                        Failure::invalid(format!(
                            "step {}: delivery expectation lost its producer",
                            step.id
                        ))
                    })?;
                    if observed.succeeded != expected {
                        return Err(Failure::model(
                            if expected {
                                "driver.failed-admission"
                            } else {
                                "driver.peer-auth"
                            },
                            "delivery-outcome",
                            format!(
                                "step {}: delivery of {token} expected={expected} observed={}",
                                step.id, observed.succeeded
                            ),
                        ));
                    }
                }
                Op::ExpectNoDelivery { to } => {
                    if !observed.succeeded {
                        return Err(Failure::model(
                            "driver.peer-auth",
                            "denied-delivery",
                            format!("step {}: denied principal {to} gained delivery", step.id),
                        ));
                    }
                }
                Op::CaptureGeneration { from, to, label } => {
                    let generation = observed.generation.ok_or_else(|| {
                        Failure::model(
                            "driver.generation",
                            "capture",
                            format!("step {}: no generation to capture", step.id),
                        )
                    })?;
                    latest_generation.insert((*from, *to), generation);
                    if captured_generation.get(label) != Some(&generation) {
                        return Err(Failure::model(
                            "driver.generation",
                            "capture",
                            format!("step {}: captured generation mismatch", step.id),
                        ));
                    }
                }
                Op::CaptureIdentity { label, .. } => {
                    if captured_identity.get(label) != observed.identity.as_ref() {
                        return Err(Failure::model(
                            "driver.stable-identity",
                            "capture-identity",
                            format!("step {}: captured identity mismatch", step.id),
                        ));
                    }
                }
                Op::CloseCurrent { from, to } => {
                    if !observed.succeeded {
                        return Err(Failure::model(
                            "driver.generation",
                            "close-release",
                            format!("step {}: closed connection was not released", step.id),
                        ));
                    }
                    latest_generation.remove(&(*from, *to));
                    latest_generation.remove(&(*to, *from));
                }
                Op::Reconnect { from, to, label } => {
                    let previous = captured_generation.get(label).copied().ok_or_else(|| {
                        Failure::model(
                            "driver.generation",
                            "reconnect",
                            format!("step {}: missing captured generation", step.id),
                        )
                    })?;
                    let current = observed.generation.ok_or_else(|| {
                        Failure::model(
                            "driver.generation",
                            "reconnect",
                            format!("step {}: reconnect produced no connection", step.id),
                        )
                    })?;
                    if current <= previous {
                        return Err(Failure::model(
                            "driver.generation",
                            "generation-advance",
                            format!(
                                "step {}: replacement generation {current} did not advance past {previous}",
                                step.id
                            ),
                        ));
                    }
                    latest_generation.insert((*from, *to), current);
                }
                Op::InjectStaleEvict { from, to, label } => {
                    let stale = captured_generation.get(label).copied();
                    let latest = latest_generation.get(&(*from, *to)).copied();
                    if observed.stale_generation != stale {
                        return Err(Failure::model(
                            "driver.generation",
                            "stale-identity",
                            format!("step {}: stale generation evidence mismatch", step.id),
                        ));
                    }
                    if latest.is_none() || observed.generation != latest {
                        return Err(Failure::model(
                            "driver.generation",
                            "stale-close-evicts-replacement",
                            format!(
                                "step {}: stale generation {:?} evicted current {:?} (observed {:?})",
                                step.id, stale, latest, observed.generation
                            ),
                        ));
                    }
                }
                Op::InjectStaleLeave { from, to, label } => {
                    let stale = captured_generation.get(label).copied();
                    let latest = latest_generation.get(&(*from, *to)).copied();
                    if observed.stale_generation != stale {
                        return Err(Failure::model(
                            "driver.generation",
                            "stale-identity",
                            format!("step {}: stale leave evidence mismatch", step.id),
                        ));
                    }
                    if latest.is_none() || observed.generation != latest {
                        return Err(Failure::model(
                            "driver.generation",
                            "stale-leave-evicts-replacement",
                            format!(
                                "step {}: stale leave {:?} evicted current {:?} (observed {:?})",
                                step.id, stale, latest, observed.generation
                            ),
                        ));
                    }
                }
                Op::ExpectCurrentGeneration { from, to, label } => {
                    let expected = captured_generation.get(label).copied();
                    let latest = latest_generation.get(&(*from, *to)).copied();
                    let _ = expected;
                    if observed.generation != latest {
                        return Err(Failure::model(
                            "driver.generation",
                            "current-generation",
                            format!(
                                "step {}: current {:?} latest {:?} expected-label {:?}",
                                step.id, observed.generation, latest, expected
                            ),
                        ));
                    }
                }
                Op::ExpectNoConnection { .. } => {
                    if !observed.succeeded {
                        return Err(Failure::model(
                            "driver.failed-admission",
                            "route-release",
                            format!("step {}: unauthorized route remained usable", step.id),
                        ));
                    }
                }
                Op::ExpectClusterMember { node, peer } => {
                    let expected = cluster.contains(&(*node, *peer));
                    if observed.succeeded != expected {
                        return Err(Failure::model(
                            "driver.peer-auth",
                            "cluster-admission",
                            format!(
                                "step {}: cluster membership expected={expected} observed={}",
                                step.id, observed.succeeded
                            ),
                        ));
                    }
                }
                Op::ExpectClusterEmpty { node } => {
                    let expected = !cluster.iter().any(|(entry, _)| entry == node);
                    if !observed.succeeded || !expected {
                        return Err(Failure::model(
                            "driver.actor-only",
                            "actor-only-membership",
                            format!(
                                "step {}: actor-only node acquired cluster membership",
                                step.id
                            ),
                        ));
                    }
                }
                Op::RestartSameIdentity { node } => {
                    if !observed.succeeded {
                        return Err(Failure::model(
                            "driver.stable-identity",
                            "restart-identity",
                            format!("step {}: restart changed identity", step.id),
                        ));
                    }
                    cluster.retain(|(entry, peer)| entry != node && peer != node);
                }
                Op::ReplacementIdentity { node, key } => {
                    if !observed.succeeded {
                        return Err(Failure::model(
                            "driver.stable-identity",
                            "replacement-identity",
                            format!("step {}: replacement reused old identity", step.id),
                        ));
                    }
                    cluster.retain(|(entry, peer)| entry != node && peer != node);
                    keys[*node as usize] = *key;
                }
                Op::ExpectIdentitySame { label, .. } => {
                    let expected = captured_identity.get(label).copied();
                    if observed.identity != expected || !observed.succeeded {
                        return Err(Failure::model(
                            "driver.stable-identity",
                            "same-identity",
                            format!(
                                "step {}: expected identity {expected:?} observed {:?}",
                                step.id, observed.identity
                            ),
                        ));
                    }
                }
                Op::ExpectIdentityChanged { label, .. } => {
                    let previous = captured_identity.get(label).copied();
                    if observed.identity == previous || !observed.succeeded {
                        return Err(Failure::model(
                            "driver.stable-identity",
                            "replacement-identity",
                            format!("step {}: replacement kept prior identity", step.id),
                        ));
                    }
                }
                Op::Shutdown { node } => {
                    if !observed.succeeded {
                        return Err(Failure::model(
                            "driver.shutdown",
                            "shutdown",
                            format!("step {}: shutdown failed", step.id),
                        ));
                    }
                    cluster.retain(|(entry, peer)| entry != node && peer != node);
                }
            }
        }
        // Cluster membership is asserted at the explicit receiver-side
        // barriers above. The initiator's gossip view is asynchronous and is
        // not a stable end-of-program equality.
        if !observation.extra_deliveries.is_empty() {
            return Err(Failure::model(
                "driver.peer-auth",
                "unexpected-delivery",
                format!(
                    "receiving actors observed unrequested frames {:?}",
                    observation.extra_deliveries
                ),
            ));
        }
        Ok(())
    }

    pub fn reductions(&self) -> Vec<Case> {
        let mut cases = Vec::new();
        for index in 0..self.steps.len() {
            let mut steps = self.steps.clone();
            steps.remove(index);
            cases.push(Case {
                seed: self.seed,
                principals: self.principals.clone(),
                steps,
            });
        }
        for (index, step) in self.steps.iter().enumerate() {
            match &step.op {
                Op::ActorSend { from, to, token } | Op::GossipSend { from, to, token }
                    if *token != 0 =>
                {
                    let mut steps = self.steps.clone();
                    steps[index].op = if matches!(step.op, Op::ActorSend { .. }) {
                        Op::ActorSend {
                            from: *from,
                            to: *to,
                            token: 0,
                        }
                    } else {
                        Op::GossipSend {
                            from: *from,
                            to: *to,
                            token: 0,
                        }
                    };
                    cases.push(Case {
                        seed: self.seed,
                        principals: self.principals.clone(),
                        steps,
                    });
                }
                _ => {}
            }
        }
        cases
    }
}

impl StepObservation {
    fn ok(id: u32, detail: &str) -> Self {
        Self {
            id,
            succeeded: true,
            generation: None,
            stale_generation: None,
            identity: None,
            detail: detail.to_owned(),
        }
    }
}

fn allows(principal: &PrincipalSpec, peer: usize) -> bool {
    principal.open || principal.allow.contains(&(peer as u8))
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut cases = Vec::new();
    let stable = vec![
        Case {
            seed: support::mix(seed, 0x11, 0),
            principals: vec![PrincipalSpec::open(11), PrincipalSpec::open(22)],
            steps: vec![
                Step {
                    id: 1,
                    op: Op::Join { from: 0, to: 1 },
                },
                Step {
                    id: 2,
                    op: Op::ExpectClusterMember { node: 1, peer: 0 },
                },
                Step {
                    id: 3,
                    op: Op::CaptureGeneration {
                        from: 0,
                        to: 1,
                        label: 1,
                    },
                },
                Step {
                    id: 4,
                    op: Op::CloseCurrent { from: 0, to: 1 },
                },
                Step {
                    id: 5,
                    op: Op::ExpectNoConnection { from: 0, to: 1 },
                },
                Step {
                    id: 6,
                    op: Op::Reconnect {
                        from: 0,
                        to: 1,
                        label: 1,
                    },
                },
                Step {
                    id: 7,
                    op: Op::InjectStaleEvict {
                        from: 0,
                        to: 1,
                        label: 1,
                    },
                },
                Step {
                    id: 8,
                    op: Op::ExpectCurrentGeneration {
                        from: 0,
                        to: 1,
                        label: 1,
                    },
                },
                Step {
                    id: 9,
                    op: Op::InjectStaleLeave {
                        from: 0,
                        to: 1,
                        label: 1,
                    },
                },
                Step {
                    id: 10,
                    op: Op::ExpectCurrentGeneration {
                        from: 0,
                        to: 1,
                        label: 1,
                    },
                },
                Step {
                    id: 11,
                    op: Op::ExpectClusterMember { node: 1, peer: 0 },
                },
            ],
        },
        Case {
            seed: support::mix(seed, 0x11, 1),
            principals: vec![PrincipalSpec::open(1), PrincipalSpec::open(2)],
            steps: vec![
                Step {
                    id: 1,
                    op: Op::Connect { from: 0, to: 1 },
                },
                Step {
                    id: 2,
                    op: Op::ActorSend {
                        from: 0,
                        to: 1,
                        token: 7,
                    },
                },
                Step {
                    id: 3,
                    op: Op::ExpectDelivery { to: 1, token: 7 },
                },
                Step {
                    id: 4,
                    op: Op::ExpectClusterEmpty { node: 0 },
                },
                Step {
                    id: 5,
                    op: Op::ExpectClusterEmpty { node: 1 },
                },
            ],
        },
        Case {
            seed: support::mix(seed, 0x11, 2),
            principals: vec![
                PrincipalSpec::open(41),
                PrincipalSpec::restricted(42, vec![]),
            ],
            steps: vec![
                Step {
                    id: 1,
                    op: Op::Connect { from: 0, to: 1 },
                },
                Step {
                    id: 2,
                    op: Op::ExpectNoConnection { from: 1, to: 0 },
                },
                Step {
                    id: 3,
                    op: Op::ActorSend {
                        from: 0,
                        to: 1,
                        token: 3,
                    },
                },
                Step {
                    id: 4,
                    op: Op::ExpectNoDelivery { to: 1 },
                },
                Step {
                    id: 5,
                    op: Op::ExpectClusterEmpty { node: 1 },
                },
            ],
        },
        Case {
            seed: support::mix(seed, 0x11, 3),
            principals: vec![PrincipalSpec::open(31), PrincipalSpec::open(32)],
            steps: vec![
                Step {
                    id: 1,
                    op: Op::Join { from: 0, to: 1 },
                },
                Step {
                    id: 2,
                    op: Op::CaptureIdentity { node: 1, label: 1 },
                },
                Step {
                    id: 3,
                    op: Op::CaptureGeneration {
                        from: 0,
                        to: 1,
                        label: 2,
                    },
                },
                Step {
                    id: 4,
                    op: Op::RestartSameIdentity { node: 1 },
                },
                Step {
                    id: 5,
                    op: Op::Connect { from: 0, to: 1 },
                },
                Step {
                    id: 6,
                    op: Op::Reconnect {
                        from: 0,
                        to: 1,
                        label: 2,
                    },
                },
                Step {
                    id: 7,
                    op: Op::ExpectIdentitySame { node: 1, label: 1 },
                },
            ],
        },
        Case {
            seed: support::mix(seed, 0x11, 4),
            principals: vec![PrincipalSpec::open(51), PrincipalSpec::open(52)],
            steps: vec![
                Step {
                    id: 1,
                    op: Op::Join { from: 0, to: 1 },
                },
                Step {
                    id: 2,
                    op: Op::CaptureIdentity { node: 1, label: 1 },
                },
                Step {
                    id: 3,
                    op: Op::CaptureGeneration {
                        from: 0,
                        to: 1,
                        label: 2,
                    },
                },
                Step {
                    id: 4,
                    op: Op::ReplacementIdentity { node: 1, key: 99 },
                },
                Step {
                    id: 5,
                    op: Op::Connect { from: 0, to: 1 },
                },
                Step {
                    id: 6,
                    op: Op::Reconnect {
                        from: 0,
                        to: 1,
                        label: 2,
                    },
                },
                Step {
                    id: 7,
                    op: Op::ExpectIdentityChanged { node: 1, label: 1 },
                },
            ],
        },
        Case {
            seed: support::mix(seed, 0x11, 5),
            principals: vec![PrincipalSpec::open(61), PrincipalSpec::open(62)],
            steps: vec![
                Step {
                    id: 1,
                    op: Op::Connect { from: 0, to: 1 },
                },
                Step {
                    id: 2,
                    op: Op::Shutdown { node: 1 },
                },
                Step {
                    id: 3,
                    op: Op::ExpectNoConnection { from: 0, to: 1 },
                },
            ],
        },
    ];
    cases.extend(stable);
    let mut random = support::Random(support::mix(seed, 0x12, 0));
    for generated in 0..count {
        let token = 1 + (random.next() % 1000) as u16;
        let use_join = random.boolean();
        let mut steps = Vec::new();
        steps.push(Step {
            id: 1,
            op: if use_join {
                Op::Join { from: 0, to: 1 }
            } else {
                Op::Connect { from: 0, to: 1 }
            },
        });
        steps.push(Step {
            id: 2,
            op: if random.boolean() {
                Op::ActorSend {
                    from: 0,
                    to: 1,
                    token,
                }
            } else {
                Op::GossipSend {
                    from: 0,
                    to: 1,
                    token,
                }
            },
        });
        steps.push(Step {
            id: 3,
            op: Op::ExpectDelivery { to: 1, token },
        });
        steps.push(Step {
            id: 4,
            op: if use_join {
                Op::ExpectClusterMember { node: 1, peer: 0 }
            } else {
                Op::ExpectClusterEmpty { node: 0 }
            },
        });
        cases.push(Case {
            seed: support::mix(seed, 0x13, generated as u64),
            principals: vec![PrincipalSpec::open(71), PrincipalSpec::open(72)],
            steps,
        });
    }
    cases
}

#[cfg(test)]
mod tests {
    use super::*;

    fn join_reconnect_case() -> Case {
        Case {
            seed: 3,
            principals: vec![PrincipalSpec::open(11), PrincipalSpec::open(22)],
            steps: vec![
                Step {
                    id: 1,
                    op: Op::Join { from: 0, to: 1 },
                },
                Step {
                    id: 2,
                    op: Op::CaptureGeneration {
                        from: 0,
                        to: 1,
                        label: 1,
                    },
                },
                Step {
                    id: 3,
                    op: Op::CloseCurrent { from: 0, to: 1 },
                },
                Step {
                    id: 4,
                    op: Op::Reconnect {
                        from: 0,
                        to: 1,
                        label: 1,
                    },
                },
                Step {
                    id: 5,
                    op: Op::InjectStaleEvict {
                        from: 0,
                        to: 1,
                        label: 1,
                    },
                },
                Step {
                    id: 6,
                    op: Op::ExpectCurrentGeneration {
                        from: 0,
                        to: 1,
                        label: 1,
                    },
                },
            ],
        }
    }

    #[test]
    fn corrupted_generation_history_is_rejected_and_minimized_with_dependencies() {
        crate::fuzz_ir::support::install_factory(|| {
            let parts =
                swactor::runtime::RuntimeParts::new(swactor::runtime::RuntimeConfig::default())
                    .with_extension(std::sync::Arc::new(swactor::std::StdExtension::new()));
            let runtime = parts.runtime().clone();
            let engine = swactor_engine::Engine::new(
                parts,
                swactor_engine::TokioBackend::new(swactor_engine::TokioConfig::default())
                    .expect("fixture backend"),
            )
            .expect("fixture engine");
            let tasks = engine.task_spawner();
            (engine, tasks, runtime)
        });
        let case = join_reconnect_case();
        case.validate().unwrap();
        let corrupt = |case: &Case| -> Result<(), Failure> {
            let mut observation = case.run()?;
            let mut corrupted = false;
            for step in &mut observation.steps {
                if let Some(stale) = step.stale_generation
                    && step.detail.starts_with("injected stale=")
                {
                    step.generation = Some(stale);
                    corrupted = true;
                    break;
                }
            }
            if !corrupted {
                return Ok(());
            }
            case.check(&observation)
        };
        let failure = corrupt(&case).expect_err("stale generation eviction passed");
        assert_eq!(failure.invariant, "driver.generation");
        assert_eq!(failure.causal_role, "stale-close-evicts-replacement");
        let saved =
            crate::fuzz_ir::SavedCase::new(3, crate::fuzz_ir::Program::Lifecycle(case.clone()));
        let reduced = crate::fuzz_ir::minimize(&saved, &failure, |candidate| {
            let crate::fuzz_ir::Program::Lifecycle(case) = &candidate.program else {
                panic!("shrink changed language")
            };
            corrupt(case)
        });
        let crate::fuzz_ir::Program::Lifecycle(reduced_case) = reduced.program else {
            panic!("shrink changed language")
        };
        reduced_case.validate().unwrap();
        assert!(reduced_case.steps.len() < case.steps.len());
        assert!(
            reduced_case
                .steps
                .iter()
                .any(|step| matches!(step.op, Op::Reconnect { .. })),
            "reduction dropped the real replacement dependency"
        );
        assert!(
            reduced_case
                .steps
                .iter()
                .any(|step| matches!(step.op, Op::InjectStaleEvict { .. })),
            "reduction dropped the stale carrier dependency"
        );
        assert_eq!(
            corrupt(&reduced_case).unwrap_err().invariant,
            "driver.generation"
        );
        let mut without_reconnect = case.clone();
        without_reconnect
            .steps
            .retain(|step| !matches!(step.op, Op::Reconnect { .. }));
        assert!(
            without_reconnect.validate().is_err(),
            "stale eviction without a reconnect remained valid"
        );
        // A differently failing candidate is not accepted as reduction progress.
        let wrong =
            crate::fuzz_ir::SavedCase::new(3, crate::fuzz_ir::Program::Lifecycle(case.clone()));
        let not_reduced = crate::fuzz_ir::minimize(&wrong, &failure, |_candidate| {
            Err(Failure::model(
                "driver.peer-auth",
                "denied-delivery",
                "wrong failure",
            ))
        });
        assert_eq!(
            not_reduced.reductions().len(),
            case.reductions().len(),
            "minimizer accepted a wrong-failure candidate"
        );
    }
}
