//! Real actor-carrier programs.
//!
//! Sends enter the real shared outbox or the framed tagged-gossip path; receipt
//! is observed at the real receiving actor. Withheld work is held only at the
//! documented pending-dial boundary, then a terminal dial failure must discard
//! it while fresh requests and unrelated peers keep working. Route-readiness
//! carrier checks run through the real verification seam.

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::Failure;
use super::support;
use super::world::{self, PrincipalSpec, World};

const MAX_STEPS: usize = 24;
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(15);
const ABSENCE_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub seed: u64,
    pub principals: Vec<PrincipalSpec>,
    /// Nodes whose adapter starts paused, creating a legitimate withholding
    /// boundary before `install_bridge`.
    #[serde(default)]
    pub paused: Vec<u8>,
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
    Message {
        from: u8,
        to: u8,
        token: u16,
    },
    TaggedGossip {
        from: u8,
        to: u8,
        token: u16,
    },
    Withhold {
        from: u8,
        to: u8,
        token: u16,
    },
    DialFailed {
        node: u8,
        peer: u8,
    },
    InstallBridge {
        node: u8,
    },
    ExpectDelivery {
        to: u8,
        token: u16,
    },
    ExpectNoDelivery {
        to: u8,
    },
    ExpectNoExtraDeliveries,
    ExpectActorOnly {
        node: u8,
    },
    RouteOfferCarrier {
        owner: u8,
        other: u8,
        actor: u8,
        generation: u16,
    },
    Shutdown {
        node: u8,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StepObservation {
    pub id: u32,
    pub succeeded: bool,
    pub detail: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Observation {
    pub steps: Vec<StepObservation>,
    pub deliveries: Vec<(u8, u16)>,
    pub carrier_checks: Vec<bool>,
    pub cluster_peers: Vec<(u8, Vec<[u8; 32]>)>,
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        world::validate_principals(&self.principals)?;
        if self.steps.len() > MAX_STEPS {
            return Err(format!("carrier case exceeds {MAX_STEPS} steps"));
        }
        let mut ids = HashSet::new();
        let mut paused = HashSet::new();
        for node in &self.paused {
            if *node as usize >= self.principals.len() {
                return Err(format!("paused node {node} has no principal"));
            }
            if !paused.insert(*node) {
                return Err("duplicate paused node".to_owned());
            }
        }
        let mut sent = HashSet::<(u8, u16)>::new();
        let mut withheld = HashSet::<(u8, u8)>::new();
        let mut installed = HashSet::new();
        let mut stopped = HashSet::new();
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
                Op::Message { from, to, token } | Op::TaggedGossip { from, to, token } => {
                    principal(*from)?;
                    principal(*to)?;
                    if paused.contains(from) && !installed.contains(from) {
                        return Err("cannot send from a paused adapter".to_owned());
                    }
                    sent.insert((*to, *token));
                }
                Op::Withhold { from, to, token } => {
                    principal(*from)?;
                    principal(*to)?;
                    if !paused.contains(from) {
                        return Err("withheld work requires a paused adapter".to_owned());
                    }
                    if installed.contains(from) {
                        return Err("withheld work requires an uninstalled adapter".to_owned());
                    }
                    withheld.insert((*from, *to));
                    sent.insert((*to, *token));
                }
                Op::DialFailed { node, peer } => {
                    principal(*node)?;
                    principal(*peer)?;
                    if !paused.contains(node) {
                        return Err("terminal dial failure requires a paused adapter".to_owned());
                    }
                    if !withheld.iter().any(|(from, _)| from == node) {
                        return Err("dial failure requires withheld work first".to_owned());
                    }
                }
                Op::InstallBridge { node } => {
                    principal(*node)?;
                    if !paused.contains(node) {
                        return Err("install requires a paused adapter".to_owned());
                    }
                    installed.insert(*node);
                }
                Op::ExpectDelivery { to, token } => {
                    principal(*to)?;
                    if !sent.contains(&(*to, *token)) {
                        return Err("delivery expectation has no prior send".to_owned());
                    }
                }
                Op::ExpectNoDelivery { to } | Op::ExpectActorOnly { node: to } => {
                    principal(*to)?;
                }
                Op::ExpectNoExtraDeliveries => {}
                Op::RouteOfferCarrier { owner, other, .. } => {
                    principal(*owner)?;
                    principal(*other)?;
                    if owner == other {
                        return Err("carrier mismatch requires two distinct principals".to_owned());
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
        let mut exhausted = HashSet::new();
        let mut installed = HashSet::new();
        let mut fresh = HashSet::new();
        for step in self.steps.iter().filter(|step| reached(step.id)) {
            match &step.op {
                Op::Message { from, to, token } | Op::TaggedGossip { from, to, token } => {
                    if exhausted.contains(from)
                        && installed.contains(from)
                        && allows(&self.principals[*from as usize], *to as usize)
                        && allows(&self.principals[*to as usize], *from as usize)
                    {
                        fresh.insert((*to, *token));
                    }
                }
                Op::DialFailed { node, .. } => {
                    exhausted.insert(*node);
                }
                Op::InstallBridge { node } => {
                    installed.insert(*node);
                }
                Op::ExpectDelivery { to, token } => {
                    coverage.push("driver.peer-auth".to_owned());
                    if fresh.contains(&(*to, *token)) {
                        coverage.push("driver.fresh-after-exhaustion".to_owned());
                    }
                }
                Op::ExpectNoDelivery { .. } => coverage.push("driver.peer-auth".to_owned()),
                Op::ExpectActorOnly { .. } => coverage.push("driver.actor-only".to_owned()),
                Op::RouteOfferCarrier { .. } => coverage.push("driver.carrier-binding".to_owned()),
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
        let needs_world = self
            .steps
            .iter()
            .any(|step| !matches!(step.op, Op::RouteOfferCarrier { .. }));
        let mut world = if needs_world {
            let install = (0..self.principals.len())
                .map(|index| !self.paused.contains(&(index as u8)))
                .collect::<Vec<_>>();
            Some(World::start_with_install(
                self.principals.clone(),
                Some(install),
            )?)
        } else {
            None
        };
        let mut observations = Vec::with_capacity(self.steps.len());
        let mut carrier_observations = Vec::new();
        for step in &self.steps {
            let observation = match &step.op {
                Op::Message { from, to, token } => {
                    let world = world.as_mut().expect("world started");
                    world.send_outbox(*from as usize, *to as usize, u64::from(*token));
                    StepObservation {
                        id: step.id,
                        succeeded: true,
                        detail: "enqueued outbox message".to_owned(),
                    }
                }
                Op::TaggedGossip { from, to, token } => {
                    let world = world.as_mut().expect("world started");
                    world.send_gossip(*from as usize, *to as usize, u64::from(*token));
                    StepObservation {
                        id: step.id,
                        succeeded: true,
                        detail: "sent tagged gossip message".to_owned(),
                    }
                }
                Op::Withhold { from, to, token } => {
                    let world = world.as_mut().expect("world started");
                    world.withhold_outbox(*from as usize, *to as usize, u64::from(*token));
                    StepObservation {
                        id: step.id,
                        succeeded: world.pending_len(*from as usize) > 0,
                        detail: "withheld pending frame".to_owned(),
                    }
                }
                Op::DialFailed { node, peer } => {
                    let world = world.as_mut().expect("world started");
                    world.dial_failed(*node as usize, *peer as usize);
                    StepObservation {
                        id: step.id,
                        succeeded: world.pending_len(*node as usize) == 0,
                        detail: "terminal dial failure discarded pending work".to_owned(),
                    }
                }
                Op::InstallBridge { node } => {
                    let world = world.as_mut().expect("world started");
                    world.install(*node as usize);
                    StepObservation {
                        id: step.id,
                        succeeded: true,
                        detail: "installed adapter".to_owned(),
                    }
                }
                Op::ExpectDelivery { to, token } => {
                    let world = world.as_mut().expect("world started");
                    let delivered =
                        world.wait_delivery(*to as usize, u64::from(*token), DELIVERY_TIMEOUT);
                    StepObservation {
                        id: step.id,
                        succeeded: delivered,
                        detail: format!("delivery of {token} observed={delivered}"),
                    }
                }
                Op::ExpectNoDelivery { to } => {
                    let world = world.as_mut().expect("world started");
                    let absent = world.no_delivery(*to as usize, ABSENCE_TIMEOUT);
                    StepObservation {
                        id: step.id,
                        succeeded: absent,
                        detail: format!("absence observed={absent}"),
                    }
                }
                Op::ExpectNoExtraDeliveries => StepObservation {
                    id: step.id,
                    succeeded: true,
                    detail: "checked at terminal boundary".to_owned(),
                },
                Op::ExpectActorOnly { node } => {
                    let world = world.as_mut().expect("world started");
                    let peers = world.cluster_peers(*node as usize);
                    StepObservation {
                        id: step.id,
                        succeeded: peers.is_empty(),
                        detail: format!("cluster peers={peers:?}"),
                    }
                }
                Op::RouteOfferCarrier {
                    owner,
                    other,
                    actor,
                    generation,
                } => {
                    let checks = verify_route_offer_carrier(*owner, *other, *actor, *generation);
                    carrier_observations.extend(checks);
                    StepObservation {
                        id: step.id,
                        succeeded: checks == [true, false],
                        detail: format!("carrier checks={checks:?}"),
                    }
                }
                Op::Shutdown { node } => {
                    let world = world.as_mut().expect("world started");
                    world.shutdown(*node as usize);
                    StepObservation {
                        id: step.id,
                        succeeded: true,
                        detail: "driver shut down".to_owned(),
                    }
                }
            };
            observations.push(observation);
        }
        let mut deliveries = Vec::new();
        let mut cluster_peers = Vec::new();
        if let Some(world) = &mut world {
            support::pause(Duration::from_millis(100));
            for index in 0..world.len() {
                if !world.running(index) {
                    continue;
                }
                for token in world.extra_deliveries(index) {
                    deliveries.push((index as u8, token as u16));
                }
                cluster_peers.push((index as u8, world.cluster_peers(index)));
            }
        }
        Ok(Observation {
            steps: observations,
            deliveries,
            carrier_checks: carrier_observations,
            cluster_peers,
        })
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        if observation.steps.len() != self.steps.len() {
            return Err(Failure::model(
                "driver.carrier-binding",
                "observation-arity",
                "step observation count differs from program",
            ));
        }
        let mut sent = HashMap::<(u8, u16), bool>::new();
        let mut withheld_tokens = HashSet::<(u8, u16)>::new();
        let mut carrier_index = 0usize;
        for (step, observed) in self.steps.iter().zip(&observation.steps) {
            if step.id != observed.id {
                return Err(Failure::model(
                    "driver.carrier-binding",
                    "observation-order",
                    format!("expected step {} observed {}", step.id, observed.id),
                ));
            }
            match &step.op {
                Op::Message { from, to, token } | Op::TaggedGossip { from, to, token } => {
                    let allowed = allows(&self.principals[*from as usize], *to as usize)
                        && allows(&self.principals[*to as usize], *from as usize);
                    sent.insert((*to, *token), allowed);
                }
                Op::Withhold { from, to, token } => {
                    withheld_tokens.insert((*to, *token));
                    let allowed = allows(&self.principals[*from as usize], *to as usize)
                        && allows(&self.principals[*to as usize], *from as usize);
                    sent.insert((*to, *token), allowed);
                    if !observed.succeeded {
                        return Err(Failure::model(
                            "driver.fresh-after-exhaustion",
                            "withholding",
                            format!("step {}: pending frame was not withheld", step.id),
                        ));
                    }
                }
                Op::DialFailed { node, .. } => {
                    if !observed.succeeded {
                        return Err(Failure::model(
                            "driver.fresh-after-exhaustion",
                            "stale-pending-frame",
                            format!("step {}: exhausted dial retained stale work", step.id),
                        ));
                    }
                    let _ = node;
                }
                Op::InstallBridge { .. } => {}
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
                Op::ExpectNoDelivery { .. } => {
                    if !observed.succeeded {
                        return Err(Failure::model(
                            "driver.peer-auth",
                            "denied-delivery",
                            format!("step {}: denied principal gained delivery", step.id),
                        ));
                    }
                }
                Op::ExpectNoExtraDeliveries => {}
                Op::ExpectActorOnly { node } => {
                    let peers = observation
                        .cluster_peers
                        .iter()
                        .find_map(|(entry, peers)| (*entry == *node).then_some(peers));
                    if !observed.succeeded || peers.is_some_and(|peers| !peers.is_empty()) {
                        return Err(Failure::model(
                            "driver.actor-only",
                            "actor-only-membership",
                            format!("step {}: actor-only node acquired membership", step.id),
                        ));
                    }
                }
                Op::RouteOfferCarrier {
                    owner,
                    other,
                    actor,
                    generation,
                } => {
                    let checks = verify_route_offer_carrier(*owner, *other, *actor, *generation);
                    if observation
                        .carrier_checks
                        .get(carrier_index..carrier_index + 2)
                        != Some(checks.as_slice())
                    {
                        return Err(Failure::model(
                            "driver.carrier-binding",
                            "authenticated-carrier",
                            format!(
                                "step {}: route readiness accepted a carrier that is not the claim owner",
                                step.id
                            ),
                        ));
                    }
                    carrier_index += 2;
                    if !observed.succeeded {
                        return Err(Failure::model(
                            "driver.carrier-binding",
                            "authenticated-carrier",
                            format!("step {}: carrier verification result changed", step.id),
                        ));
                    }
                }
                Op::Shutdown { .. } => {
                    if !observed.succeeded {
                        return Err(Failure::model(
                            "driver.shutdown",
                            "shutdown",
                            format!("step {}: shutdown failed", step.id),
                        ));
                    }
                }
            }
        }
        if let Some((to, token)) = observation.deliveries.first() {
            if withheld_tokens.contains(&(*to, *token)) {
                return Err(Failure::model(
                    "driver.fresh-after-exhaustion",
                    "stale-frame-replayed",
                    format!("stale pending token {token} reached principal {to}"),
                )
                .with_observation(observation));
            }
            return Err(Failure::model(
                "driver.peer-auth",
                "unexpected-delivery",
                format!("unrequested delivery token {token} reached principal {to}"),
            )
            .with_observation(observation));
        }
        for (node, peers) in &observation.cluster_peers {
            if !peers.is_empty() {
                let expected_member = self.steps.iter().any(|step| {
                    matches!(
                        step.op,
                        Op::ExpectActorOnly { .. } | Op::ExpectNoDelivery { .. }
                    )
                });
                let _ = expected_member;
                return Err(Failure::model(
                    "driver.actor-only",
                    "actor-only-membership",
                    format!("principal {node} acquired cluster peers through actor-only traffic"),
                ));
            }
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
                paused: self.paused.clone(),
                steps,
            });
        }
        for (index, step) in self.steps.iter().enumerate() {
            if let Op::Message { from, to, token }
            | Op::TaggedGossip { from, to, token }
            | Op::Withhold { from, to, token } = step.op
                && token != 0
            {
                let mut steps = self.steps.clone();
                steps[index].op = match step.op {
                    Op::Message { .. } => Op::Message { from, to, token: 0 },
                    Op::TaggedGossip { .. } => Op::TaggedGossip { from, to, token: 0 },
                    _ => Op::Withhold { from, to, token: 0 },
                };
                cases.push(Case {
                    seed: self.seed,
                    principals: self.principals.clone(),
                    paused: self.paused.clone(),
                    steps,
                });
            }
        }
        cases
    }
}

fn allows(principal: &PrincipalSpec, peer: usize) -> bool {
    principal.open || principal.allow.contains(&(peer as u8))
}

fn verify_route_offer_carrier(owner: u8, other: u8, actor: u8, generation: u16) -> [bool; 2] {
    use distribution::crypto::{Keypair, KeypairExt};
    use distribution::directory_actor::DirectoryIn;
    use distribution::messages::{DirectoryRouteAck, DirectoryRouteOffer};

    let owner_keypair = Keypair::from_bytes(&[owner; 32]);
    let other_id = Keypair::from_bytes(&[other; 32]).node_id();
    let claim = owner_keypair.sign_directory_entry(
        swactor::actor::ActorAddress([actor; 32]),
        u64::from(generation),
    );
    let offer: Box<dyn Any + Send> = Box::new(DirectoryIn::RouteOffer(DirectoryRouteOffer {
        claim: claim.clone(),
        attempt: u64::from(generation),
    }));
    let ack: Box<dyn Any + Send> = Box::new(DirectoryIn::RouteAck(DirectoryRouteAck {
        from: owner_keypair.node_id(),
        actor: claim.actor_addr,
        generation: claim.generation,
        attempt: u64::from(generation),
    }));
    [
        crate::iroh_driver::fuzz_seam::directory_sender_verified(&offer, owner_keypair.node_id())
            && crate::iroh_driver::fuzz_seam::directory_sender_verified(
                &ack,
                owner_keypair.node_id(),
            ),
        crate::iroh_driver::fuzz_seam::directory_sender_verified(&offer, other_id)
            || crate::iroh_driver::fuzz_seam::directory_sender_verified(&ack, other_id),
    ]
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut cases = vec![
        Case {
            seed: support::mix(seed, 0x22, 0),
            principals: vec![PrincipalSpec::open(81), PrincipalSpec::open(82)],
            paused: Vec::new(),
            steps: vec![
                Step {
                    id: 1,
                    op: Op::Message {
                        from: 0,
                        to: 1,
                        token: 11,
                    },
                },
                Step {
                    id: 2,
                    op: Op::ExpectDelivery { to: 1, token: 11 },
                },
                Step {
                    id: 3,
                    op: Op::ExpectNoExtraDeliveries,
                },
                Step {
                    id: 4,
                    op: Op::ExpectActorOnly { node: 0 },
                },
                Step {
                    id: 5,
                    op: Op::ExpectActorOnly { node: 1 },
                },
            ],
        },
        Case {
            seed: support::mix(seed, 0x22, 1),
            principals: vec![PrincipalSpec::open(83), PrincipalSpec::open(84)],
            paused: Vec::new(),
            steps: vec![
                Step {
                    id: 1,
                    op: Op::TaggedGossip {
                        from: 0,
                        to: 1,
                        token: 12,
                    },
                },
                Step {
                    id: 2,
                    op: Op::ExpectDelivery { to: 1, token: 12 },
                },
                Step {
                    id: 3,
                    op: Op::ExpectNoExtraDeliveries,
                },
            ],
        },
        Case {
            seed: support::mix(seed, 0x22, 2),
            principals: vec![
                PrincipalSpec::open(85),
                PrincipalSpec::open(86),
                PrincipalSpec::open(87),
            ],
            paused: vec![0],
            steps: vec![
                Step {
                    id: 1,
                    op: Op::Withhold {
                        from: 0,
                        to: 1,
                        token: 1,
                    },
                },
                Step {
                    id: 2,
                    op: Op::DialFailed { node: 0, peer: 1 },
                },
                Step {
                    id: 3,
                    op: Op::InstallBridge { node: 0 },
                },
                Step {
                    id: 4,
                    op: Op::Message {
                        from: 0,
                        to: 1,
                        token: 3,
                    },
                },
                Step {
                    id: 5,
                    op: Op::Message {
                        from: 0,
                        to: 2,
                        token: 2,
                    },
                },
                Step {
                    id: 6,
                    op: Op::ExpectDelivery { to: 1, token: 3 },
                },
                Step {
                    id: 7,
                    op: Op::ExpectDelivery { to: 2, token: 2 },
                },
                Step {
                    id: 8,
                    op: Op::ExpectNoExtraDeliveries,
                },
            ],
        },
        Case {
            seed: support::mix(seed, 0x22, 3),
            principals: vec![
                PrincipalSpec::restricted(88, vec![]),
                PrincipalSpec::open(89),
            ],
            paused: Vec::new(),
            steps: vec![
                Step {
                    id: 1,
                    op: Op::Message {
                        from: 0,
                        to: 1,
                        token: 5,
                    },
                },
                Step {
                    id: 2,
                    op: Op::ExpectNoDelivery { to: 1 },
                },
                Step {
                    id: 3,
                    op: Op::ExpectActorOnly { node: 1 },
                },
            ],
        },
        Case {
            seed: support::mix(seed, 0x22, 4),
            principals: vec![PrincipalSpec::open(90), PrincipalSpec::open(91)],
            paused: Vec::new(),
            steps: vec![Step {
                id: 1,
                op: Op::RouteOfferCarrier {
                    owner: 0,
                    other: 1,
                    actor: 7,
                    generation: 9,
                },
            }],
        },
    ];
    let mut random = support::Random(support::mix(seed, 0x23, 0));
    for generated in 0..count {
        let token = 1 + (random.next() % 1000) as u16;
        cases.push(Case {
            seed: support::mix(seed, 0x24, generated as u64),
            principals: vec![PrincipalSpec::open(92), PrincipalSpec::open(93)],
            paused: Vec::new(),
            steps: vec![
                Step {
                    id: 1,
                    op: if random.boolean() {
                        Op::Message {
                            from: 0,
                            to: 1,
                            token,
                        }
                    } else {
                        Op::TaggedGossip {
                            from: 0,
                            to: 1,
                            token,
                        }
                    },
                },
                Step {
                    id: 2,
                    op: Op::ExpectDelivery { to: 1, token },
                },
                Step {
                    id: 3,
                    op: Op::ExpectActorOnly { node: 1 },
                },
            ],
        });
    }
    cases
}

#[cfg(test)]
mod tests {
    use super::*;

    fn carrier_case() -> Case {
        Case {
            seed: 4,
            principals: vec![PrincipalSpec::open(1), PrincipalSpec::open(2)],
            paused: Vec::new(),
            steps: vec![Step {
                id: 1,
                op: Op::RouteOfferCarrier {
                    owner: 0,
                    other: 1,
                    actor: 3,
                    generation: 4,
                },
            }],
        }
    }

    #[test]
    fn corrupted_carrier_identity_history_is_rejected_and_minimized() {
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
        let case = carrier_case();
        case.validate().unwrap();
        let corrupt = |case: &Case| -> Result<(), Failure> {
            let mut observation = case.run()?;
            if observation.carrier_checks.len() < 2 {
                return Ok(());
            }
            observation.carrier_checks[1] = true;
            case.check(&observation)
        };
        let failure = corrupt(&case).expect_err("wrong carrier accepted");
        assert_eq!(failure.invariant, "driver.carrier-binding");
        let saved =
            crate::fuzz_ir::SavedCase::new(4, crate::fuzz_ir::Program::Carrier(case.clone()));
        let reduced = crate::fuzz_ir::minimize(&saved, &failure, |candidate| {
            let crate::fuzz_ir::Program::Carrier(case) = &candidate.program else {
                panic!("shrink changed language")
            };
            corrupt(case)
        });
        let crate::fuzz_ir::Program::Carrier(reduced_case) = reduced.program else {
            panic!("shrink changed language")
        };
        reduced_case.validate().unwrap();
        assert_eq!(reduced_case.steps.len(), 1);
        assert_eq!(
            corrupt(&reduced_case).unwrap_err().invariant,
            "driver.carrier-binding"
        );
        let mut without_check = case.clone();
        without_check.steps.clear();
        assert!(corrupt(&without_check).is_ok());
    }
}
