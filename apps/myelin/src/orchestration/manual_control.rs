//! Manual node-control protocol and pure transition core.
//!
//! The core owns durable command/node state and emits explicit effects. It never
//! performs provider, filesystem, network, or process work itself.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use myelin_control_contract::MAX_PROVISION_COUNT;
pub(crate) use myelin_control_contract::{
    CommandKind, CommandRecord, CommandState, KillRequest, NodePhase, Offer as OfferDto,
    OfferSearchRequest, OfferSearchResults, ProviderConfigurationRequest, ProviderReadiness,
    ProviderReadinessKind, ProvisionRequest,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use swactor::actor::{ActorAddress, ActorInterface};
use swactor::runtime::{Ctx, ExternalSender, Runtime};
use swactor_engine::BlockingWorkSender;
use swactor_transport::{CodecRegistry, JsonCodec, NetworkMessage};
use swactor_vastai::OfferBrowseCriteria;

use crate::node_actor::NodeAgentMsg;
use crate::orchestration::actor::OrchestratorMsg;
use crate::orchestration::daemon::{ClusterSnapshot, RuntimeFacts, SnapshotNode, StateDir};
use crate::provisioning::{
    NodeProvisionSpec, PluginNodeHandle, PluginObservation, PluginObservationSink, PluginSink,
    ProvisionEventKind, ProvisionPlugin,
};

pub(crate) const CONTROL_REGISTRY_NAME: &str = "myelin.manual-control";
pub(crate) const SELECTED_OFFER_ID_ENV: &str = "MYELIN_SELECTED_OFFER_ID";
pub(crate) const READ_MODEL_COMMAND_LIMIT: usize = 256;
const MAX_OFFER_SEARCH_RECEIPTS: usize = 256;

fn provision_event_kind_for_phase(phase: NodePhase) -> Option<ProvisionEventKind> {
    match phase {
        NodePhase::Requested => Some(ProvisionEventKind::Requested),
        NodePhase::Creating => Some(ProvisionEventKind::Creating),
        NodePhase::Bootstrapping => Some(ProvisionEventKind::Bootstrapping),
        NodePhase::Joining => Some(ProvisionEventKind::Joining),
        NodePhase::Acknowledging => Some(ProvisionEventKind::Acknowledging),
        NodePhase::Running => Some(ProvisionEventKind::NodeLive),
        NodePhase::Stopped => Some(ProvisionEventKind::NodeStopped),
        NodePhase::KillRequested
        | NodePhase::Stopping
        | NodePhase::StopFailed
        | NodePhase::Orphan => None,
    }
}

pub trait OfferSearchRequestExt {
    fn browse_criteria(&self) -> OfferBrowseCriteria;
}

impl OfferSearchRequestExt for OfferSearchRequest {
    fn browse_criteria(&self) -> OfferBrowseCriteria {
        OfferBrowseCriteria {
            gpu_name_contains: self.gpu_model.clone(),
            min_gpu_ram_mb: self.min_gpu_ram_mb,
            min_compute_cap: self.min_compute_cap,
            min_reliability: self.min_reliability,
            require_verified: self.require_verified.unwrap_or(false),
            min_down_mbps: self.min_download_mbps,
            min_up_mbps: self.min_upload_mbps,
            max_dph_total: self.max_hourly_price,
            blacklist_hosts: self.blacklist_hosts.clone(),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RejoinHello {
    pub run_id: u64,
    pub logical_node_id: u64,
    pub attempt_id: u64,
    pub readiness_id: u64,
    pub selected_offer_id: Option<u64>,
    pub endpoint: String,
    pub swim_node_id: distribution::types::NodeId,
    pub stage_index: u32,
    pub node_actor: ActorAddress,
    #[serde(default)]
    pub artifact_digest: Option<String>,
    #[serde(default)]
    pub deployment_generation: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RejoinBinding {
    pub orchestrator_actor: ActorAddress,
    pub control_generation: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ManualReadModel {
    pub provider: ProviderReadiness,
    pub commands: Vec<CommandRecord>,
    pub nodes: Vec<SnapshotNode>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct FleetReadModel {
    pub provider: ProviderReadiness,
    pub nodes: Vec<SnapshotNode>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum EffectKind {
    Create,
    StartBootstrap,
    CompleteBootstrap,
    Stop,
    Recover,
}

#[derive(Clone, Debug)]
pub(crate) enum ManualAction {
    Persist {
        generation: u64,
        snapshot: ClusterSnapshot,
    },
    Create {
        node_id: u64,
        spec: NodeProvisionSpec,
        selected_offer_id: Option<u64>,
    },
    Recover {
        node_id: u64,
        spec: NodeProvisionSpec,
    },
    StartBootstrap {
        node_id: u64,
    },
    CompleteBootstrap {
        node_id: u64,
    },
    Stop {
        node_id: u64,
        cancel_bootstrap: bool,
    },
    SendRuntimeReadyAck {
        node_id: u64,
        facts: RuntimeFacts,
    },
    SendRejoinReply {
        request_id: u64,
        reply_to: ActorAddress,
        result: Result<RejoinBinding, String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum EffectOutcome {
    Created { provider_ref: String },
    BootstrapStarted,
    BootstrapCompleted,
    Stopped,
    Recovered { provider_ref: Option<String> },
}

#[derive(Clone, Debug)]
enum AfterPersist {
    None,
    CreateMany(Vec<u64>),
    StartBootstrap(u64),
    CompleteBootstrap(u64),
    Stop(u64),
    SendRuntimeReadyAck(u64),
    SendRejoinReply {
        request_id: u64,
        reply_to: ActorAddress,
        binding: RejoinBinding,
    },
}

#[derive(Clone, Debug)]
struct PendingPersist {
    generation: u64,
    snapshot: ClusterSnapshot,
    after: AfterPersist,
}

/// Pure authority for command deduplication, node transitions, persistence
/// barriers, and one-provider-effect-per-node admission.
pub(crate) struct ManualControl {
    snapshot: ClusterSnapshot,
    provider: ProviderReadiness,
    actions: VecDeque<ManualAction>,
    pending_persists: VecDeque<PendingPersist>,
    persistence_in_flight: Option<u64>,
    next_persist_generation: u64,
    in_flight: BTreeMap<u64, EffectKind>,
}

impl ManualControl {
    pub(crate) fn new(snapshot: ClusterSnapshot, provider: ProviderReadiness) -> Self {
        Self {
            snapshot,
            provider,
            actions: VecDeque::new(),
            pending_persists: VecDeque::new(),
            persistence_in_flight: None,
            next_persist_generation: 1,
            in_flight: BTreeMap::new(),
        }
    }

    pub(crate) fn reconcile_active_deployment_intent(
        &mut self,
        active: Option<&crate::provisioning::DeploymentIdentity>,
    ) -> Vec<u64> {
        let Some(active) = active else {
            return Vec::new();
        };
        let mut stale_nodes = Vec::new();
        for node in &mut self.snapshot.nodes {
            if matches!(node.phase, NodePhase::Stopped | NodePhase::Orphan) {
                continue;
            }
            let Some(spec) = node.spec.as_mut() else {
                continue;
            };
            let intent_matches = spec.deployment.as_ref() == Some(active);
            let runtime_matches = node
                .runtime
                .as_ref()
                .and_then(RuntimeFacts::deployment_identity)
                .as_ref()
                == Some(active);
            if intent_matches && runtime_matches {
                continue;
            }
            spec.deployment = Some(active.clone());
            spec.env.retain(|(key, _)| {
                key != "MYELIN_ARTIFACT_DIGEST" && key != "MYELIN_DEPLOYMENT_GENERATION"
            });
            spec.env.push((
                "MYELIN_ARTIFACT_DIGEST".to_owned(),
                active.artifact_digest.clone(),
            ));
            spec.env.push((
                "MYELIN_DEPLOYMENT_GENERATION".to_owned(),
                active.deployment_generation.clone(),
            ));
            node.runtime = None;
            if matches!(
                node.phase,
                NodePhase::Joining | NodePhase::Acknowledging | NodePhase::Running
            ) {
                node.phase = NodePhase::Bootstrapping;
            }
            stale_nodes.push(node.logical_node_id);
        }
        stale_nodes
    }

    pub(crate) fn snapshot(&self) -> &ClusterSnapshot {
        &self.snapshot
    }
    fn latest_persist_generation(&self) -> Option<u64> {
        self.pending_persists
            .back()
            .map(|pending| pending.generation)
    }
    fn persistence_idle(&self) -> bool {
        self.pending_persists.is_empty()
    }

    fn insert_command(&mut self, command: CommandRecord) {
        self.snapshot
            .commands
            .insert(command.command_id.clone(), command);
    }

    pub(crate) fn provider(&self) -> &ProviderReadiness {
        &self.provider
    }

    pub(crate) fn set_provider_validating(&mut self) {
        self.provider.kind = ProviderReadinessKind::Validating;
        self.provider.error = None;
    }

    pub(crate) fn set_provider_validation(&mut self, result: Result<(), String>) {
        match result {
            Ok(()) => {
                self.provider.kind = ProviderReadinessKind::Ready;
                self.provider.error = None;
            }
            Err(error) => {
                self.provider.kind = ProviderReadinessKind::ConfigurationError;
                self.provider.error = Some(error);
            }
        }
    }

    pub(crate) fn begin_recovery(&mut self) {
        if self.provider.kind != ProviderReadinessKind::Ready {
            return;
        }
        let recoverable = self
            .snapshot
            .nodes
            .iter()
            .filter(|node| {
                !matches!(node.phase, NodePhase::Stopped | NodePhase::Orphan)
                    && node.spec.is_some()
                    && !self.in_flight.contains_key(&node.logical_node_id)
            })
            .filter_map(|node| node.spec.clone().map(|spec| (node.logical_node_id, spec)))
            .collect::<Vec<_>>();
        for (node_id, spec) in recoverable {
            if self.dispatch(node_id, EffectKind::Recover).is_ok() {
                self.actions
                    .push_back(ManualAction::Recover { node_id, spec });
            }
        }
    }

    pub(crate) fn read_model(&self) -> ManualReadModel {
        let mut commands = self.snapshot.commands.values().cloned().collect::<Vec<_>>();
        if commands.len() > READ_MODEL_COMMAND_LIMIT {
            commands.drain(..commands.len() - READ_MODEL_COMMAND_LIMIT);
        }
        ManualReadModel {
            provider: self.provider.clone(),
            commands,
            nodes: self.snapshot.nodes.clone(),
        }
    }

    pub(crate) fn fleet_read_model(&self) -> FleetReadModel {
        FleetReadModel {
            provider: self.provider.clone(),
            nodes: self.snapshot.nodes.clone(),
        }
    }

    pub(crate) fn request_provision<F>(
        &mut self,
        request: ProvisionRequest,
        offer_criteria: Option<OfferSearchRequest>,
        mut build_spec: F,
    ) -> Result<&CommandRecord, String>
    where
        F: FnMut(u64) -> Result<NodeProvisionSpec, String>,
    {
        let command_id = validate_command_id(&request.command_id)?;
        if self.snapshot.commands.contains_key(command_id) {
            return Ok(self
                .snapshot
                .commands
                .get(command_id)
                .expect("checked command exists"));
        }
        if request.count == 0 || request.count > MAX_PROVISION_COUNT {
            return Err(format!(
                "provision count must be between 1 and {MAX_PROVISION_COUNT}"
            ));
        }
        if !request.selected_offer_ids.is_empty()
            && request.selected_offer_ids.len() != request.count as usize
        {
            return Err("selected offer count must equal provision count".to_owned());
        }
        if request
            .image
            .as_deref()
            .is_some_and(|image| image.trim().is_empty())
        {
            return Err("runtime image must not be empty".to_owned());
        }
        if self.provider.kind != ProviderReadinessKind::Ready {
            self.insert_command(CommandRecord {
                command_id: command_id.to_owned(),
                kind: CommandKind::Provision,
                state: CommandState::Failed,
                node_ids: Vec::new(),
                error: Some(
                    self.provider
                        .error
                        .clone()
                        .unwrap_or_else(|| "provider is not ready".to_owned()),
                ),
            });
            self.queue_persist(AfterPersist::None);
            return Ok(self
                .snapshot
                .commands
                .get(command_id)
                .expect("inserted command exists"));
        }
        let start_id = self.snapshot.next_node_id;
        let offer_criteria_json = offer_criteria
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|error| format!("serialize selected offer criteria: {error}"))?;
        let mut intents = Vec::with_capacity(request.count as usize);
        for offset in 0..request.count {
            let node_id = start_id
                .checked_add(u64::from(offset))
                .ok_or_else(|| "logical node id space exhausted".to_owned())?;
            let selected_offer_id = request.selected_offer_ids.get(offset as usize).copied();
            let mut spec = build_spec(node_id)?;
            if let Some(image) = request.image.as_ref() {
                spec.image = image.clone();
            }
            if let Some(offer_id) = selected_offer_id {
                spec.env
                    .push((SELECTED_OFFER_ID_ENV.to_owned(), offer_id.to_string()));
                spec.offer_criteria_json = offer_criteria_json.clone();
            }
            intents.push((node_id, spec, selected_offer_id));
        }

        let node_ids = intents
            .iter()
            .map(|(node_id, _, _)| *node_id)
            .collect::<Vec<_>>();
        self.insert_command(CommandRecord {
            command_id: command_id.to_owned(),
            kind: CommandKind::Provision,
            state: CommandState::Persisting,
            node_ids: node_ids.clone(),
            error: None,
        });

        for (node_id, spec, selected_offer_id) in intents {
            let allocated = self.snapshot.allocate_node_id();
            debug_assert_eq!(allocated, node_id);
            self.snapshot.upsert_node(SnapshotNode {
                logical_node_id: node_id,
                spec: Some(spec),
                selected_offer_id,
                provider_ref: None,
                phase: NodePhase::Requested,
                runtime: None,
                last_error: None,
            });
        }
        self.queue_persist(AfterPersist::CreateMany(node_ids));
        Ok(self
            .snapshot
            .commands
            .get(command_id)
            .expect("inserted command exists"))
    }

    pub(crate) fn request_kill(&mut self, request: KillRequest) -> Result<&CommandRecord, String> {
        let command_id = validate_command_id(&request.command_id)?;
        if self.snapshot.commands.contains_key(command_id) {
            return Ok(self
                .snapshot
                .commands
                .get(command_id)
                .expect("checked command exists"));
        }
        let node = self
            .snapshot
            .node_mut(request.logical_node_id)
            .ok_or_else(|| format!("managed node {} does not exist", request.logical_node_id))?;
        if node.phase == NodePhase::Orphan {
            return Err(format!(
                "node {} is unmanaged and cannot be killed",
                request.logical_node_id
            ));
        }
        let already_stopped = node.phase == NodePhase::Stopped;
        if !already_stopped {
            if matches!(
                node.phase,
                NodePhase::Requested
                    | NodePhase::Creating
                    | NodePhase::Bootstrapping
                    | NodePhase::Joining
                    | NodePhase::Acknowledging
            ) && node.last_error.is_none()
            {
                node.last_error = Some("provision cancelled by Kill".to_owned());
            }
            node.phase = NodePhase::KillRequested;
        }
        self.insert_command(CommandRecord {
            command_id: command_id.to_owned(),
            kind: CommandKind::Kill,
            state: if already_stopped {
                CommandState::Succeeded
            } else {
                CommandState::Persisting
            },
            node_ids: vec![request.logical_node_id],
            error: None,
        });
        let wait_for_in_flight = self.in_flight.contains_key(&request.logical_node_id);
        self.queue_persist(if already_stopped || wait_for_in_flight {
            AfterPersist::None
        } else {
            AfterPersist::Stop(request.logical_node_id)
        });
        Ok(self
            .snapshot
            .commands
            .get(command_id)
            .expect("inserted command exists"))
    }

    pub(crate) fn persisted(
        &mut self,
        generation: u64,
        result: Result<(), String>,
    ) -> Result<(), String> {
        if self.persistence_in_flight != Some(generation) {
            return Err(format!("stale persistence completion {generation}"));
        }
        let pending = self
            .pending_persists
            .pop_front()
            .expect("in-flight persistence has queue entry");
        self.persistence_in_flight = None;

        if let Err(error) = result {
            let error = format!("persist control state: {error}");
            self.fail_all_nonterminal(error.clone());
            for pending in std::iter::once(pending).chain(self.pending_persists.drain(..)) {
                if let AfterPersist::SendRejoinReply {
                    request_id,
                    reply_to,
                    ..
                } = pending.after
                {
                    self.actions.push_back(ManualAction::SendRejoinReply {
                        request_id,
                        reply_to,
                        result: Err(error.clone()),
                    });
                }
            }
            return Ok(());
        }
        self.after_persist(pending.after)?;
        self.start_next_persist();
        Ok(())
    }

    pub(crate) fn effect_finished(
        &mut self,
        node_id: u64,
        kind: EffectKind,
        result: Result<EffectOutcome, String>,
    ) -> Result<(), String> {
        if self.in_flight.get(&node_id).copied() != Some(kind) {
            return Err(format!(
                "node {node_id} completed {kind:?} without matching in-flight effect"
            ));
        }
        self.in_flight.remove(&node_id);
        match kind {
            EffectKind::Create => self.created(node_id, result),
            EffectKind::StartBootstrap => self.bootstrap_started(node_id, result),
            EffectKind::CompleteBootstrap => self.bootstrap_completed(node_id, result),
            EffectKind::Stop => self.stopped(node_id, result),
            EffectKind::Recover => self.recovered(node_id, result),
        }
    }

    pub(crate) fn runtime_ready(
        &mut self,
        node_id: u64,
        facts: RuntimeFacts,
    ) -> Result<(), String> {
        let node = self
            .snapshot
            .node_mut(node_id)
            .ok_or_else(|| format!("runtime-ready for unknown node {node_id}"))?;
        if node.phase == NodePhase::Acknowledging && node.runtime.as_ref() == Some(&facts) {
            // A lost ACK (including the worker's reply) must not strand an
            // accepted runtime. Coalesce replay while the durable grant or
            // completion is already pending; never bypass persistence.
            if self.in_flight.get(&node_id) == Some(&EffectKind::CompleteBootstrap)
                || self.pending_persists.iter().any(|pending| {
                    matches!(
                        pending.after,
                        AfterPersist::SendRuntimeReadyAck(id)
                            | AfterPersist::CompleteBootstrap(id) if id == node_id
                    )
                })
            {
                return Ok(());
            }
            self.queue_persist(AfterPersist::SendRuntimeReadyAck(node_id));
            return Ok(());
        }
        if node.phase != NodePhase::Joining {
            return Err(format!(
                "runtime-ready is invalid for node {node_id} in {:?}",
                node.phase
            ));
        }
        let spec = node
            .spec
            .as_ref()
            .ok_or_else(|| format!("node {node_id} has no provision intent"))?;
        if spec
            .stage_index
            .is_some_and(|stage| stage != facts.stage_index)
        {
            return Err(format!("runtime-ready stage mismatch for node {node_id}"));
        }
        if facts.run_id != spec.run_id || facts.attempt_id != spec.attempt_id {
            return Err(format!(
                "runtime-ready identity mismatch for node {node_id}: expected run/attempt {}/{}, got {}/{}",
                spec.run_id, spec.attempt_id, facts.run_id, facts.attempt_id
            ));
        }
        if let Some(expected) = &spec.deployment
            && facts.deployment_identity().as_ref() != Some(expected)
        {
            return Err(format!(
                "runtime-ready deployment identity mismatch for node {node_id}: expected {expected:?}, worker runs {:?}",
                facts.deployment_identity(),
            ));
        }
        node.runtime = Some(facts);
        self.queue_persist(AfterPersist::None);
        Ok(())
    }

    pub(crate) fn join_barrier_satisfied(&mut self, node_id: u64) -> Result<(), String> {
        let node = self
            .snapshot
            .node_mut(node_id)
            .ok_or_else(|| format!("join barrier for unknown node {node_id}"))?;
        if node.phase != NodePhase::Joining || node.runtime.is_none() {
            return Err(format!(
                "join barrier is invalid for node {node_id} in {:?}",
                node.phase
            ));
        }
        node.phase = NodePhase::Acknowledging;
        self.queue_persist(AfterPersist::SendRuntimeReadyAck(node_id));
        Ok(())
    }

    pub(crate) fn node_ack(&mut self, node_id: u64, readiness_id: u64) -> Result<(), String> {
        let node = self
            .snapshot
            .node(node_id)
            .ok_or_else(|| format!("node ACK for unknown node {node_id}"))?;
        if node.phase != NodePhase::Acknowledging
            || node.runtime.as_ref().map(|facts| facts.readiness_id) != Some(readiness_id)
        {
            return Err(format!(
                "node ACK does not match node {node_id} acknowledging attempt"
            ));
        }
        // Replayed durable grants can produce multiple final ACKs before the
        // provider completes. They represent one admission, not new effects.
        if self.in_flight.get(&node_id) == Some(&EffectKind::CompleteBootstrap)
            || self.pending_persists.iter().any(|pending| {
                matches!(pending.after, AfterPersist::CompleteBootstrap(id) if id == node_id)
            })
        {
            return Ok(());
        }
        self.queue_persist(AfterPersist::CompleteBootstrap(node_id));
        Ok(())
    }

    pub(crate) fn terminal_failure(&mut self, node_id: u64, error: String) -> Result<(), String> {
        let node = self
            .snapshot
            .node_mut(node_id)
            .ok_or_else(|| format!("terminal failure for unknown node {node_id}"))?;
        if matches!(
            node.phase,
            NodePhase::Stopped | NodePhase::Orphan | NodePhase::KillRequested | NodePhase::Stopping
        ) {
            return Ok(());
        }
        node.phase = NodePhase::KillRequested;
        node.last_error = Some(error);
        self.queue_persist(if self.in_flight.contains_key(&node_id) {
            AfterPersist::None
        } else {
            AfterPersist::Stop(node_id)
        });
        Ok(())
    }

    pub(crate) fn rejoin(
        &mut self,
        hello: &RejoinHello,
        orchestrator_actor: ActorAddress,
        control_generation: u64,
        request_id: u64,
        reply_to: ActorAddress,
    ) -> Result<RejoinBinding, String> {
        let node = self
            .snapshot
            .node_mut(hello.logical_node_id)
            .ok_or_else(|| format!("rejoin for unknown node {}", hello.logical_node_id))?;
        let spec = node
            .spec
            .as_ref()
            .ok_or_else(|| format!("rejoin node {} has no intent", hello.logical_node_id))?;
        if spec.run_id != hello.run_id
            || spec.attempt_id != hello.attempt_id
            || node.selected_offer_id != hello.selected_offer_id
        {
            return Err(format!(
                "rejoin identity mismatch for node {}",
                hello.logical_node_id
            ));
        }
        if let Some(expected) = &spec.deployment {
            if node.phase != NodePhase::Running
                || !node.runtime.as_ref().is_some_and(|runtime| {
                    runtime.readiness_id == hello.readiness_id
                        && runtime.node_actor == hello.node_actor
                        && runtime.swim_node_id == hello.swim_node_id
                        && runtime.stage_index == hello.stage_index
                })
            {
                return Err(format!(
                    "rejoin cannot replace receipt-validated readiness for node {}",
                    hello.logical_node_id
                ));
            }
            let reported = crate::orchestration::daemon::RuntimeFacts {
                run_id: hello.run_id,
                attempt_id: hello.attempt_id,
                endpoint: hello.endpoint.clone(),
                node_actor: hello.node_actor,
                swim_node_id: hello.swim_node_id,
                stage_index: hello.stage_index,
                readiness_id: hello.readiness_id,
                artifact_digest: hello.artifact_digest.clone(),
                deployment_generation: hello.deployment_generation.clone(),
            };
            if reported.deployment_identity().as_ref() != Some(expected) {
                return Err(format!(
                    "rejoin deployment identity mismatch for node {}: expected {:?}, worker runs {:?}",
                    hello.logical_node_id,
                    expected,
                    reported.deployment_identity(),
                ));
            }
        }
        if matches!(
            node.phase,
            NodePhase::KillRequested
                | NodePhase::Stopping
                | NodePhase::StopFailed
                | NodePhase::Stopped
        ) {
            return Err(format!(
                "rejoin rejected for node {} in phase {:?}",
                hello.logical_node_id, node.phase
            ));
        }
        node.runtime = Some(RuntimeFacts {
            run_id: hello.run_id,
            attempt_id: hello.attempt_id,
            endpoint: hello.endpoint.clone(),
            node_actor: hello.node_actor,
            swim_node_id: hello.swim_node_id,
            stage_index: hello.stage_index,
            readiness_id: hello.readiness_id,
            artifact_digest: hello.artifact_digest.clone(),
            deployment_generation: hello.deployment_generation.clone(),
        });
        node.phase = NodePhase::Running;
        node.last_error = None;
        self.succeed_commands(hello.logical_node_id, CommandKind::Provision);
        let binding = RejoinBinding {
            orchestrator_actor,
            control_generation,
        };
        self.queue_persist(AfterPersist::SendRejoinReply {
            request_id,
            reply_to,
            binding: binding.clone(),
        });
        Ok(binding)
    }

    pub(crate) fn take_actions(&mut self) -> impl Iterator<Item = ManualAction> + '_ {
        self.actions.drain(..)
    }

    fn queue_persist(&mut self, after: AfterPersist) {
        let generation = self.next_persist_generation;
        self.next_persist_generation = self.next_persist_generation.wrapping_add(1).max(1);
        self.pending_persists.push_back(PendingPersist {
            generation,
            snapshot: self.snapshot.clone(),
            after,
        });

        self.start_next_persist();
    }

    fn start_next_persist(&mut self) {
        if self.persistence_in_flight.is_some() {
            return;
        }
        let Some(pending) = self.pending_persists.front() else {
            return;
        };
        self.persistence_in_flight = Some(pending.generation);
        self.actions.push_back(ManualAction::Persist {
            generation: pending.generation,
            snapshot: pending.snapshot.clone(),
        });
    }

    fn after_persist(&mut self, after: AfterPersist) -> Result<(), String> {
        match after {
            AfterPersist::None => Ok(()),
            AfterPersist::CreateMany(node_ids) => {
                for node_id in node_ids {
                    let phase = self.snapshot.node(node_id).map(|node| node.phase);
                    if phase == Some(NodePhase::Requested) {
                        self.dispatch_create(node_id)?;
                    } else if phase == Some(NodePhase::KillRequested) {
                        if let Some(node) = self.snapshot.node_mut(node_id) {
                            node.phase = NodePhase::Stopped;
                            node.last_error = Some("provision cancelled by Kill".to_owned());
                        }
                        self.succeed_commands(node_id, CommandKind::Kill);
                        self.fail_commands(
                            node_id,
                            CommandKind::Provision,
                            "provision cancelled by Kill".to_owned(),
                        );
                        self.queue_persist(AfterPersist::None);
                    }
                }
                Ok(())
            }
            AfterPersist::StartBootstrap(node_id) => {
                if self
                    .snapshot
                    .node(node_id)
                    .is_none_or(|node| node.phase != NodePhase::Bootstrapping)
                {
                    return Ok(());
                }
                self.dispatch(node_id, EffectKind::StartBootstrap)?;
                self.actions
                    .push_back(ManualAction::StartBootstrap { node_id });
                Ok(())
            }
            AfterPersist::CompleteBootstrap(node_id) => {
                if self
                    .snapshot
                    .node(node_id)
                    .is_none_or(|node| node.phase != NodePhase::Acknowledging)
                {
                    return Ok(());
                }
                self.dispatch(node_id, EffectKind::CompleteBootstrap)?;
                self.actions
                    .push_back(ManualAction::CompleteBootstrap { node_id });
                Ok(())
            }
            AfterPersist::Stop(node_id) => self.dispatch_stop(node_id),
            AfterPersist::SendRuntimeReadyAck(node_id) => {
                let Some(node) = self.snapshot.node(node_id) else {
                    return Ok(());
                };
                if node.phase != NodePhase::Acknowledging {
                    return Ok(());
                }
                let facts = node
                    .runtime
                    .clone()
                    .ok_or_else(|| format!("node {node_id} has no runtime-ready facts"))?;
                self.actions
                    .push_back(ManualAction::SendRuntimeReadyAck { node_id, facts });
                Ok(())
            }
            AfterPersist::SendRejoinReply {
                request_id,
                reply_to,
                binding,
            } => {
                self.actions.push_back(ManualAction::SendRejoinReply {
                    request_id,
                    reply_to,
                    result: Ok(binding),
                });
                Ok(())
            }
        }
    }

    fn dispatch_create(&mut self, node_id: u64) -> Result<(), String> {
        let node = self
            .snapshot
            .node_mut(node_id)
            .ok_or_else(|| format!("create for unknown node {node_id}"))?;
        if node.phase != NodePhase::Requested {
            return Err(format!(
                "create is invalid for node {node_id} in {:?}",
                node.phase
            ));
        }
        node.phase = NodePhase::Creating;
        let spec = node
            .spec
            .clone()
            .ok_or_else(|| format!("node {node_id} has no provision intent"))?;
        let selected_offer_id = node.selected_offer_id;
        self.dispatch(node_id, EffectKind::Create)?;
        self.set_commands_running(node_id);
        self.actions.push_back(ManualAction::Create {
            node_id,
            spec,
            selected_offer_id,
        });
        Ok(())
    }

    fn dispatch_stop(&mut self, node_id: u64) -> Result<(), String> {
        if self.in_flight.contains_key(&node_id) {
            return Ok(());
        }
        let node = self
            .snapshot
            .node_mut(node_id)
            .ok_or_else(|| format!("stop for unknown node {node_id}"))?;
        if node.phase == NodePhase::Stopped {
            return Ok(());
        }
        if !matches!(node.phase, NodePhase::KillRequested | NodePhase::StopFailed) {
            return Err(format!(
                "stop is invalid for node {node_id} in {:?}",
                node.phase
            ));
        }
        let cancel_bootstrap = node.provider_ref.is_some();
        node.phase = NodePhase::Stopping;
        self.dispatch(node_id, EffectKind::Stop)?;
        self.set_commands_running(node_id);
        self.actions.push_back(ManualAction::Stop {
            node_id,
            cancel_bootstrap,
        });
        Ok(())
    }

    fn dispatch(&mut self, node_id: u64, kind: EffectKind) -> Result<(), String> {
        if let Some(existing) = self.in_flight.insert(node_id, kind) {
            self.in_flight.insert(node_id, existing);
            return Err(format!(
                "node {node_id} already has {existing:?} in flight; cannot dispatch {kind:?}"
            ));
        }
        Ok(())
    }

    fn created(
        &mut self,
        node_id: u64,
        result: Result<EffectOutcome, String>,
    ) -> Result<(), String> {
        let kill_requested = self
            .snapshot
            .node(node_id)
            .is_some_and(|node| node.phase == NodePhase::KillRequested);
        match result {
            Ok(EffectOutcome::Created { provider_ref }) => {
                let node = self.snapshot.node_mut(node_id).expect("effect node exists");
                node.provider_ref = Some(provider_ref);
                node.phase = if kill_requested {
                    NodePhase::KillRequested
                } else {
                    NodePhase::Bootstrapping
                };
                self.queue_persist(if kill_requested {
                    AfterPersist::Stop(node_id)
                } else {
                    AfterPersist::StartBootstrap(node_id)
                });
                Ok(())
            }
            Ok(other) => Err(format!("create returned unexpected outcome {other:?}")),
            Err(error) => {
                // A lost create response does not prove that no resource was
                // allocated. Reconcile the durable intent before declaring it stopped.
                self.mark_provision_failure_for_cleanup(node_id, error);
                self.queue_persist(AfterPersist::Stop(node_id));
                Ok(())
            }
        }
    }

    fn bootstrap_started(
        &mut self,
        node_id: u64,
        result: Result<EffectOutcome, String>,
    ) -> Result<(), String> {
        match result {
            Ok(EffectOutcome::BootstrapStarted) => {
                let node = self.snapshot.node_mut(node_id).expect("effect node exists");
                if node.phase == NodePhase::KillRequested {
                    self.queue_persist(AfterPersist::Stop(node_id));
                } else {
                    node.phase = NodePhase::Joining;
                    self.queue_persist(AfterPersist::None);
                }
                Ok(())
            }
            Ok(other) => Err(format!(
                "bootstrap start returned unexpected outcome {other:?}"
            )),
            Err(error) => {
                self.mark_provision_failure_for_cleanup(node_id, error);
                self.queue_persist(AfterPersist::Stop(node_id));
                Ok(())
            }
        }
    }

    fn bootstrap_completed(
        &mut self,
        node_id: u64,
        result: Result<EffectOutcome, String>,
    ) -> Result<(), String> {
        match result {
            Ok(EffectOutcome::BootstrapCompleted) => {
                let node = self.snapshot.node_mut(node_id).expect("effect node exists");
                if node.phase == NodePhase::KillRequested {
                    self.queue_persist(AfterPersist::Stop(node_id));
                } else {
                    node.phase = NodePhase::Running;
                    node.last_error = None;
                    self.succeed_commands(node_id, CommandKind::Provision);
                    self.queue_persist(AfterPersist::None);
                }
                Ok(())
            }
            Ok(other) => Err(format!(
                "bootstrap completion returned unexpected outcome {other:?}"
            )),
            Err(error) => {
                self.mark_provision_failure_for_cleanup(node_id, error);
                self.queue_persist(AfterPersist::Stop(node_id));
                Ok(())
            }
        }
    }

    fn recovered(
        &mut self,
        node_id: u64,
        result: Result<EffectOutcome, String>,
    ) -> Result<(), String> {
        match result {
            Ok(EffectOutcome::Recovered { provider_ref }) => {
                let Some(provider_ref) = provider_ref else {
                    let phase = self
                        .snapshot
                        .node(node_id)
                        .map(|node| node.phase)
                        .expect("effect node exists");
                    match phase {
                        NodePhase::Requested | NodePhase::Creating => {
                            let reason = "persisted provisioning request has no provider resource; automatic recreation is disabled".to_owned();
                            let node = self.snapshot.node_mut(node_id).expect("effect node exists");
                            node.phase = NodePhase::Stopped;
                            node.provider_ref = None;
                            node.last_error = Some(reason.clone());
                            self.fail_commands(node_id, CommandKind::Provision, reason);
                            self.queue_persist(AfterPersist::None);
                        }
                        NodePhase::KillRequested | NodePhase::Stopping | NodePhase::StopFailed => {
                            let provision_error = self
                                .snapshot
                                .node(node_id)
                                .and_then(|node| node.last_error.clone());
                            let node = self.snapshot.node_mut(node_id).expect("effect node exists");
                            node.phase = NodePhase::Stopped;
                            node.provider_ref = None;
                            self.succeed_commands(node_id, CommandKind::Kill);
                            if let Some(error) = provision_error {
                                self.fail_commands(node_id, CommandKind::Provision, error);
                            }
                            self.queue_persist(AfterPersist::None);
                        }
                        _ => {
                            self.fail_provision(
                                node_id,
                                "persisted node is absent from the provider".to_owned(),
                            );
                            self.succeed_commands(node_id, CommandKind::Kill);
                            self.queue_persist(AfterPersist::None);
                        }
                    }
                    return Ok(());
                };
                let node = self.snapshot.node_mut(node_id).expect("effect node exists");
                node.provider_ref = Some(provider_ref);
                let deployment_stale = node
                    .spec
                    .as_ref()
                    .and_then(|spec| spec.deployment.clone())
                    .is_some_and(|expected| {
                        node.runtime
                            .as_ref()
                            .and_then(|facts| facts.deployment_identity())
                            .as_ref()
                            != Some(&expected)
                    });
                let after = match node.phase {
                    NodePhase::Requested | NodePhase::Creating | NodePhase::Bootstrapping => {
                        node.phase = NodePhase::Bootstrapping;
                        AfterPersist::StartBootstrap(node_id)
                    }
                    NodePhase::KillRequested | NodePhase::Stopping | NodePhase::StopFailed => {
                        node.phase = NodePhase::KillRequested;
                        AfterPersist::Stop(node_id)
                    }
                    NodePhase::Joining | NodePhase::Acknowledging | NodePhase::Running
                        if deployment_stale =>
                    {
                        // The retained resource runs a stale deployment.
                        // Keep the resource, refresh its mutable state, and
                        // require a fresh join before it may run again.
                        node.phase = NodePhase::Bootstrapping;
                        node.runtime = None;
                        AfterPersist::StartBootstrap(node_id)
                    }
                    NodePhase::Joining
                    | NodePhase::Acknowledging
                    | NodePhase::Running
                    | NodePhase::Stopped
                    | NodePhase::Orphan => AfterPersist::None,
                };
                self.queue_persist(after);
                Ok(())
            }
            Ok(other) => Err(format!("recovery returned unexpected outcome {other:?}")),
            Err(error) => {
                if let Some(node) = self.snapshot.node_mut(node_id) {
                    node.last_error = Some(format!("provider adoption failed: {error}"));
                }
                self.queue_persist(AfterPersist::None);
                Ok(())
            }
        }
    }

    fn provider_stopped(&mut self, run_id: u64, node_id: u64, attempt_id: u64) -> bool {
        if self.in_flight.contains_key(&node_id) {
            return false;
        }
        let Some(node) = self.snapshot.node_mut(node_id) else {
            return false;
        };
        if !matches!(node.phase, NodePhase::Stopping | NodePhase::StopFailed)
            || !node
                .spec
                .as_ref()
                .is_some_and(|spec| spec.run_id == run_id && spec.attempt_id == attempt_id)
        {
            return false;
        }
        node.last_error = None;
        self.stopped(node_id, Ok(EffectOutcome::Stopped)).is_ok()
    }

    fn stopped(
        &mut self,
        node_id: u64,
        result: Result<EffectOutcome, String>,
    ) -> Result<(), String> {
        match result {
            Ok(EffectOutcome::Stopped) => {
                let provision_error = self
                    .snapshot
                    .node(node_id)
                    .and_then(|node| node.last_error.clone());
                let node = self.snapshot.node_mut(node_id).expect("effect node exists");
                node.phase = NodePhase::Stopped;
                self.succeed_commands(node_id, CommandKind::Kill);
                if let Some(error) = provision_error {
                    self.fail_commands(node_id, CommandKind::Provision, error);
                }
                self.queue_persist(AfterPersist::None);
                Ok(())
            }
            Ok(other) => Err(format!("stop returned unexpected outcome {other:?}")),
            Err(error) => {
                let node = self.snapshot.node_mut(node_id).expect("effect node exists");
                node.phase = NodePhase::StopFailed;
                node.last_error = Some(error.clone());
                self.fail_commands(node_id, CommandKind::Kill, error.clone());
                self.fail_commands(
                    node_id,
                    CommandKind::Provision,
                    format!("resource cleanup failed: {error}"),
                );
                self.queue_persist(AfterPersist::None);
                Ok(())
            }
        }
    }

    fn fail_provision(&mut self, node_id: u64, error: String) {
        if let Some(node) = self.snapshot.node_mut(node_id) {
            node.phase = NodePhase::Stopped;
            node.last_error = Some(error.clone());
        }
        self.fail_commands(node_id, CommandKind::Provision, error);
    }

    fn mark_provision_failure_for_cleanup(&mut self, node_id: u64, error: String) {
        if let Some(node) = self.snapshot.node_mut(node_id) {
            node.phase = NodePhase::KillRequested;
            node.last_error = Some(error);
        }
    }

    fn set_commands_running(&mut self, node_id: u64) {
        for command in self.snapshot.commands.values_mut().filter(|command| {
            command.node_ids.contains(&node_id) && command.state == CommandState::Persisting
        }) {
            command.state = CommandState::Running;
        }
    }

    fn succeed_commands(&mut self, node_id: u64, kind: CommandKind) {
        let candidates = self
            .snapshot
            .commands
            .iter()
            .filter(|(_, command)| {
                command.kind == kind
                    && command.node_ids.contains(&node_id)
                    && !command.state.is_terminal()
            })
            .map(|(command_id, command)| (command_id.clone(), command.node_ids.clone()))
            .collect::<Vec<_>>();
        for (command_id, node_ids) in candidates {
            let all_terminal = node_ids.iter().all(|candidate| {
                self.snapshot
                    .node(*candidate)
                    .is_some_and(|node| match kind {
                        CommandKind::Provision => node.phase == NodePhase::Running,
                        CommandKind::Kill => node.phase == NodePhase::Stopped,
                        CommandKind::Migrated => false,
                    })
            });
            if all_terminal {
                let command = self
                    .snapshot
                    .commands
                    .get_mut(&command_id)
                    .expect("candidate command still exists");
                command.state = CommandState::Succeeded;
                command.error = None;
            }
        }
    }

    fn fail_commands(&mut self, node_id: u64, kind: CommandKind, error: String) {
        for command in self.snapshot.commands.values_mut().filter(|command| {
            command.kind == kind
                && command.node_ids.contains(&node_id)
                && !command.state.is_terminal()
        }) {
            command.state = CommandState::Failed;
            command.error = Some(error.clone());
        }
    }

    fn fail_all_nonterminal(&mut self, error: String) {
        for command in self
            .snapshot
            .commands
            .values_mut()
            .filter(|command| !command.state.is_terminal())
        {
            command.state = CommandState::Failed;
            command.error = Some(error.clone());
        }
        for node in &mut self.snapshot.nodes {
            if node.phase != NodePhase::Orphan && node.phase != NodePhase::Stopped {
                node.last_error = Some(error.clone());
            }
        }
    }
}

fn validate_command_id(command_id: &str) -> Result<&str, String> {
    let trimmed = command_id.trim();
    if trimmed.is_empty() {
        return Err("command_id must not be empty".to_owned());
    }
    if trimmed.len() > 128 {
        return Err("command_id must not exceed 128 bytes".to_owned());
    }
    if trimmed != command_id {
        return Err("command_id must not contain leading or trailing whitespace".to_owned());
    }
    Ok(trimmed)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum ManualControlMsg {
    Provision {
        request: ProvisionRequest,
        reply_to: Option<ActorAddress>,
    },
    Kill {
        request: KillRequest,
        reply_to: Option<ActorAddress>,
    },
    Configure {
        request: ProviderConfigurationRequest,
        reply_to: Option<ActorAddress>,
    },
    ProviderValidated {
        work_id: u64,
        error: Option<String>,
    },
    SearchOffers {
        request: OfferSearchRequest,
        reply_to: ActorAddress,
    },
    OfferSearchFinished {
        work_id: u64,
        result: Result<Vec<OfferDto>, String>,
    },
    Query {
        reply_to: ActorAddress,
    },
    QueryFleet {
        reply_to: ActorAddress,
    },
    Flush {
        reply_to: ActorAddress,
    },
    Shutdown {
        reply_to: ActorAddress,
    },
    Cancel {
        reply_to: ActorAddress,
    },
    PersistenceFinished {
        generation: u64,
        error: Option<String>,
    },
    EffectFinished {
        node_id: u64,
        kind: EffectKind,
        effect_id: u64,
        outcome: Option<EffectOutcome>,
        error: Option<String>,
    },
    JoinBarrierSatisfied {
        node_id: u64,
        facts: RuntimeFacts,
    },
    Rejoin {
        request_id: u64,
        hello: RejoinHello,
        reply_to: ActorAddress,
    },
    ProviderTerminalFailure {
        node_id: u64,
        error: String,
    },
    ProviderStopped {
        run_id: u64,
        node_id: u64,
        attempt_id: u64,
        observation_generation: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum ManualControlReply {
    Accepted(CommandRecord),
    Provider(ProviderReadiness),
    Status(ManualReadModel),
    FleetStatus(FleetReadModel),
    Offers(OfferSearchResults),
    RejoinResolved {
        request_id: u64,
        result: Result<RejoinBinding, String>,
    },
    Flushed,
    Rejected(String),
}

pub(crate) type ProviderFactory =
    Arc<dyn Fn() -> Result<Box<dyn ProvisionPlugin>, String> + Send + Sync>;
pub(crate) type SpecBuilder =
    Arc<dyn Fn(u64, ActorAddress) -> Result<NodeProvisionSpec, String> + Send + Sync>;
pub(crate) type ConfigValidator =
    Arc<dyn Fn(ProviderConfigurationRequest) -> Result<(), String> + Send + Sync>;
pub(crate) type OfferSearcher =
    Arc<dyn Fn(OfferSearchRequest) -> Result<Vec<OfferDto>, String> + Send + Sync>;
fn refresh_recovery_routing(
    mut persisted: NodeProvisionSpec,
    current: NodeProvisionSpec,
) -> NodeProvisionSpec {
    const ROUTING_KEYS: &[&str] = &[
        "MYELIN_COORDINATOR_ENDPOINT",
        "MYELIN_ORCHESTRATOR_ACTOR",
        "MYELIN_IROH_RELAY_MODE",
        "MYELIN_IROH_RELAY_URL",
        "MYELIN_IROH_ENDPOINT_ADDR_MASK",
    ];
    persisted
        .env
        .retain(|(key, _)| !ROUTING_KEYS.contains(&key.as_str()));
    persisted.env.extend(
        current
            .env
            .into_iter()
            .filter(|(key, _)| ROUTING_KEYS.contains(&key.as_str())),
    );
    persisted.args = current.args;
    persisted.deployment = current.deployment;
    persisted
}

impl NetworkMessage for ManualControlReply {
    fn type_tag() -> &'static str {
        "myelin::ManualControlReply"
    }
}

pub(crate) fn register_codecs(registry: &mut CodecRegistry) {
    registry
        .register::<ManualControlReply, _>(JsonCodec::<ManualControlReply>::default())
        .expect("unique codec registration");
}

struct NodeLane {
    plugin: Box<dyn ProvisionPlugin>,
    handle: PluginNodeHandle,
}

type SharedLane = Arc<Mutex<Option<NodeLane>>>;

struct LaneObservationSink {
    sink: PluginSink,
    sender: ExternalSender,
    actor: ActorAddress,
    run_id: u64,
    node_id: u64,
    attempt_id: u64,
    generation: u64,
}

impl PluginObservationSink for LaneObservationSink {
    fn observe(&self, observation: PluginObservation) {
        if let PluginObservation::PhaseChanged {
            run_id,
            node_id,
            phase: ProvisionEventKind::NodeStopped,
        } = &observation
        {
            if *run_id == self.run_id && *node_id == self.node_id {
                let _ = self.sender.send_to(
                    self.actor,
                    OrchestratorMsg::Manual(ManualControlMsg::ProviderStopped {
                        run_id: self.run_id,
                        node_id: self.node_id,
                        attempt_id: self.attempt_id,
                        observation_generation: self.generation,
                    }),
                );
            }
            // Only the control owner's fenced state transition publishes a
            // terminal stop to the application; stale lanes cannot clear it.
            return;
        }
        self.sink.observe(observation);
    }
}

type ManualActorWork = Box<dyn FnOnce() + Send + 'static>;
type ManualWorkFailure = Box<dyn FnOnce(String) + Send + 'static>;

struct ManualWork {
    work: Arc<Mutex<Option<ManualActorWork>>>,
    failure: Arc<Mutex<Option<ManualWorkFailure>>>,
}

impl Clone for ManualWork {
    fn clone(&self) -> Self {
        Self {
            work: Arc::clone(&self.work),
            failure: Arc::clone(&self.failure),
        }
    }
}

impl Drop for ManualWork {
    fn drop(&mut self) {
        if Arc::strong_count(&self.work) != 1 {
            return;
        }
        let abandoned = self.work.lock().take();
        if abandoned.is_some() {
            let report = self.failure.lock().take();
            if let Some(report) = report {
                report("manual control work owner stopped before execution".to_owned());
            }
        }
    }
}

struct ManualWorkActor {
    blocking_work: BlockingWorkSender,
}

impl ActorInterface for ManualWorkActor {
    type Incoming = ManualWork;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx, message: Self::Incoming) {
        let Some(work) = message.work.lock().take() else {
            return;
        };
        let failure = Arc::clone(&message.failure);
        let failure_after_panic = Arc::clone(&failure);
        let guarded_work = Box::new(move || {
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).is_err()
                && let Some(report) = failure_after_panic.lock().take()
            {
                report("manual control work panicked".to_owned());
            }
        });
        if self.blocking_work.submit(guarded_work).is_err()
            && let Some(report) = failure.lock().take()
        {
            report("manual control work backend is unavailable".to_owned());
        }
    }
}

/// Actor-backed adapter owned by the orchestrator actor. Filesystem and provider
/// work is delivered to a dedicated actor and reports back as `ManualControlMsg`.
pub(crate) struct ManualActorControl {
    core: ManualControl,
    work_actor: ActorAddress,
    runtime: Runtime,
    sender: ExternalSender,
    state_dir: StateDir,
    sink: PluginSink,
    provider_factory: ProviderFactory,
    spec_builder: SpecBuilder,
    config_validator: Option<ConfigValidator>,
    offer_searcher: Option<OfferSearcher>,
    lanes: BTreeMap<u64, SharedLane>,
    lane_generations: BTreeMap<u64, u64>,
    confirmed_stops: BTreeSet<u64>,
    active_effect_ids: BTreeMap<u64, u64>,
    reported_phases: BTreeMap<u64, NodePhase>,
    persistence_queue: VecDeque<(u64, ClusterSnapshot)>,
    persistence_in_flight: Option<u64>,
    flush_failure: Option<String>,
    shutting_down: bool,
    flush_waiters: Vec<ActorAddress>,
    pending_command_replies: BTreeMap<u64, (ActorAddress, String)>,
    pending_validations: BTreeMap<u64, Option<ActorAddress>>,
    latest_validation_id: Option<u64>,
    pending_offer_searches: BTreeMap<u64, (Option<ActorAddress>, OfferSearchRequest)>,
    offer_search_receipts: BTreeMap<u64, OfferSearchReceipt>,
    next_work_id: u64,
    next_lane_generation: u64,
    control_generation: u64,
}

#[derive(Clone, Debug)]
struct OfferSearchReceipt {
    request: OfferSearchRequest,
    offer_ids: Vec<u64>,
}

pub(crate) struct ManualActorControlConfig {
    pub(crate) state_dir: StateDir,
    pub(crate) sink: PluginSink,
    pub(crate) provider_factory: ProviderFactory,
    pub(crate) spec_builder: SpecBuilder,
    pub(crate) config_validator: Option<ConfigValidator>,
    pub(crate) offer_searcher: Option<OfferSearcher>,
    pub(crate) control_generation: u64,
}

impl ManualActorControl {
    pub(crate) fn new(
        core: ManualControl,
        runtime: Runtime,
        blocking_work: BlockingWorkSender,
        config: ManualActorControlConfig,
    ) -> Self {
        let ManualActorControlConfig {
            state_dir,
            sink,
            provider_factory,
            spec_builder,
            config_validator,
            offer_searcher,
            control_generation,
        } = config;
        let sender = runtime.create_sender();
        let work_actor = runtime
            .spawn(ManualWorkActor { blocking_work })
            .expect("spawn manual control work actor");
        Self {
            core,
            work_actor,
            runtime,
            sender,
            state_dir,
            sink,
            provider_factory,
            spec_builder,
            config_validator,
            offer_searcher,
            lanes: BTreeMap::new(),
            lane_generations: BTreeMap::new(),
            confirmed_stops: BTreeSet::new(),
            active_effect_ids: BTreeMap::new(),
            reported_phases: BTreeMap::new(),
            persistence_queue: VecDeque::new(),
            offer_search_receipts: BTreeMap::new(),
            persistence_in_flight: None,
            flush_failure: None,
            shutting_down: false,
            flush_waiters: Vec::new(),
            pending_command_replies: BTreeMap::new(),
            pending_validations: BTreeMap::new(),
            latest_validation_id: None,
            pending_offer_searches: BTreeMap::new(),
            next_work_id: 0,
            next_lane_generation: 0,
            control_generation,
        }
    }

    pub(crate) fn running_node_actor(&self, logical_node_id: u64) -> Result<ActorAddress, String> {
        let node = self
            .core
            .snapshot()
            .node(logical_node_id)
            .ok_or_else(|| format!("logical node {logical_node_id} does not exist"))?;
        if node.phase != NodePhase::Running {
            return Err(format!(
                "logical node {logical_node_id} is not running (phase={:?})",
                node.phase
            ));
        }
        node.runtime
            .as_ref()
            .map(|runtime| runtime.node_actor)
            .ok_or_else(|| format!("logical node {logical_node_id} has no runtime actor"))
    }

    pub(crate) fn start(&mut self, actor: ActorAddress) {
        self.core.begin_recovery();
        self.dispatch_actions(actor);
    }

    fn allocate_work_id(&mut self) -> u64 {
        let work_id = self.next_work_id;
        self.next_work_id = self
            .next_work_id
            .checked_add(1)
            .expect("manual control work id exhausted");
        work_id
    }

    fn selected_offer_criteria(
        &mut self,
        request: &ProvisionRequest,
    ) -> Result<Option<OfferSearchRequest>, String> {
        if request.selected_offer_ids.is_empty() {
            return Ok(None);
        }
        let search_id = request.search_id.ok_or_else(|| {
            "selected Vast.ai offers require the search_id returned with the offer list".to_owned()
        })?;
        let receipt = self.offer_search_receipts.get(&search_id).ok_or_else(|| {
            "selected Vast.ai offer search is unavailable; refresh offers and select again"
                .to_owned()
        })?;
        if let Some(offer_id) = request
            .selected_offer_ids
            .iter()
            .find(|offer_id| !receipt.offer_ids.contains(offer_id))
        {
            return Err(format!(
                "selected Vast.ai offer {offer_id} was not returned by search {search_id}"
            ));
        }
        Ok(Some(receipt.request.clone()))
    }

    pub(crate) fn handle(&mut self, ctx: &Ctx, msg: ManualControlMsg) {
        if self.shutting_down {
            let error = "manual control is shutting down".to_owned();
            match &msg {
                ManualControlMsg::Provision { reply_to, .. }
                | ManualControlMsg::Kill { reply_to, .. } => {
                    send_command_reply(ctx, *reply_to, Err(error));
                    return;
                }
                ManualControlMsg::Configure { reply_to, .. } => {
                    if let Some(reply_to) = reply_to {
                        let _ = ctx.send(*reply_to, ManualControlReply::Rejected(error));
                    }
                    return;
                }
                ManualControlMsg::SearchOffers { reply_to, .. } => {
                    let _ = ctx.send(*reply_to, ManualControlReply::Rejected(error));
                    return;
                }
                ManualControlMsg::Rejoin {
                    request_id,
                    reply_to,
                    ..
                } => {
                    let _ = ctx.send(
                        *reply_to,
                        ManualControlReply::RejoinResolved {
                            request_id: *request_id,
                            result: Err(error),
                        },
                    );
                    return;
                }
                _ => {}
            }
        }
        match msg {
            ManualControlMsg::Cancel { reply_to } => {
                self.flush_waiters.retain(|actor| *actor != reply_to);
                self.pending_command_replies
                    .retain(|_, (actor, _)| *actor != reply_to);
                for (actor, _) in self.pending_offer_searches.values_mut() {
                    if *actor == Some(reply_to) {
                        *actor = None;
                    }
                }
                for actor in self.pending_validations.values_mut() {
                    if *actor == Some(reply_to) {
                        *actor = None;
                    }
                }
                for pending in &mut self.core.pending_persists {
                    if matches!(&pending.after, AfterPersist::SendRejoinReply { reply_to: actor, .. } if *actor == reply_to)
                    {
                        pending.after = AfterPersist::None;
                    }
                }
                self.core.actions.retain(|action| {
                    !matches!(action, ManualAction::SendRejoinReply { reply_to: actor, .. } if *actor == reply_to)
                });
            }
            ManualControlMsg::Shutdown { reply_to } => {
                self.shutting_down = true;
                self.flush_waiters.push(reply_to);
            }
            ManualControlMsg::Provision { request, reply_to } => {
                let command_id = request.command_id.clone();
                let already_durable = self.core.snapshot().commands.contains_key(&command_id);
                let offer_criteria = if already_durable {
                    Ok(None)
                } else {
                    self.selected_offer_criteria(&request)
                };
                let offer_criteria = match offer_criteria {
                    Ok(criteria) => criteria,
                    Err(error) => {
                        send_command_reply(ctx, reply_to, Err(error));
                        return;
                    }
                };
                let builder = Arc::clone(&self.spec_builder);
                let result = self
                    .core
                    .request_provision(request, offer_criteria, |node_id| {
                        builder(node_id, ctx.self_addr())
                    })
                    .cloned();
                if already_durable || result.is_err() {
                    send_command_reply(ctx, reply_to, result);
                } else if let Some(reply_to) = reply_to {
                    let generation = self
                        .core
                        .latest_persist_generation()
                        .expect("new provision command queues persistence");
                    self.pending_command_replies
                        .insert(generation, (reply_to, command_id));
                }
            }
            ManualControlMsg::Kill { request, reply_to } => {
                let command_id = request.command_id.clone();
                let already_durable = self.core.snapshot().commands.contains_key(&command_id);
                let result = self.core.request_kill(request).cloned();
                if already_durable || result.is_err() {
                    send_command_reply(ctx, reply_to, result);
                } else if let Some(reply_to) = reply_to {
                    let generation = self
                        .core
                        .latest_persist_generation()
                        .expect("new kill command queues persistence");
                    self.pending_command_replies
                        .insert(generation, (reply_to, command_id));
                }
            }
            ManualControlMsg::Configure { request, reply_to } => {
                self.offer_search_receipts.clear();
                self.core.set_provider_validating();
                let Some(validator) = self.config_validator.clone() else {
                    self.core.set_provider_validation(Err(
                        "runtime provider configuration is unsupported".to_owned(),
                    ));
                    if let Some(reply_to) = reply_to {
                        let _ = ctx.send(
                            reply_to,
                            ManualControlReply::Provider(self.core.provider().clone()),
                        );
                    }
                    return;
                };
                let work_id = self.allocate_work_id();
                self.latest_validation_id = Some(work_id);
                self.pending_validations.insert(work_id, reply_to);
                let sender = self.sender.clone();
                let failed_sender = self.sender.clone();
                let actor = ctx.self_addr();
                self.spawn_work(
                    move || {
                        let error = validator(request).err();
                        let _ = sender.send_to(
                            actor,
                            OrchestratorMsg::Manual(ManualControlMsg::ProviderValidated {
                                work_id,
                                error,
                            }),
                        );
                    },
                    move |error| {
                        let _ = failed_sender.send_to(
                            actor,
                            OrchestratorMsg::Manual(ManualControlMsg::ProviderValidated {
                                work_id,
                                error: Some(error),
                            }),
                        );
                    },
                );
            }
            ManualControlMsg::ProviderValidated { work_id, error } => {
                let Some(reply_to) = self.pending_validations.remove(&work_id) else {
                    return;
                };
                if self.latest_validation_id != Some(work_id) {
                    if let Some(reply_to) = reply_to {
                        let _ = ctx.send(
                            reply_to,
                            ManualControlReply::Rejected(
                                "provider validation was superseded".to_owned(),
                            ),
                        );
                    }
                    self.finish_flush_waiters(ctx);
                    return;
                }
                self.latest_validation_id = None;
                self.core.set_provider_validation(error.map_or(Ok(()), Err));
                if self.core.provider().kind == ProviderReadinessKind::Ready
                    && self.lanes.is_empty()
                {
                    self.core.begin_recovery();
                }
                if let Some(reply_to) = reply_to {
                    let _ = ctx.send(
                        reply_to,
                        ManualControlReply::Provider(self.core.provider().clone()),
                    );
                }
            }
            ManualControlMsg::SearchOffers { request, reply_to } => {
                if let Err(error) = request.validate() {
                    let _ = ctx.send(reply_to, ManualControlReply::Rejected(error));
                } else if self.core.provider().kind != ProviderReadinessKind::Ready {
                    let _ = ctx.send(
                        reply_to,
                        ManualControlReply::Rejected(
                            self.core
                                .provider()
                                .error
                                .clone()
                                .unwrap_or_else(|| "provider is not ready".to_owned()),
                        ),
                    );
                } else if let Some(searcher) = self.offer_searcher.clone() {
                    let work_id = self.allocate_work_id();
                    self.pending_offer_searches
                        .insert(work_id, (Some(reply_to), request.clone()));
                    let sender = self.sender.clone();
                    let failed_sender = self.sender.clone();
                    let actor = ctx.self_addr();
                    self.spawn_work(
                        move || {
                            let result = searcher(request);
                            let _ = sender.send_to(
                                actor,
                                OrchestratorMsg::Manual(ManualControlMsg::OfferSearchFinished {
                                    work_id,
                                    result,
                                }),
                            );
                        },
                        move |error| {
                            let _ = failed_sender.send_to(
                                actor,
                                OrchestratorMsg::Manual(ManualControlMsg::OfferSearchFinished {
                                    work_id,
                                    result: Err(error),
                                }),
                            );
                        },
                    );
                } else {
                    let _ = ctx.send(
                        reply_to,
                        ManualControlReply::Rejected(
                            "offer search is available only for Vast.ai".to_owned(),
                        ),
                    );
                }
            }
            ManualControlMsg::OfferSearchFinished { work_id, result } => {
                let Some((reply_to, request)) = self.pending_offer_searches.remove(&work_id) else {
                    return;
                };
                let Some(reply_to) = reply_to else {
                    self.finish_flush_waiters(ctx);
                    return;
                };
                let reply = match result {
                    Ok(offers) => {
                        self.offer_search_receipts.insert(
                            work_id,
                            OfferSearchReceipt {
                                request,
                                offer_ids: offers.iter().map(|offer| offer.offer_id).collect(),
                            },
                        );
                        if self.offer_search_receipts.len() > MAX_OFFER_SEARCH_RECEIPTS {
                            self.offer_search_receipts.pop_first();
                        }
                        ManualControlReply::Offers(OfferSearchResults {
                            search_id: work_id,
                            offers,
                        })
                    }
                    Err(error) => ManualControlReply::Rejected(error),
                };
                let _ = ctx.send(reply_to, reply);
            }
            ManualControlMsg::Query { reply_to } => {
                let _ = ctx.send(reply_to, ManualControlReply::Status(self.core.read_model()));
            }
            ManualControlMsg::QueryFleet { reply_to } => {
                let _ = ctx.send(
                    reply_to,
                    ManualControlReply::FleetStatus(self.core.fleet_read_model()),
                );
            }
            ManualControlMsg::PersistenceFinished { generation, error } => {
                if self.persistence_in_flight != Some(generation) {
                    return;
                }
                self.persistence_in_flight = None;
                let persistence_error = error
                    .as_ref()
                    .map(|error| format!("persist control state: {error}"));
                let persisted = self.core.persisted(generation, error.map_or(Ok(()), Err));
                if let Some(error) = persistence_error.as_ref() {
                    self.flush_failure = Some(error.clone());
                    self.persistence_queue.clear();
                }
                if let Some((reply_to, command_id)) =
                    self.pending_command_replies.remove(&generation)
                {
                    let reply = if let Some(error) = persistence_error.as_ref() {
                        ManualControlReply::Rejected(error.clone())
                    } else {
                        match persisted {
                            Ok(()) => self
                                .core
                                .snapshot()
                                .commands
                                .get(&command_id)
                                .cloned()
                                .map(ManualControlReply::Accepted)
                                .unwrap_or_else(|| {
                                    ManualControlReply::Rejected(format!(
                                        "persisted command {command_id} is absent"
                                    ))
                                }),
                            Err(error) => ManualControlReply::Rejected(error),
                        }
                    };
                    let _ = ctx.send(reply_to, reply);
                }
                if let Some(error) = persistence_error {
                    for (_, (reply_to, _)) in std::mem::take(&mut self.pending_command_replies) {
                        let _ = ctx.send(reply_to, ManualControlReply::Rejected(error.clone()));
                    }
                }
            }
            ManualControlMsg::EffectFinished {
                node_id,
                kind,
                effect_id,
                outcome,
                error,
            } => {
                if self.active_effect_ids.get(&node_id).copied() != Some(effect_id)
                    || self.core.in_flight.get(&node_id).copied() != Some(kind)
                {
                    return;
                }
                self.active_effect_ids.remove(&node_id);
                let result = match (outcome, error) {
                    (Some(outcome), None) => Ok(outcome),
                    (_, Some(error)) => Err(error),
                    (None, None) => Err("provider effect returned no outcome".to_owned()),
                };
                let releases_lane = (kind == EffectKind::Stop && result.is_ok())
                    || (kind == EffectKind::Create && result.is_err())
                    || (kind == EffectKind::Recover
                        && !matches!(
                            &result,
                            Ok(EffectOutcome::Recovered {
                                provider_ref: Some(_)
                            })
                        ));
                let _ = self.core.effect_finished(node_id, kind, result);
                if releases_lane {
                    self.lanes.remove(&node_id);
                    self.lane_generations.remove(&node_id);
                    self.confirmed_stops.remove(&node_id);
                }
                if self.confirmed_stops.remove(&node_id)
                    && let Some(generation) = self.lane_generations.get(&node_id).copied()
                    && let Some(spec) = self
                        .core
                        .snapshot()
                        .node(node_id)
                        .and_then(|node| node.spec.as_ref())
                {
                    self.observe_provider_stopped(
                        spec.run_id,
                        node_id,
                        spec.attempt_id,
                        generation,
                    );
                }
            }
            ManualControlMsg::JoinBarrierSatisfied { node_id, mut facts } => {
                if let Some(spec) = self
                    .core
                    .snapshot()
                    .node(node_id)
                    .and_then(|node| node.spec.as_ref())
                {
                    facts.attempt_id = spec.attempt_id;
                }
                if self.core.runtime_ready(node_id, facts).is_ok() {
                    let _ = self.core.join_barrier_satisfied(node_id);
                }
            }
            ManualControlMsg::Rejoin {
                request_id,
                hello,
                reply_to,
            } => {
                if let Err(error) = self.core.rejoin(
                    &hello,
                    ctx.self_addr(),
                    self.control_generation,
                    request_id,
                    reply_to,
                ) {
                    let _ = ctx.send(
                        reply_to,
                        ManualControlReply::RejoinResolved {
                            request_id,
                            result: Err(error),
                        },
                    );
                }
            }
            ManualControlMsg::Flush { reply_to } => {
                self.flush_waiters.push(reply_to);
            }
            ManualControlMsg::ProviderTerminalFailure { node_id, error } => {
                let _ = self.core.terminal_failure(node_id, error);
            }
            ManualControlMsg::ProviderStopped {
                run_id,
                node_id,
                attempt_id,
                observation_generation,
            } => {
                self.observe_provider_stopped(run_id, node_id, attempt_id, observation_generation);
            }
        }
        self.dispatch_actions(ctx.self_addr());
        self.finish_flush_waiters(ctx);
    }

    pub(crate) fn observe_node_ack(
        &mut self,
        actor: ActorAddress,
        run_id: u64,
        stage_index: u32,
        node_id: u64,
        readiness_id: u64,
    ) {
        if !self
            .core
            .snapshot()
            .node(node_id)
            .and_then(|node| node.runtime.as_ref())
            .is_some_and(|facts| facts.run_id == run_id && facts.stage_index == stage_index)
        {
            return;
        }
        let _ = self.core.node_ack(node_id, readiness_id);
        self.dispatch_actions(actor);
    }

    fn lane_sink(&mut self, actor: ActorAddress, spec: &NodeProvisionSpec) -> PluginSink {
        let generation = self.next_lane_generation;
        self.next_lane_generation = generation
            .checked_add(1)
            .expect("lane generation exhausted");
        self.lane_generations.insert(spec.node_id, generation);
        self.confirmed_stops.remove(&spec.node_id);
        PluginSink::new(Arc::new(LaneObservationSink {
            sink: self.sink.clone(),
            sender: self.sender.clone(),
            actor,
            run_id: spec.run_id,
            node_id: spec.node_id,
            attempt_id: spec.attempt_id,
            generation,
        }))
    }

    fn observe_provider_stopped(
        &mut self,
        run_id: u64,
        node_id: u64,
        attempt_id: u64,
        generation: u64,
    ) {
        if self.lane_generations.get(&node_id).copied() != Some(generation)
            || !self.core.snapshot().node(node_id).is_some_and(|node| {
                matches!(node.phase, NodePhase::Stopping | NodePhase::StopFailed)
                    && node
                        .spec
                        .as_ref()
                        .is_some_and(|spec| spec.run_id == run_id && spec.attempt_id == attempt_id)
            })
        {
            return;
        }
        if self.active_effect_ids.contains_key(&node_id) {
            self.confirmed_stops.insert(node_id);
            return;
        }
        if self.core.provider_stopped(run_id, node_id, attempt_id) {
            self.lanes.remove(&node_id);
            self.lane_generations.remove(&node_id);
        }
    }

    fn emit_phase_changes(&mut self) {
        let run_id = self.core.snapshot().run_id;
        for node in &self.core.snapshot().nodes {
            if self.reported_phases.get(&node.logical_node_id) == Some(&node.phase) {
                continue;
            }
            self.reported_phases
                .insert(node.logical_node_id, node.phase);
            let Some(phase) = provision_event_kind_for_phase(node.phase) else {
                continue;
            };
            self.sink.observe(PluginObservation::PhaseChanged {
                run_id,
                node_id: node.logical_node_id,
                phase,
            });
        }
    }

    fn dispatch_actions(&mut self, actor: ActorAddress) {
        self.emit_phase_changes();
        let actions = self.core.take_actions().collect::<Vec<_>>();
        for action in actions {
            match action {
                ManualAction::Persist {
                    generation,
                    snapshot,
                } => {
                    self.persistence_queue.push_back((generation, snapshot));
                }
                ManualAction::Create {
                    node_id,
                    spec,
                    selected_offer_id,
                } => {
                    let lane = Arc::new(Mutex::new(None));
                    self.lanes.insert(node_id, Arc::clone(&lane));
                    let factory = Arc::clone(&self.provider_factory);
                    let sink = self.lane_sink(actor, &spec);
                    self.spawn_effect(actor, node_id, EffectKind::Create, move || {
                        let mut plugin = factory()?;
                        let provider_ref = plugin.provider_ref_for(&spec);
                        let handle =
                            plugin.create_node_selected(spec.clone(), sink, selected_offer_id)?;
                        *lane.lock() = Some(NodeLane { plugin, handle });
                        Ok(EffectOutcome::Created { provider_ref })
                    });
                }
                ManualAction::Recover { node_id, spec } => {
                    let lane = Arc::new(Mutex::new(None));
                    self.lanes.insert(node_id, Arc::clone(&lane));
                    let factory = Arc::clone(&self.provider_factory);
                    let sink = self.lane_sink(actor, &spec);
                    let spec_builder = Arc::clone(&self.spec_builder);
                    let phase = self.core.snapshot().node(node_id).map(|node| node.phase);
                    self.spawn_effect(actor, node_id, EffectKind::Recover, move || {
                        let current_spec = spec_builder(node_id, actor)?;
                        let spec = refresh_recovery_routing(spec, current_spec);
                        let mut plugin = factory()?;
                        let mut adopted = plugin.adopt_by_spec(&spec, sink.clone())?;
                        if adopted.is_none() && phase == Some(NodePhase::Bootstrapping) {
                            adopted = plugin.prepare_missing_bootstrap(&spec, sink)?;
                        }
                        let provider_ref = adopted.as_ref().map(|node| node.provider_ref.clone());
                        if let Some(adopted) = adopted {
                            *lane.lock() = Some(NodeLane {
                                plugin,
                                handle: adopted.handle,
                            });
                        }
                        Ok(EffectOutcome::Recovered { provider_ref })
                    });
                }
                ManualAction::StartBootstrap { node_id } => {
                    let lane = self.lanes.get(&node_id).cloned();
                    self.spawn_effect(actor, node_id, EffectKind::StartBootstrap, move || {
                        let lane =
                            lane.ok_or_else(|| format!("node {node_id} has no provider lane"))?;
                        let mut guard = lane.lock();
                        let lane = guard.as_mut().ok_or_else(|| {
                            format!("node {node_id} provider lane is uninitialized")
                        })?;
                        lane.plugin.start_bootstrap(&lane.handle)?;
                        Ok(EffectOutcome::BootstrapStarted)
                    });
                }
                ManualAction::CompleteBootstrap { node_id } => {
                    let lane = self.lanes.get(&node_id).cloned();
                    self.spawn_effect(actor, node_id, EffectKind::CompleteBootstrap, move || {
                        let lane =
                            lane.ok_or_else(|| format!("node {node_id} has no provider lane"))?;
                        let mut guard = lane.lock();
                        let lane = guard.as_mut().ok_or_else(|| {
                            format!("node {node_id} provider lane is uninitialized")
                        })?;
                        lane.plugin.complete_bootstrap(&lane.handle)?;
                        Ok(EffectOutcome::BootstrapCompleted)
                    });
                }
                ManualAction::Stop {
                    node_id,
                    cancel_bootstrap,
                } => {
                    let lane = Arc::clone(
                        self.lanes
                            .entry(node_id)
                            .or_insert_with(|| Arc::new(Mutex::new(None))),
                    );
                    let factory = Arc::clone(&self.provider_factory);
                    let spec = self
                        .core
                        .snapshot()
                        .node(node_id)
                        .and_then(|node| node.spec.clone());
                    let sink = if lane.lock().is_none() {
                        spec.as_ref().map(|spec| self.lane_sink(actor, spec))
                    } else {
                        None
                    };
                    self.spawn_effect(actor, node_id, EffectKind::Stop, move || {
                        let mut guard = lane.lock();
                        if guard.is_none() {
                            let spec = spec
                                .ok_or_else(|| format!("node {node_id} has no durable intent"))?;
                            let mut plugin = factory()?;
                            let sink =
                                sink.expect("durable stop intent has a fenced observation sink");
                            match plugin.adopt_by_spec(&spec, sink.clone())? {
                                Some(adopted) => {
                                    *guard = Some(NodeLane {
                                        plugin,
                                        handle: adopted.handle,
                                    });
                                }
                                None => {
                                    let _ = plugin.stop_by_spec(&spec, sink)?;
                                    return Ok(EffectOutcome::Stopped);
                                }
                            }
                        }
                        let lane = guard.as_mut().expect("adopted provider stop lane");
                        if cancel_bootstrap {
                            lane.plugin.cancel_bootstrap(&lane.handle)?;
                        }
                        lane.plugin.stop_node(&lane.handle)?;
                        Ok(EffectOutcome::Stopped)
                    });
                }
                ManualAction::SendRuntimeReadyAck { node_id, facts } => {
                    let _ = self.runtime.send_to(
                        facts.node_actor,
                        NodeAgentMsg::RuntimeReadyAck {
                            run_id: facts.run_id,
                            node_id,
                            stage_index: facts.stage_index,
                            readiness_id: facts.readiness_id,
                        },
                    );
                }
                ManualAction::SendRejoinReply {
                    request_id,
                    reply_to,
                    result,
                } => {
                    let _ = self.runtime.send_to(
                        reply_to,
                        ManualControlReply::RejoinResolved { request_id, result },
                    );
                }
            }
        }
        self.start_next_persistence(actor);
    }

    fn start_next_persistence(&mut self, actor: ActorAddress) {
        if self.persistence_in_flight.is_some() {
            return;
        }
        let Some((generation, snapshot)) = self.persistence_queue.pop_front() else {
            return;
        };
        self.persistence_in_flight = Some(generation);
        let state_dir = self.state_dir.clone();
        let sender = self.sender.clone();
        let failed_sender = self.sender.clone();
        self.spawn_work(
            move || {
                let error = state_dir.save_snapshot(&snapshot).err();
                let _ = sender.send_to(
                    actor,
                    OrchestratorMsg::Manual(ManualControlMsg::PersistenceFinished {
                        generation,
                        error,
                    }),
                );
            },
            move |error| {
                let _ = failed_sender.send_to(
                    actor,
                    OrchestratorMsg::Manual(ManualControlMsg::PersistenceFinished {
                        generation,
                        error: Some(error),
                    }),
                );
            },
        );
    }
    fn finish_flush_waiters(&mut self, ctx: &Ctx) {
        if self.persistence_in_flight.is_some()
            || !self.persistence_queue.is_empty()
            || !self.core.persistence_idle()
            || !self.active_effect_ids.is_empty()
            || !self.pending_validations.is_empty()
            || !self.pending_offer_searches.is_empty()
        {
            return;
        }
        if self.flush_waiters.is_empty() {
            return;
        }
        let failure = self.flush_failure.take();
        for reply_to in self.flush_waiters.drain(..) {
            let reply = failure
                .as_ref()
                .map_or(ManualControlReply::Flushed, |error| {
                    ManualControlReply::Rejected(error.clone())
                });
            let _ = ctx.send(reply_to, reply);
        }
    }

    fn spawn_effect<F>(&mut self, actor: ActorAddress, node_id: u64, kind: EffectKind, work: F)
    where
        F: FnOnce() -> Result<EffectOutcome, String> + Send + 'static,
    {
        let effect_id = self.allocate_work_id();
        assert!(
            self.active_effect_ids.insert(node_id, effect_id).is_none(),
            "manual control dispatched overlapping effects for node {node_id}"
        );
        let sender = self.sender.clone();
        let failed_sender = self.sender.clone();
        self.spawn_work(
            move || {
                let (outcome, error) = match work() {
                    Ok(outcome) => (Some(outcome), None),
                    Err(error) => (None, Some(error)),
                };
                let _ = sender.send_to(
                    actor,
                    OrchestratorMsg::Manual(ManualControlMsg::EffectFinished {
                        node_id,
                        kind,
                        effect_id,
                        outcome,
                        error,
                    }),
                );
            },
            move |error| {
                let _ = failed_sender.send_to(
                    actor,
                    OrchestratorMsg::Manual(ManualControlMsg::EffectFinished {
                        node_id,
                        kind,
                        effect_id,
                        outcome: None,
                        error: Some(error),
                    }),
                );
            },
        );
    }

    fn spawn_work(
        &self,
        work: impl FnOnce() + Send + 'static,
        failure: impl FnOnce(String) + Send + 'static,
    ) {
        let _ = self.runtime.send_to(
            self.work_actor,
            ManualWork {
                work: Arc::new(Mutex::new(Some(Box::new(work)))),
                failure: Arc::new(Mutex::new(Some(Box::new(failure)))),
            },
        );
    }
}

impl Drop for ManualActorControl {
    fn drop(&mut self) {
        let _ = self.runtime.stop_actor(self.work_actor);
    }
}

fn send_command_reply(
    ctx: &Ctx,
    reply_to: Option<ActorAddress>,
    result: Result<CommandRecord, String>,
) {
    let Some(reply_to) = reply_to else {
        return;
    };
    let reply = result
        .map(ManualControlReply::Accepted)
        .unwrap_or_else(ManualControlReply::Rejected);
    let _ = ctx.send(reply_to, reply);
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet, VecDeque};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use distribution::types::NodeId as DistNodeId;
    use proptest::prelude::*;
    use swactor::runtime::{RuntimeConfig, RuntimeParts};
    use swactor_engine::{Engine, SteppingBackend};

    use crate::provisioning::{PluginObservation, PluginObservationSink};
    use crate::tests::fuzz_support::{
        actor_census, assert_actor_delta_at_most, assert_mailboxes_drained, assert_no_poison,
        assert_no_poison_with_context, drive_steps,
    };

    use super::*;

    #[test]
    fn node_phases_publish_explicit_provisioning_events() {
        let expected = [
            (NodePhase::Requested, Some(ProvisionEventKind::Requested)),
            (NodePhase::Creating, Some(ProvisionEventKind::Creating)),
            (
                NodePhase::Bootstrapping,
                Some(ProvisionEventKind::Bootstrapping),
            ),
            (NodePhase::Joining, Some(ProvisionEventKind::Joining)),
            (
                NodePhase::Acknowledging,
                Some(ProvisionEventKind::Acknowledging),
            ),
            (NodePhase::Running, Some(ProvisionEventKind::NodeLive)),
            (NodePhase::Stopped, Some(ProvisionEventKind::NodeStopped)),
            (NodePhase::KillRequested, None),
            (NodePhase::Stopping, None),
            (NodePhase::StopFailed, None),
            (NodePhase::Orphan, None),
        ];
        for (phase, event) in expected {
            assert_eq!(provision_event_kind_for_phase(phase), event);
        }
    }

    #[test]
    fn offer_browsing_does_not_inherit_provisioning_defaults() {
        let request = OfferSearchRequest {
            gpu_model: Some("4090".to_owned()),
            ..OfferSearchRequest::default()
        };

        let criteria = request.browse_criteria();

        assert_eq!(criteria.gpu_name_contains.as_deref(), Some("4090"));
        assert_eq!(
            criteria,
            OfferBrowseCriteria {
                gpu_name_contains: Some("4090".to_owned()),
                ..OfferBrowseCriteria::default()
            }
        );
    }

    #[test]
    fn selected_offer_keeps_the_browse_criteria_that_displayed_it() {
        let request = OfferSearchRequest {
            gpu_model: Some("A100".to_owned()),
            min_reliability: Some(0.97),
            max_hourly_price: Some(1.25),
            ..OfferSearchRequest::default()
        };
        let mut core = ready_core();
        core.request_provision(
            ProvisionRequest {
                command_id: "exact-offer".to_owned(),
                count: 1,
                selected_offer_ids: vec![42],
                search_id: Some(9),
                image: None,
            },
            Some(request.clone()),
            |node_id| Ok(spec(node_id)),
        )
        .unwrap();

        let node = core.snapshot().node(1).expect("allocated node");
        let persisted = node
            .spec
            .as_ref()
            .and_then(|spec| spec.offer_criteria_json.as_deref())
            .expect("selected offer criteria");
        assert_eq!(
            serde_json::from_str::<OfferSearchRequest>(persisted).unwrap(),
            request
        );
    }

    fn spec(node_id: u64) -> NodeProvisionSpec {
        NodeProvisionSpec {
            deployment: None,
            run_id: 7,
            node_id,
            attempt_id: 0,
            stage_index: Some(0),
            image: "test-image".to_owned(),
            env: Vec::new(),
            args: Vec::new(),
            offer_criteria_json: None,
            mounts: Vec::new(),
        }
    }

    #[test]
    fn recovery_uses_current_bootstrap_command_and_routing() {
        let mut persisted = spec(1);
        persisted.args = vec!["test -x /usr/local/bin/myelin-node".to_owned()];
        persisted.env = vec![
            ("PERSISTED".to_owned(), "keep".to_owned()),
            (
                "MYELIN_ORCHESTRATOR_ACTOR".to_owned(),
                "old-actor".to_owned(),
            ),
        ];
        let mut current = spec(1);
        current.args = vec!["exec /usr/local/bin/myelin-node".to_owned()];
        current.env = vec![
            ("CURRENT".to_owned(), "ignore".to_owned()),
            (
                "MYELIN_ORCHESTRATOR_ACTOR".to_owned(),
                "current-actor".to_owned(),
            ),
        ];

        let recovered = refresh_recovery_routing(persisted, current);

        assert_eq!(
            recovered.args,
            ["exec /usr/local/bin/myelin-node".to_owned()]
        );
        assert_eq!(
            recovered.env,
            [
                ("PERSISTED".to_owned(), "keep".to_owned()),
                (
                    "MYELIN_ORCHESTRATOR_ACTOR".to_owned(),
                    "current-actor".to_owned(),
                ),
            ]
        );
    }

    fn ready_core() -> ManualControl {
        ManualControl::new(
            ClusterSnapshot::fresh(7, "test"),
            ProviderReadiness::ready(),
        )
    }

    #[test]
    fn requested_shutdown_does_not_record_expected_provider_exit_as_failure() {
        for phase in [
            NodePhase::Running,
            NodePhase::KillRequested,
            NodePhase::Stopping,
        ] {
            let mut core = ready_core();
            core.request_provision(
                ProvisionRequest {
                    command_id: "provision".to_owned(),
                    count: 1,
                    selected_offer_ids: Vec::new(),
                    search_id: None,
                    image: None,
                },
                None,
                |node_id| Ok(spec(node_id)),
            )
            .unwrap();
            core.snapshot.node_mut(1).unwrap().phase = phase;
            let error = "provider process exited with status None";
            core.terminal_failure(1, error.to_owned()).unwrap();
            let node = core.snapshot.node(1).unwrap();
            if phase == NodePhase::Running {
                assert_eq!(node.phase, NodePhase::KillRequested);
                assert_eq!(node.last_error.as_deref(), Some(error));
            } else {
                assert_eq!(node.phase, phase);
                assert_eq!(node.last_error, None);
            }
        }
    }

    #[test]
    fn read_model_exposes_configured_runtime_image() {
        let core = ManualControl::new(
            ClusterSnapshot::fresh(7, "test"),
            ProviderReadiness::ready_for("vastai", "configured-image:latest")
                .with_provisioning_mode("mock"),
        );

        let status = serde_json::to_value(ManualControlReply::Status(core.read_model())).unwrap();

        assert_eq!(
            status.pointer("/Status/provider/runtime_image"),
            Some(&serde_json::json!("configured-image:latest"))
        );
    }

    fn facts(node_id: u64, readiness_id: u64) -> RuntimeFacts {
        RuntimeFacts {
            artifact_digest: None,
            deployment_generation: None,
            run_id: 7,
            attempt_id: 0,
            endpoint: format!("endpoint-{node_id}"),
            node_actor: ActorAddress::default(),
            swim_node_id: DistNodeId([node_id as u8; 32]),
            stage_index: 0,
            readiness_id,
        }
    }

    /// Stub persistence: acknowledge every snapshot in FIFO order and return
    /// only externally observable provider/network effects.
    fn settle_persistence(core: &mut ManualControl) -> Vec<ManualAction> {
        let mut effects = Vec::new();
        loop {
            let actions = core.take_actions().collect::<Vec<_>>();
            if actions.is_empty() {
                break;
            }
            for action in actions {
                match action {
                    ManualAction::Persist { generation, .. } => {
                        core.persisted(generation, Ok(())).unwrap();
                    }
                    effect => effects.push(effect),
                }
            }
        }
        effects
    }

    fn request_one(core: &mut ManualControl, command_id: &str, offer: Option<u64>) {
        core.request_provision(
            ProvisionRequest {
                command_id: command_id.to_owned(),
                count: 1,
                selected_offer_ids: offer.into_iter().collect(),
                search_id: None,
                image: None,
            },
            None,
            |node_id| Ok(spec(node_id)),
        )
        .unwrap();
    }

    #[test]
    fn provider_readiness_rejects_without_allocating_and_can_be_corrected() {
        let mut core = ManualControl::new(
            ClusterSnapshot::fresh(7, "test"),
            ProviderReadiness::unconfigured_for("vastai", "test-image", "missing key"),
        );
        request_one(&mut core, "not-ready", Some(44));
        settle_persistence(&mut core);
        assert!(core.snapshot().nodes.is_empty());
        assert_eq!(
            core.snapshot().commands["not-ready"].state,
            CommandState::Failed
        );

        core.set_provider_validating();
        assert_eq!(core.provider().kind, ProviderReadinessKind::Validating);
        assert_eq!(core.provider().name, "vastai");
        core.set_provider_validation(Ok(()));
        assert_eq!(core.provider().name, "vastai");
        request_one(&mut core, "ready", Some(44));
        let effects = settle_persistence(&mut core);
        assert!(matches!(
            effects.as_slice(),
            [ManualAction::Create {
                node_id: 1,
                selected_offer_id: Some(44),
                ..
            }]
        ));
    }

    #[test]
    fn full_provision_lifecycle_requires_every_persistence_barrier() {
        let mut core = ready_core();
        request_one(&mut core, "provision", Some(9001));
        let effects = settle_persistence(&mut core);
        assert!(matches!(effects.as_slice(), [ManualAction::Create { .. }]));

        core.effect_finished(
            1,
            EffectKind::Create,
            Ok(EffectOutcome::Created {
                provider_ref: "contract-11".to_owned(),
            }),
        )
        .unwrap();
        assert!(matches!(
            settle_persistence(&mut core).as_slice(),
            [ManualAction::StartBootstrap { node_id: 1 }]
        ));
        core.effect_finished(
            1,
            EffectKind::StartBootstrap,
            Ok(EffectOutcome::BootstrapStarted),
        )
        .unwrap();
        assert!(settle_persistence(&mut core).is_empty());
        assert_eq!(core.snapshot().node(1).unwrap().phase, NodePhase::Joining);

        core.runtime_ready(1, facts(1, 55)).unwrap();
        assert!(settle_persistence(&mut core).is_empty());
        core.join_barrier_satisfied(1).unwrap();
        assert!(matches!(
            settle_persistence(&mut core).as_slice(),
            [ManualAction::SendRuntimeReadyAck { node_id: 1, .. }]
        ));
        // Lose the first acknowledgement. Only a replay of the exact accepted
        // runtime may recover it, and recovery still waits for persistence.
        assert!(core.runtime_ready(1, facts(1, 54)).is_err());
        core.runtime_ready(1, facts(1, 55)).unwrap();
        assert!(matches!(
            settle_persistence(&mut core).as_slice(),
            [ManualAction::SendRuntimeReadyAck { node_id: 1, .. }]
        ));
        core.node_ack(1, 55).unwrap();
        assert!(matches!(
            settle_persistence(&mut core).as_slice(),
            [ManualAction::CompleteBootstrap { node_id: 1 }]
        ));
        core.effect_finished(
            1,
            EffectKind::CompleteBootstrap,
            Ok(EffectOutcome::BootstrapCompleted),
        )
        .unwrap();
        assert!(settle_persistence(&mut core).is_empty());
        assert_eq!(core.snapshot().node(1).unwrap().phase, NodePhase::Running);
        assert_eq!(
            core.snapshot().commands["provision"].state,
            CommandState::Succeeded
        );
        let wire =
            serde_json::to_value(ManualControlReply::FleetStatus(core.fleet_read_model())).unwrap();
        let myelin_control_contract::ControlReply::FleetStatus(fleet) =
            serde_json::from_value(wire).expect("shared client must decode the native fleet reply")
        else {
            panic!("expected fleet reply");
        };
        let runtime = fleet.nodes[0].runtime.as_ref().unwrap();
        assert_eq!(runtime.readiness_id, 55);
        assert_eq!(
            serde_json::to_value(&runtime.swim_node_id).unwrap(),
            serde_json::to_value([1u8; 32]).unwrap()
        );
        assert_eq!(
            serde_json::to_value(&runtime.node_actor).unwrap(),
            serde_json::to_value(ActorAddress::default()).unwrap()
        );
    }

    #[test]
    fn kill_during_create_waits_for_and_stops_the_exact_result() {
        let mut core = ready_core();
        request_one(&mut core, "provision", Some(77));
        assert!(matches!(
            settle_persistence(&mut core).as_slice(),
            [ManualAction::Create { .. }]
        ));

        core.request_kill(KillRequest {
            command_id: "kill".to_owned(),
            logical_node_id: 1,
        })
        .unwrap();
        assert!(settle_persistence(&mut core).is_empty());
        core.effect_finished(
            1,
            EffectKind::Create,
            Ok(EffectOutcome::Created {
                provider_ref: "exact-77".to_owned(),
            }),
        )
        .unwrap();
        assert!(matches!(
            settle_persistence(&mut core).as_slice(),
            [ManualAction::Stop { node_id: 1, .. }]
        ));
        core.effect_finished(1, EffectKind::Stop, Ok(EffectOutcome::Stopped))
            .unwrap();
        settle_persistence(&mut core);
        assert_eq!(core.snapshot().node(1).unwrap().phase, NodePhase::Stopped);
        assert_eq!(
            core.snapshot().commands["kill"].state,
            CommandState::Succeeded
        );
        assert_eq!(
            core.snapshot().commands["provision"].state,
            CommandState::Failed
        );
    }

    #[test]
    fn duplicate_ids_never_dispatch_a_second_effect() {
        let mut core = ready_core();
        request_one(&mut core, "same", None);
        let first = settle_persistence(&mut core);
        request_one(&mut core, "same", None);
        let duplicate = settle_persistence(&mut core);
        assert_eq!(first.len(), 1);
        assert!(duplicate.is_empty());
        assert_eq!(core.snapshot().nodes.len(), 1);
        assert_eq!(core.snapshot().next_node_id, 2);
    }

    #[test]
    fn stop_failure_is_visible_and_new_command_retries_same_node() {
        let mut core = ready_core();
        request_one(&mut core, "provision", None);
        settle_persistence(&mut core);
        core.request_kill(KillRequest {
            command_id: "kill-1".to_owned(),
            logical_node_id: 1,
        })
        .unwrap();
        settle_persistence(&mut core);
        core.effect_finished(
            1,
            EffectKind::Create,
            Ok(EffectOutcome::Created {
                provider_ref: "resource-1".to_owned(),
            }),
        )
        .unwrap();
        settle_persistence(&mut core);
        core.effect_finished(1, EffectKind::Stop, Err("teardown unavailable".to_owned()))
            .unwrap();
        settle_persistence(&mut core);
        assert_eq!(
            core.snapshot().node(1).unwrap().phase,
            NodePhase::StopFailed
        );

        core.request_kill(KillRequest {
            command_id: "kill-2".to_owned(),
            logical_node_id: 1,
        })
        .unwrap();
        assert!(matches!(
            settle_persistence(&mut core).as_slice(),
            [ManualAction::Stop { node_id: 1, .. }]
        ));
    }

    #[test]
    fn recovery_adopts_or_stops_without_issuing_create() {
        for phase in [
            NodePhase::Creating,
            NodePhase::Bootstrapping,
            NodePhase::Joining,
            NodePhase::Acknowledging,
            NodePhase::Running,
            NodePhase::KillRequested,
            NodePhase::Stopping,
            NodePhase::StopFailed,
        ] {
            let mut snapshot = ClusterSnapshot::fresh(7, "test");
            snapshot.next_node_id = 2;
            snapshot.upsert_node(SnapshotNode {
                logical_node_id: 1,
                spec: Some(spec(1)),
                selected_offer_id: Some(99),
                provider_ref: Some("resource-1".to_owned()),
                phase,
                runtime: None,
                last_error: None,
            });
            let mut core = ManualControl::new(snapshot, ProviderReadiness::ready());
            core.begin_recovery();
            assert!(matches!(
                core.take_actions().collect::<Vec<_>>().as_slice(),
                [ManualAction::Recover { node_id: 1, .. }]
            ));
            core.effect_finished(
                1,
                EffectKind::Recover,
                Ok(EffectOutcome::Recovered {
                    provider_ref: Some("resource-1".to_owned()),
                }),
            )
            .unwrap();
            let effects = settle_persistence(&mut core);
            assert!(
                effects
                    .iter()
                    .all(|effect| !matches!(effect, ManualAction::Create { .. }))
            );
            if matches!(phase, NodePhase::Creating | NodePhase::Bootstrapping) {
                assert!(matches!(
                    effects.as_slice(),
                    [ManualAction::StartBootstrap { node_id: 1 }]
                ));
            }
            if matches!(
                phase,
                NodePhase::KillRequested | NodePhase::Stopping | NodePhase::StopFailed
            ) {
                assert!(matches!(
                    effects.as_slice(),
                    [ManualAction::Stop { node_id: 1, .. }]
                ));
            }
        }
    }

    #[test]
    fn missing_resource_during_create_does_not_recreate_rental() {
        for phase in [NodePhase::Requested, NodePhase::Creating] {
            let mut snapshot = ClusterSnapshot::fresh(7, "test");
            snapshot.upsert_node(SnapshotNode {
                logical_node_id: 1,
                spec: Some(spec(1)),
                selected_offer_id: None,
                provider_ref: Some("missing".to_owned()),
                phase,
                runtime: None,
                last_error: None,
            });
            let mut core = ManualControl::new(snapshot, ProviderReadiness::ready());
            core.begin_recovery();
            core.take_actions().for_each(drop);
            core.effect_finished(
                1,
                EffectKind::Recover,
                Ok(EffectOutcome::Recovered { provider_ref: None }),
            )
            .unwrap();
            assert!(settle_persistence(&mut core).is_empty());
            let node = core.snapshot().node(1).unwrap();
            assert_eq!(node.phase, NodePhase::Stopped);
            assert_eq!(node.provider_ref, None);
            assert!(
                node.last_error
                    .as_deref()
                    .is_some_and(|error| error.contains("automatic recreation is disabled"))
            );
        }
    }

    #[test]
    fn missing_resource_during_stop_completes_stop_idempotently() {
        let mut snapshot = ClusterSnapshot::fresh(7, "test");
        snapshot.upsert_node(SnapshotNode {
            logical_node_id: 1,
            spec: Some(spec(1)),
            selected_offer_id: None,
            provider_ref: Some("missing".to_owned()),
            phase: NodePhase::Stopping,
            runtime: None,
            last_error: None,
        });
        let mut core = ManualControl::new(snapshot, ProviderReadiness::ready());
        core.begin_recovery();
        core.take_actions().for_each(drop);
        core.effect_finished(
            1,
            EffectKind::Recover,
            Ok(EffectOutcome::Recovered { provider_ref: None }),
        )
        .unwrap();
        assert!(settle_persistence(&mut core).is_empty());
        assert_eq!(core.snapshot().node(1).unwrap().phase, NodePhase::Stopped);
    }

    #[test]
    fn rejoin_rebinds_to_current_address_and_rejects_wrong_attempt() {
        let mut snapshot = ClusterSnapshot::fresh(7, "test");
        snapshot.upsert_node(SnapshotNode {
            logical_node_id: 1,
            spec: Some(spec(1)),
            selected_offer_id: None,
            provider_ref: Some("resource".to_owned()),
            phase: NodePhase::Joining,
            runtime: None,
            last_error: None,
        });
        snapshot.commands.insert(
            "provision".to_owned(),
            CommandRecord {
                command_id: "provision".to_owned(),
                kind: CommandKind::Provision,
                state: CommandState::Running,
                node_ids: vec![1],
                error: None,
            },
        );
        let mut core = ManualControl::new(snapshot, ProviderReadiness::ready());
        let current = ActorAddress([9; 32]);
        let binding = core
            .rejoin(
                &RejoinHello {
                    artifact_digest: None,
                    deployment_generation: None,
                    run_id: 7,
                    logical_node_id: 1,
                    attempt_id: 0,
                    readiness_id: 0,
                    selected_offer_id: None,
                    endpoint: "endpoint".to_owned(),
                    swim_node_id: DistNodeId([7; 32]),
                    stage_index: 0,
                    node_actor: ActorAddress([8; 32]),
                },
                current,
                12,
                31,
                ActorAddress([6; 32]),
            )
            .unwrap();
        assert_eq!(binding.orchestrator_actor, current);
        assert_eq!(binding.control_generation, 12);
        let actions = core.take_actions().collect::<Vec<_>>();
        let [ManualAction::Persist { generation, .. }] = actions.as_slice() else {
            panic!("rejoin must persist before replying: {actions:?}");
        };
        core.persisted(*generation, Ok(())).unwrap();
        assert!(matches!(
            core.take_actions().collect::<Vec<_>>().as_slice(),
            [ManualAction::SendRejoinReply {
                request_id: 31,
                reply_to,
                result: Ok(persisted_binding),
            }] if *reply_to == ActorAddress([6; 32]) && persisted_binding == &binding
        ));
        let node = core.snapshot().node(1).unwrap();
        assert_eq!(node.phase, NodePhase::Running);
        assert_eq!(
            node.runtime.as_ref().unwrap().node_actor,
            ActorAddress([8; 32])
        );
        assert_eq!(
            core.snapshot().commands["provision"].state,
            CommandState::Succeeded
        );
        assert!(
            core.rejoin(
                &RejoinHello {
                    artifact_digest: None,
                    deployment_generation: None,
                    run_id: 7,
                    logical_node_id: 1,
                    attempt_id: 1,
                    readiness_id: 0,
                    selected_offer_id: None,
                    endpoint: "endpoint".to_owned(),
                    swim_node_id: DistNodeId([7; 32]),
                    stage_index: 0,
                    node_actor: ActorAddress([8; 32]),
                },
                current,
                12,
                32,
                ActorAddress([6; 32]),
            )
            .is_err()
        );
    }

    #[derive(Clone, Debug)]
    struct PendingEffect {
        node_id: u64,
        kind: EffectKind,
    }

    fn absorb_actions(
        core: &mut ManualControl,
        pending: &mut VecDeque<PendingEffect>,
        active: &mut BTreeMap<u64, EffectKind>,
    ) {
        loop {
            let actions = core.take_actions().collect::<Vec<_>>();
            if actions.is_empty() {
                break;
            }
            for action in actions {
                match action {
                    ManualAction::Persist { generation, .. } => {
                        let _ = core.persisted(generation, Ok(()));
                    }
                    ManualAction::Create { node_id, .. } => {
                        assert!(active.insert(node_id, EffectKind::Create).is_none());
                        pending.push_back(PendingEffect {
                            node_id,
                            kind: EffectKind::Create,
                        });
                    }
                    ManualAction::Recover { node_id, .. } => {
                        assert!(active.insert(node_id, EffectKind::Recover).is_none());
                        pending.push_back(PendingEffect {
                            node_id,
                            kind: EffectKind::Recover,
                        });
                    }
                    ManualAction::StartBootstrap { node_id } => {
                        assert!(active.insert(node_id, EffectKind::StartBootstrap).is_none());
                        pending.push_back(PendingEffect {
                            node_id,
                            kind: EffectKind::StartBootstrap,
                        });
                    }
                    ManualAction::CompleteBootstrap { node_id } => {
                        assert!(
                            active
                                .insert(node_id, EffectKind::CompleteBootstrap)
                                .is_none()
                        );
                        pending.push_back(PendingEffect {
                            node_id,
                            kind: EffectKind::CompleteBootstrap,
                        });
                    }
                    ManualAction::Stop { node_id, .. } => {
                        assert!(active.insert(node_id, EffectKind::Stop).is_none());
                        pending.push_back(PendingEffect {
                            node_id,
                            kind: EffectKind::Stop,
                        });
                    }
                    ManualAction::SendRuntimeReadyAck { .. }
                    | ManualAction::SendRejoinReply { .. } => {}
                }
            }
        }
        assert_eq!(&*active, &core.in_flight);
    }

    fn assert_invariants(core: &ManualControl) {
        let mut ids = BTreeSet::new();
        for node in core
            .snapshot()
            .nodes
            .iter()
            .filter(|node| node.logical_node_id != 0)
        {
            assert!(ids.insert(node.logical_node_id));
            assert!(node.logical_node_id < core.snapshot().next_node_id);
            if node.phase == NodePhase::Stopped {
                assert!(!core.in_flight.contains_key(&node.logical_node_id));
            }
            if node.selected_offer_id.is_some() {
                assert!(node.spec.is_some());
            }
        }
        for (command_id, command) in &core.snapshot().commands {
            assert_eq!(command_id, &command.command_id);
            assert!(!command.command_id.trim().is_empty());
            assert!(command.node_ids.iter().all(|id| ids.contains(id)));
        }
        assert!(core.in_flight.keys().all(|node_id| ids.contains(node_id)));
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 128,
            max_shrink_iters: 2_000,
            ..ProptestConfig::default()
        })]

        #[test]
        fn aggressive_random_event_stream_preserves_control_invariants(
            operations in prop::collection::vec(any::<u8>(), 0..=32)
        ) {
            let mut core = ready_core();
            let mut pending = VecDeque::new();
            let mut active = BTreeMap::new();
            let mut next_command = 0_u64;
            absorb_actions(&mut core, &mut pending, &mut active);

            for operation in operations {
                let node_ids = core
                    .snapshot()
                    .nodes
                    .iter()
                    .filter(|node| node.logical_node_id != 0)
                    .map(|node| node.logical_node_id)
                    .collect::<Vec<_>>();
                let selected_node = (!node_ids.is_empty())
                    .then(|| node_ids[usize::from(operation) % node_ids.len()]);
                match operation % 12 {
                    0 | 1 => {
                        let command_id = format!("provision-{next_command}");
                        next_command += 1;
                        let count = u32::from(operation % 3) + 1;
                        let _ = core.request_provision(
                            ProvisionRequest {
                                command_id,
                                count,
                                selected_offer_ids: (0..count)
                                    .map(|offset| 10_000 + u64::from(offset))
                                    .collect(),
                                search_id: None,
                                image: None,
                            },
                            None,
                            |node_id| Ok(spec(node_id)),
                        );
                    }
                    2 => {
                        if let Some(node_id) = selected_node {
                            let _ = core.request_kill(KillRequest {
                                command_id: format!("kill-{next_command}"),
                                logical_node_id: node_id,
                            });
                            next_command += 1;
                        }
                    }
                    3 | 4 => {
                        if let Some(effect) = pending.pop_front() {
                            active.remove(&effect.node_id);
                            let outcome = match effect.kind {
                                EffectKind::Create => EffectOutcome::Created {
                                    provider_ref: format!("resource-{}", effect.node_id),
                                },
                                EffectKind::StartBootstrap => EffectOutcome::BootstrapStarted,
                                EffectKind::CompleteBootstrap => EffectOutcome::BootstrapCompleted,
                                EffectKind::Stop => EffectOutcome::Stopped,
                                EffectKind::Recover => EffectOutcome::Recovered {
                                    provider_ref: Some(format!("resource-{}", effect.node_id)),
                                },
                            };
                            let result = if operation % 4 == 0 {
                                Err(format!("injected-{}", operation))
                            } else {
                                Ok(outcome)
                            };
                            let _ = core.effect_finished(effect.node_id, effect.kind, result);
                        }
                    }
                    5 => {
                        if let Some(node_id) = selected_node {
                            let _ = core.runtime_ready(node_id, facts(node_id, u64::from(operation)));
                        }
                    }
                    6 => {
                        if let Some(node_id) = selected_node {
                            let _ = core.join_barrier_satisfied(node_id);
                        }
                    }
                    7 => {
                        if let Some(node_id) = selected_node {
                            let readiness = core
                                .snapshot()
                                .node(node_id)
                                .and_then(|node| node.runtime.as_ref())
                                .map_or(u64::MAX, |facts| facts.readiness_id);
                            let _ = core.node_ack(node_id, readiness);
                        }
                    }
                    8 => {
                        if let Some(node_id) = selected_node {
                            let _ = core.terminal_failure(
                                node_id,
                                format!("terminal-{}", operation),
                            );
                        }
                    }
                    9 => {
                        core.set_provider_validating();
                        core.set_provider_validation(if operation & 0x80 == 0 {
                            Ok(())
                        } else {
                            Err("invalid config".to_owned())
                        });
                    }
                    10 => {
                        core.begin_recovery();
                    }
                    _ => {
                        if let Some(existing) = core.snapshot().commands.keys().next().cloned() {
                            let _ = core.request_provision(
                                ProvisionRequest {
                                    command_id: existing,
                                    count: 1,
                                    selected_offer_ids: Vec::new(),
                                    search_id: None,
                                    image: None,
                                },
                                None,
                                |node_id| Ok(spec(node_id)),
                            );
                        }
                    }
                }
                absorb_actions(&mut core, &mut pending, &mut active);
                assert_invariants(&core);
            }
        }
    }

    fn drive_rental_free_system(core: &mut ManualControl, resources: &mut BTreeSet<u64>) {
        for _ in 0..10_000 {
            let actions = core.take_actions().collect::<Vec<_>>();
            if actions.is_empty() {
                let joining = core
                    .snapshot()
                    .nodes
                    .iter()
                    .filter(|node| node.phase == NodePhase::Joining && node.runtime.is_none())
                    .map(|node| node.logical_node_id)
                    .collect::<Vec<_>>();
                if joining.is_empty() {
                    return;
                }
                for node_id in joining {
                    core.runtime_ready(node_id, facts(node_id, node_id + 100))
                        .unwrap();
                    core.join_barrier_satisfied(node_id).unwrap();
                }
                continue;
            }
            for action in actions {
                match action {
                    ManualAction::Persist {
                        generation,
                        snapshot,
                    } => {
                        let encoded = serde_json::to_vec(&snapshot).unwrap();
                        let decoded: ClusterSnapshot = serde_json::from_slice(&encoded).unwrap();
                        assert_eq!(
                            decoded.schema_version,
                            crate::orchestration::daemon::SNAPSHOT_SCHEMA_VERSION
                        );
                        assert_eq!(decoded.next_node_id, snapshot.next_node_id);
                        core.persisted(generation, Ok(())).unwrap();
                    }
                    ManualAction::Create {
                        node_id,
                        spec,
                        selected_offer_id,
                    } => {
                        if let Some(offer_id) = selected_offer_id {
                            assert!(spec.env.iter().any(|(name, value)| {
                                name == SELECTED_OFFER_ID_ENV && value == &offer_id.to_string()
                            }));
                        }
                        assert!(resources.insert(node_id));
                        core.effect_finished(
                            node_id,
                            EffectKind::Create,
                            Ok(EffectOutcome::Created {
                                provider_ref: format!("resource-{node_id}"),
                            }),
                        )
                        .unwrap();
                    }
                    ManualAction::Recover { node_id, .. } => {
                        let provider_ref = resources
                            .contains(&node_id)
                            .then(|| format!("resource-{node_id}"));
                        core.effect_finished(
                            node_id,
                            EffectKind::Recover,
                            Ok(EffectOutcome::Recovered { provider_ref }),
                        )
                        .unwrap();
                    }
                    ManualAction::StartBootstrap { node_id } => {
                        core.effect_finished(
                            node_id,
                            EffectKind::StartBootstrap,
                            Ok(EffectOutcome::BootstrapStarted),
                        )
                        .unwrap();
                    }
                    ManualAction::CompleteBootstrap { node_id } => {
                        core.effect_finished(
                            node_id,
                            EffectKind::CompleteBootstrap,
                            Ok(EffectOutcome::BootstrapCompleted),
                        )
                        .unwrap();
                    }
                    ManualAction::Stop { node_id, .. } => {
                        resources.remove(&node_id);
                        core.effect_finished(node_id, EffectKind::Stop, Ok(EffectOutcome::Stopped))
                            .unwrap();
                    }
                    ManualAction::SendRuntimeReadyAck { node_id, facts } => {
                        core.node_ack(node_id, facts.readiness_id).unwrap();
                    }
                    ManualAction::SendRejoinReply { .. } => {}
                }
            }
        }
        panic!("rental-free control harness did not quiesce");
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 128,
            max_shrink_iters: 2_000,
            ..ProptestConfig::default()
        })]

        #[test]
        fn rental_free_end_to_end_sequences_converge(
            operations in prop::collection::vec((any::<u8>(), any::<u8>()), 0..=32)
        ) {
            let mut core = ready_core();
            let mut resources = BTreeSet::new();
            let mut command_serial = 0_u64;

            for (kind, selector) in operations {
                match kind % 6 {
                    0 | 1 => {
                        let count = u32::from(selector % 2) + 1;
                        let command_id = format!("provision-{command_serial}");
                        command_serial += 1;
                        core.request_provision(
                            ProvisionRequest {
                                command_id,
                                count,
                                selected_offer_ids: (0..count)
                                    .map(|offset| 100_000 + command_serial * 8 + u64::from(offset))
                                    .collect(),
                                search_id: None,
                                image: None,
                            },
                            None,
                            |node_id| Ok(spec(node_id)),
                        )
                        .unwrap();
                    }
                    2 => {
                        let live = core
                            .snapshot()
                            .nodes
                            .iter()
                            .filter(|node| node.phase != NodePhase::Stopped)
                            .map(|node| node.logical_node_id)
                            .collect::<Vec<_>>();
                        if !live.is_empty() {
                            core.request_kill(KillRequest {
                                command_id: format!("kill-{command_serial}"),
                                logical_node_id: live[usize::from(selector) % live.len()],
                            })
                            .unwrap();
                            command_serial += 1;
                        }
                    }
                    3 => {
                        drive_rental_free_system(&mut core, &mut resources);
                        let encoded = serde_json::to_vec(core.snapshot()).unwrap();
                        let snapshot: ClusterSnapshot = serde_json::from_slice(&encoded).unwrap();
                        core = ManualControl::new(snapshot, ProviderReadiness::ready());
                        core.begin_recovery();
                    }
                    4 => {
                        core.set_provider_validating();
                        core.set_provider_validation(Err("injected invalid config".to_owned()));
                        core.request_provision(
                            ProvisionRequest {
                                command_id: format!("rejected-{command_serial}"),
                                count: 1,
                                selected_offer_ids: vec![200_000 + command_serial],
                                search_id: None,
                                image: None,
                            },
                            None,
                            |node_id| Ok(spec(node_id)),
                        )
                        .unwrap();
                        command_serial += 1;
                        core.set_provider_validation(Ok(()));
                    }
                    _ => {
                        if let Some(existing) = core.snapshot().commands.keys().next().cloned() {
                            let before = core.snapshot().next_node_id;
                            core.request_provision(
                                ProvisionRequest {
                                    command_id: existing,
                                    count: 1,
                                    selected_offer_ids: vec![u64::from(selector)],
                                    search_id: None,
                                    image: None,
                                },
                                None,
                                |node_id| Ok(spec(node_id)),
                            )
                            .unwrap();
                            prop_assert_eq!(core.snapshot().next_node_id, before);
                        }
                    }
                }
                drive_rental_free_system(&mut core, &mut resources);
                assert_invariants(&core);
            }

            let live = core
                .snapshot()
                .nodes
                .iter()
                .filter(|node| node.phase != NodePhase::Stopped)
                .map(|node| node.logical_node_id)
                .collect::<Vec<_>>();
            for node_id in live {
                core.request_kill(KillRequest {
                    command_id: format!("cleanup-{node_id}"),
                    logical_node_id: node_id,
                })
                .unwrap();
            }
            drive_rental_free_system(&mut core, &mut resources);
            prop_assert!(resources.is_empty());
            prop_assert!(core.snapshot().nodes.iter().all(|node| node.phase == NodePhase::Stopped));
            prop_assert!(core.snapshot().commands.values().all(|command| command.state.is_terminal()));
        }
    }

    struct DiscardObservations;

    impl PluginObservationSink for DiscardObservations {
        fn observe(&self, _observation: PluginObservation) {}
    }

    struct ScriptedPlugin {
        resources: Arc<Mutex<BTreeSet<u64>>>,
    }

    impl ProvisionPlugin for ScriptedPlugin {
        fn create_node(
            &mut self,
            spec: NodeProvisionSpec,
            _sink: PluginSink,
        ) -> Result<PluginNodeHandle, String> {
            match spec.node_id % 7 {
                0 => return Err("scripted provider create failure".to_owned()),
                1 => panic!("scripted provider callback panic"),
                _ => {}
            }
            if !self.resources.lock().insert(spec.node_id) {
                return Err(format!("duplicate resource for node {}", spec.node_id));
            }
            Ok(PluginNodeHandle {
                id: spec.node_id,
                provider_process_id: None,
            })
        }

        fn create_node_selected(
            &mut self,
            spec: NodeProvisionSpec,
            sink: PluginSink,
            _selected_offer_id: Option<u64>,
        ) -> Result<PluginNodeHandle, String> {
            self.create_node(spec, sink)
        }

        fn start_bootstrap(&mut self, handle: &PluginNodeHandle) -> Result<(), String> {
            if handle.id.is_multiple_of(11) {
                return Err("scripted bootstrap failure".to_owned());
            }
            Ok(())
        }

        fn complete_bootstrap(&mut self, _handle: &PluginNodeHandle) -> Result<(), String> {
            Ok(())
        }

        fn stop_node(&mut self, handle: &PluginNodeHandle) -> Result<(), String> {
            self.resources.lock().remove(&handle.id);
            Ok(())
        }

        fn stop_by_spec(
            &mut self,
            spec: &NodeProvisionSpec,
            _sink: PluginSink,
        ) -> Result<bool, String> {
            Ok(self.resources.lock().remove(&spec.node_id))
        }

        fn provider_ref_for(&self, spec: &NodeProvisionSpec) -> String {
            if spec.node_id.is_multiple_of(5) {
                String::new()
            } else {
                format!("scripted-resource-{}", spec.node_id)
            }
        }
    }

    #[derive(Clone, Debug, Default)]
    struct ManualActorEvidence {
        lanes: usize,
        lane_ids: Vec<u64>,
        persistence_queue: Vec<u64>,
        persistence_in_flight: Option<u64>,
        pending_command_replies: Vec<u64>,
        flush_waiters: usize,
        pending_validations: Vec<u64>,
        pending_offer_searches: Vec<u64>,
        active_effects: Vec<(u64, EffectKind, u64)>,
        node_ids: Vec<u64>,
        node_phases: Vec<(u64, NodePhase)>,
    }

    impl ManualActorEvidence {
        fn capture(control: &ManualActorControl) -> Self {
            Self {
                lanes: control.lanes.len(),
                lane_ids: control.lanes.keys().copied().collect(),
                persistence_queue: control
                    .persistence_queue
                    .iter()
                    .map(|(generation, _)| *generation)
                    .collect(),
                persistence_in_flight: control.persistence_in_flight,
                pending_command_replies: control.pending_command_replies.keys().copied().collect(),
                flush_waiters: control.flush_waiters.len(),
                pending_validations: control.pending_validations.keys().copied().collect(),
                pending_offer_searches: control.pending_offer_searches.keys().copied().collect(),
                active_effects: control
                    .active_effect_ids
                    .iter()
                    .map(|(node_id, effect_id)| {
                        let kind = *control
                            .core
                            .in_flight
                            .get(node_id)
                            .expect("actor effect identity matches core effect");
                        (*node_id, kind, *effect_id)
                    })
                    .collect(),
                node_ids: control
                    .core
                    .snapshot()
                    .nodes
                    .iter()
                    .filter(|node| node.logical_node_id != 0)
                    .map(|node| node.logical_node_id)
                    .collect(),
                node_phases: control
                    .core
                    .snapshot()
                    .nodes
                    .iter()
                    .filter(|node| node.logical_node_id != 0)
                    .map(|node| (node.logical_node_id, node.phase))
                    .collect(),
            }
        }

        fn pending_count(&self) -> usize {
            self.persistence_queue.len()
                + usize::from(self.persistence_in_flight.is_some())
                + self.pending_command_replies.len()
                + self.flush_waiters
                + self.pending_validations.len()
                + self.pending_offer_searches.len()
                + self.active_effects.len()
        }

        fn persistence_drained(&self) -> bool {
            self.persistence_in_flight.is_none() && self.persistence_queue.is_empty()
        }
    }

    struct ManualHarnessActor {
        control: ManualActorControl,
        evidence: Arc<Mutex<ManualActorEvidence>>,
    }

    impl ManualHarnessActor {
        fn record_evidence(&self) {
            *self.evidence.lock() = ManualActorEvidence::capture(&self.control);
        }
    }

    impl ActorInterface for ManualHarnessActor {
        type Incoming = OrchestratorMsg;
        type Response = ();

        fn on_start(&mut self, ctx: &Ctx) {
            self.control.start(ctx.self_addr());
            self.record_evidence();
        }

        fn handle(&mut self, ctx: &Ctx, message: Self::Incoming) {
            match message {
                OrchestratorMsg::Manual(message) => self.control.handle(ctx, message),
                OrchestratorMsg::ObserveNodeRuntimeReadyAck {
                    run_id,
                    node_id,
                    stage_index,
                    readiness_id,
                } => self.control.observe_node_ack(
                    ctx.self_addr(),
                    run_id,
                    stage_index,
                    node_id,
                    readiness_id,
                ),
                _ => {}
            }
            self.record_evidence();
        }
    }

    fn spawn_manual_harness(
        core: ManualControl,
        runtime: &Runtime,
        engine: &Engine,
        state_dir: StateDir,
        provider_factory: ProviderFactory,
    ) -> ActorAddress {
        let control = ManualActorControl::new(
            core,
            runtime.clone(),
            engine.handle().blocking_work_sender(),
            ManualActorControlConfig {
                state_dir,
                sink: PluginSink::new(Arc::new(DiscardObservations)),
                provider_factory,
                spec_builder: Arc::new(|node_id, _| Ok(spec(node_id))),
                config_validator: None,
                offer_searcher: None,
                control_generation: 42,
            },
        );
        runtime
            .spawn(ManualHarnessActor {
                control,
                evidence: Arc::new(Mutex::new(ManualActorEvidence::default())),
            })
            .unwrap()
    }

    struct DeferredStopPlugin {
        observer: Arc<Mutex<Vec<PluginSink>>>,
        resources: Arc<Mutex<BTreeSet<u64>>>,
        complete_before_return: bool,
        fail_create: bool,
        dropped: Arc<Mutex<usize>>,
    }

    impl ProvisionPlugin for DeferredStopPlugin {
        fn create_node(
            &mut self,
            spec: NodeProvisionSpec,
            sink: PluginSink,
        ) -> Result<PluginNodeHandle, String> {
            self.observer.lock().push(sink);
            assert!(self.resources.lock().insert(spec.node_id));
            if self.fail_create {
                return Err("rental response unavailable".to_owned());
            }
            Ok(PluginNodeHandle {
                id: spec.node_id,
                provider_process_id: None,
            })
        }

        fn adopt_by_spec(
            &mut self,
            spec: &NodeProvisionSpec,
            sink: PluginSink,
        ) -> Result<Option<crate::provisioning::AdoptedNode>, String> {
            self.observer.lock().push(sink);
            if !self.resources.lock().contains(&spec.node_id) {
                return Ok(None);
            }
            Ok(Some(crate::provisioning::AdoptedNode {
                handle: PluginNodeHandle {
                    id: spec.node_id,
                    provider_process_id: None,
                },
                provider_ref: self.provider_ref_for(spec),
            }))
        }

        fn start_bootstrap(&mut self, _handle: &PluginNodeHandle) -> Result<(), String> {
            Ok(())
        }

        fn complete_bootstrap(&mut self, _handle: &PluginNodeHandle) -> Result<(), String> {
            Ok(())
        }

        fn stop_node(&mut self, handle: &PluginNodeHandle) -> Result<(), String> {
            if self.complete_before_return {
                assert!(self.resources.lock().remove(&handle.id));
                self.observer
                    .lock()
                    .last()
                    .unwrap()
                    .observe(PluginObservation::PhaseChanged {
                        run_id: 7,
                        node_id: handle.id,
                        phase: ProvisionEventKind::NodeStopped,
                    });
            }
            Err("provider cleanup is pending".to_owned())
        }
    }

    impl Drop for DeferredStopPlugin {
        fn drop(&mut self) {
            *self.dropped.lock() += 1;
        }
    }

    #[test]
    fn provider_stop_confirmation_survives_both_effect_completion_orders() {
        for (complete_before_return, fail_create) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let parts = RuntimeParts::new(RuntimeConfig::default());
            let runtime = parts.runtime().clone();
            let backend = SteppingBackend::new();
            let engine = Engine::new(parts, backend.clone()).unwrap();
            let temp = tempfile::tempdir().unwrap();
            let state_dir = StateDir::new(temp.path());
            let observer = Arc::new(Mutex::new(Vec::<PluginSink>::new()));
            let provider_observer = Arc::clone(&observer);
            let dropped = Arc::new(Mutex::new(0));
            let provider_dropped = Arc::clone(&dropped);
            let resources = Arc::new(Mutex::new(BTreeSet::new()));
            let provider_resources = Arc::clone(&resources);
            let actor = spawn_manual_harness(
                ready_core(),
                &runtime,
                &engine,
                state_dir.clone(),
                Arc::new(move || {
                    Ok(Box::new(DeferredStopPlugin {
                        observer: Arc::clone(&provider_observer),
                        resources: Arc::clone(&provider_resources),
                        complete_before_return,
                        fail_create,
                        dropped: Arc::clone(&provider_dropped),
                    }))
                }),
            );
            send_manual(
                &runtime,
                actor,
                ManualControlMsg::Provision {
                    request: ProvisionRequest {
                        command_id: "provision".to_owned(),
                        count: 1,
                        selected_offer_ids: Vec::new(),
                        search_id: None,
                        image: None,
                    },
                    reply_to: None,
                },
            );
            settle_manual_work(&backend);
            send_manual(
                &runtime,
                actor,
                ManualControlMsg::Kill {
                    request: KillRequest {
                        command_id: "kill".to_owned(),
                        logical_node_id: 1,
                    },
                    reply_to: None,
                },
            );
            settle_manual_work(&backend);
            if !complete_before_return {
                let snapshot = state_dir.load_snapshot().unwrap();
                assert_eq!(snapshot.node(1).unwrap().phase, NodePhase::StopFailed);
                assert_eq!(
                    *dropped.lock(),
                    usize::from(fail_create),
                    "pending cleanup retains its provider owner"
                );
                assert!(
                    resources.lock().contains(&1),
                    "unconfirmed cleanup must not lose the rental"
                );
                let mut control = ManualControl::new(snapshot, ProviderReadiness::ready());
                assert!(!control.provider_stopped(7, 1, spec(1).attempt_id + 1));
                assert_eq!(
                    control.snapshot().node(1).unwrap().phase,
                    NodePhase::StopFailed
                );
                if fail_create {
                    // The failed create's observer names the same run/node/attempt,
                    // but cannot stop the owner subsequently adopted for cleanup.
                    observer
                        .lock()
                        .first()
                        .unwrap()
                        .observe(PluginObservation::PhaseChanged {
                            run_id: 7,
                            node_id: 1,
                            phase: ProvisionEventKind::NodeStopped,
                        });
                    settle_manual_work(&backend);
                    assert_eq!(
                        state_dir.load_snapshot().unwrap().node(1).unwrap().phase,
                        NodePhase::StopFailed
                    );
                }
                observer
                    .lock()
                    .last()
                    .unwrap()
                    .observe(PluginObservation::PhaseChanged {
                        run_id: 8,
                        node_id: 1,
                        phase: ProvisionEventKind::NodeStopped,
                    });
                settle_manual_work(&backend);
                assert_eq!(
                    state_dir.load_snapshot().unwrap().node(1).unwrap().phase,
                    NodePhase::StopFailed
                );
                assert!(resources.lock().remove(&1));
                observer
                    .lock()
                    .last()
                    .unwrap()
                    .observe(PluginObservation::PhaseChanged {
                        run_id: 7,
                        node_id: 1,
                        phase: ProvisionEventKind::NodeStopped,
                    });
                settle_manual_work(&backend);
            }
            let durable = state_dir.load_snapshot().unwrap();
            let stopped = durable.node(1).unwrap();
            assert_eq!(stopped.phase, NodePhase::Stopped);
            assert_eq!(stopped.last_error, None);
            assert_eq!(
                *dropped.lock(),
                1 + usize::from(fail_create),
                "confirmed destruction releases its provider owner"
            );
            assert!(resources.lock().is_empty());
            observer
                .lock()
                .last()
                .unwrap()
                .observe(PluginObservation::PhaseChanged {
                    run_id: 7,
                    node_id: 1,
                    phase: ProvisionEventKind::NodeStopped,
                });
            settle_manual_work(&backend);
            assert_eq!(
                serde_json::to_value(state_dir.load_snapshot().unwrap()).unwrap(),
                serde_json::to_value(durable).unwrap(),
            );
            runtime.stop_actor(actor).unwrap();
            drive_steps(&backend, 16);
        }
    }

    #[test]
    fn manual_progress_and_replays_preserve_effects() {
        let parts = RuntimeParts::new(RuntimeConfig::default());
        let runtime = parts.runtime().clone();
        let backend = SteppingBackend::new();
        let engine = Engine::new(parts, backend.clone()).unwrap();
        let temp = tempfile::tempdir().unwrap();
        let state_dir = StateDir::new(temp.path());
        let resources = Arc::new(Mutex::new(BTreeSet::new()));
        let provider_resources = resources.clone();
        let owner = Arc::new(Mutex::new(None::<ActorAddress>));
        let callback_owner = owner.clone();
        let callback_runtime = runtime.clone();
        let mut snapshot = ClusterSnapshot::fresh(7, "test");
        snapshot.next_node_id = 2; // The existing scripted fixture succeeds on node two.
        let actor = spawn_manual_harness(
            ManualControl::new(snapshot, ProviderReadiness::ready()),
            &runtime,
            &engine,
            state_dir.clone(),
            Arc::new(move || {
                // Same effect id, wrong operation kind arrives before the
                // real Create result. It must not consume the live admission.
                send_manual(
                    &callback_runtime,
                    (*callback_owner.lock()).expect("owner spawned"),
                    ManualControlMsg::EffectFinished {
                        node_id: 2,
                        kind: EffectKind::Stop,
                        effect_id: 0,
                        outcome: Some(EffectOutcome::Stopped),
                        error: None,
                    },
                );
                Ok(Box::new(ScriptedPlugin {
                    resources: provider_resources.clone(),
                }))
            }),
        );
        *owner.lock() = Some(actor);
        let request = ManualControlMsg::Provision {
            request: ProvisionRequest {
                command_id: "provision".to_owned(),
                count: 1,
                selected_offer_ids: Vec::new(),
                search_id: None,
                image: None,
            },
            reply_to: None,
        };
        send_duplicate_manual(&runtime, actor, request);
        settle_manual_work(&backend);
        assert_eq!(
            state_dir.load_snapshot().unwrap().node(2).unwrap().phase,
            NodePhase::Joining
        );
        assert!(resources.lock().contains(&2));
        send_duplicate_manual(
            &runtime,
            actor,
            ManualControlMsg::JoinBarrierSatisfied {
                node_id: 2,
                facts: facts(2, 91),
            },
        );
        settle_manual_work(&backend);
        for readiness_id in [90, 91, 91] {
            runtime
                .send_to(
                    actor,
                    OrchestratorMsg::ObserveNodeRuntimeReadyAck {
                        run_id: 7,
                        node_id: 2,
                        stage_index: 0,
                        readiness_id,
                    },
                )
                .unwrap();
        }
        settle_manual_work(&backend);
        assert_eq!(
            state_dir.load_snapshot().unwrap().node(2).unwrap().phase,
            NodePhase::Running
        );
        let kill = ManualControlMsg::Kill {
            request: KillRequest {
                command_id: "kill".to_owned(),
                logical_node_id: 2,
            },
            reply_to: None,
        };
        send_duplicate_manual(&runtime, actor, kill.clone());
        settle_manual_work(&backend);
        let durable = state_dir.load_snapshot().unwrap();
        assert_eq!(durable.node(2).unwrap().phase, NodePhase::Stopped);
        assert_eq!(durable.commands["provision"].state, CommandState::Succeeded);
        assert_eq!(durable.commands["kill"].state, CommandState::Succeeded);
        assert!(resources.lock().is_empty());
        send_manual(&runtime, actor, kill);
        send_duplicate_manual(
            &runtime,
            actor,
            ManualControlMsg::EffectFinished {
                node_id: 2,
                kind: EffectKind::Stop,
                effect_id: 3,
                outcome: Some(EffectOutcome::Stopped),
                error: None,
            },
        );
        send_duplicate_manual(
            &runtime,
            actor,
            ManualControlMsg::PersistenceFinished {
                generation: 1,
                error: None,
            },
        );
        send_manual(
            &runtime,
            actor,
            ManualControlMsg::ProviderTerminalFailure {
                node_id: 2,
                error: "late failure".to_owned(),
            },
        );
        settle_manual_work(&backend);
        let replayed = state_dir.load_snapshot().unwrap();
        assert_eq!(replayed.node(2).unwrap().phase, NodePhase::Stopped);
        assert_eq!(replayed.commands, durable.commands);
        assert!(resources.lock().is_empty());
        runtime.stop_actor(actor).unwrap();
        drive_steps(&backend, 16);
        assert_no_poison(&runtime);
    }

    #[test]
    fn cancellation_before_first_persist_never_dispatches_provider_work() {
        let mut core = ready_core();
        request_one(&mut core, "provision", None);
        core.request_kill(KillRequest {
            command_id: "cancel".to_owned(),
            logical_node_id: 1,
        })
        .unwrap();
        assert!(settle_persistence(&mut core).is_empty());
        assert_eq!(core.snapshot().node(1).unwrap().phase, NodePhase::Stopped);
        assert_eq!(
            core.snapshot().commands["provision"].state,
            CommandState::Failed
        );
        assert_eq!(
            core.snapshot().commands["cancel"].state,
            CommandState::Succeeded
        );
    }

    #[test]
    fn manual_redeployment_failure_and_cleanup_retry_finish_once() {
        let mut node_spec = spec(1);
        node_spec.attempt_id = 23;
        node_spec.deployment = Some(crate::provisioning::DeploymentIdentity {
            artifact_digest: "sha256:new".to_owned(),
            deployment_generation: "deployment-2".to_owned(),
        });
        let mut snapshot = ClusterSnapshot::fresh(7, "test");
        snapshot.upsert_node(SnapshotNode {
            logical_node_id: 1,
            spec: Some(node_spec),
            selected_offer_id: None,
            provider_ref: Some("resource".to_owned()),
            phase: NodePhase::Running,
            runtime: Some(facts(1, 9)),
            last_error: None,
        });
        let mut core = ManualControl::new(snapshot, ProviderReadiness::ready());
        let active = core
            .snapshot()
            .node(1)
            .unwrap()
            .spec
            .as_ref()
            .unwrap()
            .deployment
            .clone()
            .unwrap();
        assert_eq!(core.reconcile_active_deployment_intent(Some(&active)), [1]);
        core.begin_recovery();
        assert!(matches!(
            core.take_actions().collect::<Vec<_>>().as_slice(),
            [ManualAction::Recover { node_id: 1, .. }]
        ));
        core.effect_finished(
            1,
            EffectKind::Recover,
            Ok(EffectOutcome::Recovered {
                provider_ref: Some("resource".to_owned()),
            }),
        )
        .unwrap();
        assert!(matches!(
            settle_persistence(&mut core).as_slice(),
            [ManualAction::StartBootstrap { node_id: 1 }]
        ));
        core.effect_finished(
            1,
            EffectKind::StartBootstrap,
            Err("redeploy failed".to_owned()),
        )
        .unwrap();
        assert!(matches!(
            settle_persistence(&mut core).as_slice(),
            [ManualAction::Stop { node_id: 1, .. }]
        ));
        core.effect_finished(1, EffectKind::Stop, Err("cleanup failed".to_owned()))
            .unwrap();
        settle_persistence(&mut core);
        core.request_kill(KillRequest {
            command_id: "retry-cleanup".to_owned(),
            logical_node_id: 1,
        })
        .unwrap();
        assert!(matches!(
            settle_persistence(&mut core).as_slice(),
            [ManualAction::Stop { node_id: 1, .. }]
        ));
        core.effect_finished(1, EffectKind::Stop, Ok(EffectOutcome::Stopped))
            .unwrap();
        settle_persistence(&mut core);
        assert!(
            core.effect_finished(1, EffectKind::Stop, Ok(EffectOutcome::Stopped))
                .is_err()
        );
        core.terminal_failure(1, "stale failure".to_owned())
            .unwrap();
        assert_eq!(core.snapshot().node(1).unwrap().phase, NodePhase::Stopped);
        assert_eq!(
            core.snapshot().commands["retry-cleanup"].state,
            CommandState::Succeeded
        );
        assert!(core.take_actions().next().is_none());
    }

    #[test]
    fn manual_recovery_failure_allows_cleanup_without_repeating_completion() {
        let parts = RuntimeParts::new(RuntimeConfig::default());
        let runtime = parts.runtime().clone();
        let backend = SteppingBackend::new();
        let engine = Engine::new(parts, backend.clone()).unwrap();
        let temp = tempfile::tempdir().unwrap();
        let state_dir = StateDir::new(temp.path());
        let resources = Arc::new(Mutex::new(BTreeSet::from([2])));
        let provider_resources = resources.clone();
        let attempts = AtomicUsize::new(0);
        let mut snapshot = ClusterSnapshot::fresh(7, "test");
        snapshot.upsert_node(SnapshotNode {
            logical_node_id: 2,
            spec: Some(spec(2)),
            selected_offer_id: None,
            provider_ref: Some("resource".to_owned()),
            phase: NodePhase::Running,
            runtime: Some(facts(2, 9)),
            last_error: None,
        });
        let actor = spawn_manual_harness(
            ManualControl::new(snapshot, ProviderReadiness::ready()),
            &runtime,
            &engine,
            state_dir.clone(),
            Arc::new(move || {
                if attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                    return Err("adoption unavailable".to_owned());
                }
                Ok(Box::new(ScriptedPlugin {
                    resources: provider_resources.clone(),
                }))
            }),
        );
        settle_manual_work(&backend);
        assert_eq!(
            state_dir.load_snapshot().unwrap().node(2).unwrap().phase,
            NodePhase::Running
        );
        assert!(resources.lock().contains(&2));
        send_duplicate_manual(
            &runtime,
            actor,
            ManualControlMsg::EffectFinished {
                node_id: 2,
                kind: EffectKind::Recover,
                effect_id: 0,
                outcome: None,
                error: Some("late adoption failure".to_owned()),
            },
        );
        send_manual(
            &runtime,
            actor,
            ManualControlMsg::Kill {
                request: KillRequest {
                    command_id: "cleanup".to_owned(),
                    logical_node_id: 2,
                },
                reply_to: None,
            },
        );
        settle_manual_work(&backend);
        assert!(resources.lock().is_empty());
        assert_eq!(
            state_dir.load_snapshot().unwrap().node(2).unwrap().phase,
            NodePhase::Stopped
        );
        runtime.stop_actor(actor).unwrap();
        drive_steps(&backend, 16);
        assert_no_poison(&runtime);
    }

    struct ReplySlot {
        inbox: Option<swactor::runtime::Inbox<ManualControlReply>>,
        expect_reply: bool,
        flush_barrier: Option<u64>,
    }

    #[derive(Default)]
    struct TerminalReplyCollector {
        slots: BTreeMap<String, ReplySlot>,
        replies: BTreeMap<String, Vec<ManualControlReply>>,
    }

    impl TerminalReplyCollector {
        fn reply_to(
            &mut self,
            runtime: &Runtime,
            request_id: String,
            selector: u8,
            allow_missing: bool,
        ) -> Option<ActorAddress> {
            let outcome = selector % 3;
            if outcome == 2 && allow_missing {
                self.slots.insert(
                    request_id,
                    ReplySlot {
                        inbox: None,
                        expect_reply: false,
                        flush_barrier: None,
                    },
                );
                return None;
            }
            let inbox = runtime
                .new_inbox::<ManualControlReply>()
                .expect("manual terminal reply inbox");
            let address = *inbox.addr();
            let closed = outcome == 1 || (outcome == 2 && !allow_missing);
            self.slots.insert(
                request_id,
                ReplySlot {
                    inbox: (!closed).then_some(inbox),
                    expect_reply: !closed,
                    flush_barrier: None,
                },
            );
            Some(address)
        }
        fn mark_flush_barrier(&mut self, request_id: &str, evidence: &ManualActorEvidence) {
            let barrier = evidence
                .persistence_queue
                .iter()
                .copied()
                .chain(evidence.persistence_in_flight)
                .max()
                .unwrap_or(0);
            self.slots
                .get_mut(request_id)
                .expect("flush reply slot exists")
                .flush_barrier = Some(barrier);
        }

        fn drain(&mut self, evidence: &ManualActorEvidence, actions: &[ActorControlAction]) {
            for (request_id, slot) in &self.slots {
                let Some(inbox) = slot.inbox.as_ref() else {
                    continue;
                };
                while let Some(reply) = inbox.try_recv() {
                    if let (ManualControlReply::Flushed, Some(barrier)) =
                        (&reply, slot.flush_barrier)
                    {
                        let older_persistence_pending = evidence
                            .persistence_queue
                            .iter()
                            .copied()
                            .chain(evidence.persistence_in_flight)
                            .any(|generation| generation <= barrier);
                        assert!(
                            !older_persistence_pending,
                            "flush replied before its persistence barrier drained; \
                             request={request_id}, barrier={barrier}, actions={actions:?}, \
                             evidence={evidence:?}"
                        );
                    }
                    self.replies
                        .entry(request_id.clone())
                        .or_default()
                        .push(reply);
                }
                assert!(
                    self.replies.get(request_id).map_or(0, Vec::len) <= 1,
                    "request produced duplicate terminal replies; request={request_id}, actions={actions:?}, replies={}, evidence={evidence:?}",
                    self.describe(),
                );
            }
        }

        fn assert_complete(
            &self,
            actions: &[ActorControlAction],
            evidence: &ManualActorEvidence,
            runtime: &Runtime,
        ) {
            for (request_id, slot) in &self.slots {
                let count = self.replies.get(request_id).map_or(0, Vec::len);
                assert!(
                    count <= 1,
                    "request produced more than one terminal reply; request={request_id}, actions={actions:?}, replies={}, evidence={evidence:?}\n{}",
                    self.describe(),
                    actor_census(runtime),
                );
                assert_eq!(
                    count,
                    usize::from(slot.expect_reply),
                    "open request did not produce exactly one terminal reply, or closed/missing request was observed; request={request_id}, actions={actions:?}, replies={}, evidence={evidence:?}\n{}",
                    self.describe(),
                    actor_census(runtime),
                );
            }
        }

        fn describe(&self) -> String {
            format!("{:?}", self.replies)
        }
    }

    #[derive(Clone, Debug)]
    enum ActorControlAction {
        Configure(u8),
        Search(u8),
        Provision(u8),
        Kill(u8),
        Query(u8),
        Flush(u8),
        Rejoin(u8),
        ProviderTerminalFailure(u8),
        ProviderValidated(u8),
        OfferSearchFinished(u8),
        PersistenceFinished(u8),
        EffectFinished(u8),
        Drive,
    }

    fn actor_control_actions() -> impl Strategy<Value = Vec<ActorControlAction>> {
        prop::collection::vec(
            prop_oneof![
                2 => any::<u8>().prop_map(ActorControlAction::Configure),
                2 => any::<u8>().prop_map(ActorControlAction::Search),
                3 => any::<u8>().prop_map(ActorControlAction::Provision),
                2 => any::<u8>().prop_map(ActorControlAction::Kill),
                2 => any::<u8>().prop_map(ActorControlAction::Query),
                2 => any::<u8>().prop_map(ActorControlAction::Flush),
                1 => any::<u8>().prop_map(ActorControlAction::Rejoin),
                1 => any::<u8>().prop_map(ActorControlAction::ProviderTerminalFailure),
                1 => any::<u8>().prop_map(ActorControlAction::ProviderValidated),
                1 => any::<u8>().prop_map(ActorControlAction::OfferSearchFinished),
                1 => any::<u8>().prop_map(ActorControlAction::PersistenceFinished),
                1 => any::<u8>().prop_map(ActorControlAction::EffectFinished),
                2 => Just(ActorControlAction::Drive),
            ],
            0..=32,
        )
    }

    fn settle_manual_work(backend: &SteppingBackend) {
        for _ in 0..96 {
            drive_steps(backend, 8);
            backend
                .join_blocking()
                .expect("manual control blocking work must not panic");
            drive_steps(backend, 8);
        }
    }

    fn send_manual(runtime: &Runtime, actor: ActorAddress, message: ManualControlMsg) {
        runtime
            .send_to(actor, OrchestratorMsg::Manual(message))
            .expect("send manual control message");
    }

    fn send_duplicate_manual(runtime: &Runtime, actor: ActorAddress, message: ManualControlMsg) {
        send_manual(runtime, actor, message.clone());
        send_manual(runtime, actor, message);
    }

    fn scripted_offer(malformed: bool) -> OfferDto {
        OfferDto {
            offer_id: 44,
            host_id: Some(55),
            gpu_model: "scripted".to_owned(),
            gpu_ram_mb: Some(24_000.0),
            compute_cap: 89,
            verification: Some("verified".to_owned()),
            reliability: Some(if malformed { f64::NAN } else { 0.99 }),
            download_mbps: Some(1_000.0),
            upload_mbps: Some(1_000.0),
            location: Some("test".to_owned()),
            hourly_price: if malformed { f64::INFINITY } else { 0.5 },
            download_cost_per_tb: 0.0,
            upload_cost_per_tb: 0.0,
        }
    }

    fn effect_outcome(node_id: u64, kind: EffectKind) -> EffectOutcome {
        match kind {
            EffectKind::Create => EffectOutcome::Created {
                provider_ref: format!("injected-resource-{node_id}"),
            },
            EffectKind::StartBootstrap => EffectOutcome::BootstrapStarted,
            EffectKind::CompleteBootstrap => EffectOutcome::BootstrapCompleted,
            EffectKind::Stop => EffectOutcome::Stopped,
            EffectKind::Recover => EffectOutcome::Recovered {
                provider_ref: Some(format!("injected-resource-{node_id}")),
            },
        }
    }

    fn assert_pending_bounded(
        evidence: &ManualActorEvidence,
        action_count: usize,
        actions: &[ActorControlAction],
        replies: &TerminalReplyCollector,
        runtime: &Runtime,
    ) {
        let bound = action_count.saturating_mul(3).saturating_add(4);
        assert!(
            evidence.pending_count() <= bound,
            "manual pending state exceeded live generated work; bound={bound}, actions={actions:?}, replies={}, evidence={evidence:?}\n{}",
            replies.describe(),
            actor_census(runtime),
        );
        assert!(
            evidence.lanes <= action_count,
            "provider lanes exceeded generated actions; actions={actions:?}, replies={}, evidence={evidence:?}\n{}",
            replies.describe(),
            actor_census(runtime),
        );
    }

    fn assert_manual_no_poison(
        runtime: &Runtime,
        actions: &[ActorControlAction],
        replies: &TerminalReplyCollector,
        evidence: &ManualActorEvidence,
        resources: &Arc<Mutex<BTreeSet<u64>>>,
    ) {
        let context = format!(
            "actions={actions:?}\nreplies={}\npending/resource state: evidence={evidence:?}, resources={:?}\nactor census follows",
            replies.describe(),
            *resources.lock(),
        );
        assert_no_poison_with_context(runtime, &context);
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 16,
            max_shrink_iters: 256,
            ..ProptestConfig::default()
        })]

        #[test]
        fn manual_actor_generated_public_actions_and_callbacks_are_bounded(
            actions in actor_control_actions()
        ) {
            let parts = RuntimeParts::new(RuntimeConfig::default());
            let runtime = parts.runtime().clone();
            let backend = SteppingBackend::new();
            let engine = Engine::new(parts, backend.clone()).expect("stepping engine");
            let baseline = runtime.stats().actors.len();
            let resources = Arc::new(Mutex::new(BTreeSet::new()));
            let provider_resources = Arc::clone(&resources);
            let factory_calls = Arc::new(AtomicUsize::new(0));
            let provider_factory_calls = Arc::clone(&factory_calls);
            let provider_factory: ProviderFactory = Arc::new(move || {
                match provider_factory_calls.fetch_add(1, Ordering::Relaxed) % 5 {
                    1 => Err("scripted provider factory failure".to_owned()),
                    2 => panic!("scripted provider factory panic"),
                    _ => Ok(Box::new(ScriptedPlugin {
                        resources: Arc::clone(&provider_resources),
                    })),
                }
            });
            let spec_builder: SpecBuilder = Arc::new(|node_id, _actor| {
                if node_id % 9 == 0 {
                    return Err("malformed scripted provision specification".to_owned());
                }
                Ok(spec(node_id))
            });
            let validator: ConfigValidator = Arc::new(|request| {
                match request.api_key.as_deref() {
                    Some("panic") => panic!("scripted validation callback panic"),
                    Some("bad") => Err("scripted validation failure".to_owned()),
                    Some("") => Err("malformed provider configuration".to_owned()),
                    _ => Ok(()),
                }
            });
            let searcher: OfferSearcher = Arc::new(|request| {
                match request.gpu_model.as_deref() {
                    Some("panic") => panic!("scripted search callback panic"),
                    Some("bad") => Err("scripted search failure".to_owned()),
                    Some("malformed") => Ok(vec![scripted_offer(true)]),
                    _ => Ok(vec![scripted_offer(false)]),
                }
            });
            let temp = tempfile::tempdir().expect("manual state tempdir");
            let evidence = Arc::new(Mutex::new(ManualActorEvidence::default()));
            let control = ManualActorControl::new(
                ready_core(),
                runtime.clone(),
                engine.handle().blocking_work_sender(),
                ManualActorControlConfig {
                    state_dir: StateDir::new(temp.path()),
                    sink: PluginSink::new(Arc::new(DiscardObservations)),
                    provider_factory,
                    spec_builder,
                    config_validator: Some(validator),
                    offer_searcher: Some(searcher),
                    control_generation: 1,
                },
            );
            prop_assert_eq!(
                runtime.stats().actors.len(),
                baseline + 1,
                "manual control construction did not add exactly one work actor\n{}",
                actor_census(&runtime),
            );
            let actor = runtime
                .spawn(ManualHarnessActor {
                    control,
                    evidence: Arc::clone(&evidence),
                })
                .expect("spawn manual harness");
            drive_steps(&backend, 8);
            prop_assert_eq!(
                runtime.stats().actors.len(),
                baseline + 2,
                "manual control harness did not have fixed helper cardinality\n{}",
                actor_census(&runtime),
            );

            let mut replies = TerminalReplyCollector::default();
            let mut request_serial = 0_u64;
            for action in &actions {
                let request_id = format!("request-{request_serial}");
                request_serial += 1;
                match *action {
                    ActorControlAction::Configure(selector) => {
                        let reply_to = replies.reply_to(
                            &runtime,
                            format!("{request_id}:configure"),
                            selector >> 4,
                            true,
                        );
                        let api_key = match selector % 4 {
                            0 => Some("good".to_owned()),
                            1 => Some("bad".to_owned()),
                            2 => Some("panic".to_owned()),
                            _ => Some(String::new()),
                        };
                        send_manual(
                            &runtime,
                            actor,
                            ManualControlMsg::Configure {
                                request: ProviderConfigurationRequest {
                                    api_key,
                                    ssh_identity: None,
                                    bootstrap_command: None,
                                },
                                reply_to,
                            },
                        );
                    }
                    ActorControlAction::Search(selector) => {
                        let reply_to = replies
                            .reply_to(
                                &runtime,
                                format!("{request_id}:search"),
                                selector >> 4,
                                false,
                            )
                            .expect("required search reply address");
                        let request = match selector % 5 {
                            0 => OfferSearchRequest {
                                gpu_model: Some("good".to_owned()),
                                count: Some(1),
                                ..OfferSearchRequest::default()
                            },
                            1 => OfferSearchRequest {
                                gpu_model: Some("bad".to_owned()),
                                count: Some(1),
                                ..OfferSearchRequest::default()
                            },
                            2 => OfferSearchRequest {
                                gpu_model: Some("panic".to_owned()),
                                count: Some(1),
                                ..OfferSearchRequest::default()
                            },
                            3 => OfferSearchRequest {
                                gpu_model: Some("malformed".to_owned()),
                                count: Some(1),
                                ..OfferSearchRequest::default()
                            },
                            _ => OfferSearchRequest {
                                count: Some(0),
                                ..OfferSearchRequest::default()
                            },
                        };
                        send_manual(
                            &runtime,
                            actor,
                            ManualControlMsg::SearchOffers { request, reply_to },
                        );
                    }
                    ActorControlAction::Provision(selector) => {
                        let key = format!("{request_id}:provision");
                        let reply_to = replies.reply_to(
                            &runtime,
                            key.clone(),
                            selector >> 4,
                            true,
                        );
                        let count = u32::from(selector % 5 != 0);
                        send_manual(
                            &runtime,
                            actor,
                            ManualControlMsg::Provision {
                                request: ProvisionRequest {
                                    command_id: key,
                                    count,
                                    selected_offer_ids: (count == 1)
                                        .then_some(vec![10_000 + request_serial])
                                        .unwrap_or_default(),
                                    search_id: None,
                                    image: None,
                                },
                                reply_to,
                            },
                        );
                    }
                    ActorControlAction::Kill(selector) => {
                        let key = format!("{request_id}:kill");
                        let reply_to = replies.reply_to(
                            &runtime,
                            key.clone(),
                            selector >> 4,
                            true,
                        );
                        let state = evidence.lock().clone();
                        let node_id = state
                            .node_ids
                            .get(usize::from(selector) % state.node_ids.len().max(1))
                            .copied()
                            .unwrap_or(u64::from(selector) + 1);
                        send_manual(
                            &runtime,
                            actor,
                            ManualControlMsg::Kill {
                                request: KillRequest {
                                    command_id: key,
                                    logical_node_id: node_id,
                                },
                                reply_to,
                            },
                        );
                    }
                    ActorControlAction::Query(selector) => {
                        let reply_to = replies
                            .reply_to(
                                &runtime,
                                format!("{request_id}:query"),
                                selector,
                                false,
                            )
                            .expect("required query reply address");
                        send_manual(&runtime, actor, ManualControlMsg::Query { reply_to });
                    }
                    ActorControlAction::Flush(selector) => {
                        let key = format!("{request_id}:flush");
                        let reply_to = replies
                            .reply_to(&runtime, key.clone(), selector, false)
                            .expect("required flush reply address");
                        replies.mark_flush_barrier(&key, &evidence.lock());
                        send_manual(&runtime, actor, ManualControlMsg::Flush { reply_to });
                    }
                    ActorControlAction::Rejoin(selector) => {
                        let reply_to = replies
                            .reply_to(
                                &runtime,
                                format!("{request_id}:rejoin"),
                                selector,
                                false,
                            )
                            .expect("required rejoin reply address");
                        send_manual(
                            &runtime,
                            actor,
                            ManualControlMsg::Rejoin {
                                request_id: request_serial,
                                hello: RejoinHello {
                                    artifact_digest: None,
                                    deployment_generation: None,
                                    run_id: 7,
                                    logical_node_id: u64::from(selector) + 10_000,
                                    attempt_id: 0,
                                    readiness_id: 0,
                                    selected_offer_id: None,
                                    endpoint: "generated-rejoin".to_owned(),
                                    swim_node_id: DistNodeId([selector; 32]),
                                    stage_index: 0,
                                    node_actor: ActorAddress([selector; 32]),
                                },
                                reply_to,
                            },
                        );
                    }
                    ActorControlAction::ProviderTerminalFailure(selector) => {
                        let state = evidence.lock().clone();
                        let node_id = state
                            .node_ids
                            .get(usize::from(selector) % state.node_ids.len().max(1))
                            .copied()
                            .unwrap_or(u64::from(selector) + 1);
                        send_manual(
                            &runtime,
                            actor,
                            ManualControlMsg::ProviderTerminalFailure {
                                node_id,
                                error: format!("generated terminal provider failure {selector}"),
                            },
                        );
                    }
                    ActorControlAction::ProviderValidated(selector) => {
                        let state = evidence.lock().clone();
                        let work_id = state
                            .pending_validations
                            .get(usize::from(selector) % state.pending_validations.len().max(1))
                            .copied()
                            .unwrap_or(u64::MAX - u64::from(selector));
                        send_duplicate_manual(
                            &runtime,
                            actor,
                            ManualControlMsg::ProviderValidated {
                                work_id,
                                error: (selector & 1 != 0)
                                    .then(|| "injected validation failure".to_owned()),
                            },
                        );
                    }
                    ActorControlAction::OfferSearchFinished(selector) => {
                        let state = evidence.lock().clone();
                        let work_id = state
                            .pending_offer_searches
                            .get(usize::from(selector) % state.pending_offer_searches.len().max(1))
                            .copied()
                            .unwrap_or(u64::MAX - u64::from(selector));
                        let result = match selector % 3 {
                            0 => Ok(vec![scripted_offer(false)]),
                            1 => Err("injected search failure".to_owned()),
                            _ => Ok(vec![scripted_offer(true)]),
                        };
                        send_duplicate_manual(
                            &runtime,
                            actor,
                            ManualControlMsg::OfferSearchFinished { work_id, result },
                        );
                    }
                    ActorControlAction::PersistenceFinished(selector) => {
                        let state = evidence.lock().clone();
                        let generation = match selector % 3 {
                            0 => state.persistence_in_flight,
                            1 => state.persistence_queue.last().copied(),
                            _ => None,
                        }
                        .unwrap_or(u64::MAX - u64::from(selector));
                        send_duplicate_manual(
                            &runtime,
                            actor,
                            ManualControlMsg::PersistenceFinished {
                                generation,
                                error: (selector & 4 != 0)
                                    .then(|| "injected persistence failure".to_owned()),
                            },
                        );
                    }
                    ActorControlAction::EffectFinished(selector) => {
                        let state = evidence.lock().clone();
                        let (node_id, kind, active_effect_id) = state
                            .active_effects
                            .get(usize::from(selector) % state.active_effects.len().max(1))
                            .copied()
                            .unwrap_or((
                                u64::MAX - u64::from(selector),
                                EffectKind::Create,
                                u64::MAX,
                            ));
                        let effect_id = active_effect_id.wrapping_add(1);
                        let (outcome, error) = match selector % 3 {
                            0 => (Some(effect_outcome(node_id, kind)), None),
                            1 => (None, Some("injected provider effect failure".to_owned())),
                            _ => (None, None),
                        };
                        send_duplicate_manual(
                            &runtime,
                            actor,
                            ManualControlMsg::EffectFinished {
                                node_id,
                                kind,
                                effect_id,
                                outcome,
                                error,
                            },
                        );
                    }
                    ActorControlAction::Drive => settle_manual_work(&backend),
                }

                drive_steps(&backend, 8);
                let state = evidence.lock().clone();
                replies.drain(&state, &actions);
                assert_pending_bounded(
                    &state,
                    actions.len().max(1),
                    &actions,
                    &replies,
                    &runtime,
                );
                prop_assert_eq!(
                    runtime.stats().actors.len(),
                    baseline + 2,
                    "manual commands changed fixed helper cardinality; actions={:?}, replies={}, evidence={:?}\n{}",
                    actions,
                    replies.describe(),
                    state,
                    actor_census(&runtime),
                );
                assert_manual_no_poison(&runtime, &actions, &replies, &state, &resources);
            }

            settle_manual_work(&backend);
            let settled = evidence.lock().clone();
            replies.drain(&settled, &actions);
            prop_assert!(
                settled.persistence_drained()
                    && settled.pending_command_replies.is_empty()
                    && settled.flush_waiters == 0
                    && settled.pending_validations.is_empty()
                    && settled.pending_offer_searches.is_empty()
                    && settled.active_effects.is_empty(),
                "manual pending state did not drain; actions={:?}, replies={}, evidence={:?}\n{}",
                actions,
                replies.describe(),
                settled,
                actor_census(&runtime),
            );
            replies.assert_complete(&actions, &settled, &runtime);
            assert_manual_no_poison(&runtime, &actions, &replies, &settled, &resources);
            assert_actor_delta_at_most(&runtime, baseline, 2);

            for node_id in settled.node_ids.iter().copied() {
                send_manual(
                    &runtime,
                    actor,
                    ManualControlMsg::Kill {
                        request: KillRequest {
                            command_id: format!("cleanup-{node_id}"),
                            logical_node_id: node_id,
                        },
                        reply_to: None,
                    },
                );
            }
            settle_manual_work(&backend);
            let cleanup = evidence.lock().clone();
            prop_assert!(
                resources.lock().is_empty(),
                "manual control leaked scripted resources; actions={:?}, replies={}, resources={:?}, evidence={:?}\n{}",
                actions,
                replies.describe(),
                *resources.lock(),
                cleanup,
                actor_census(&runtime),
            );
            prop_assert!(
                cleanup.lanes == 0 && cleanup.lane_ids.is_empty(),
                "provider lanes did not drain after terminal cleanup; actions={:?}, replies={}, \
                 lane_ids={:?}, node_phases={:?}, evidence={:?}\n{}",
                actions,
                replies.describe(),
                cleanup.lane_ids,
                cleanup.node_phases,
                cleanup,
                actor_census(&runtime),
            );

            let _ = runtime.stop_actor(actor);
            let _ = runtime.stop_actor(actor);
            drive_steps(&backend, 32);
            backend.join_blocking().expect("join final manual work");
            drive_steps(&backend, 32);
            assert_manual_no_poison(&runtime, &actions, &replies, &cleanup, &resources);
            prop_assert_eq!(
                runtime.stats().actors.len(),
                baseline,
                "manual control or work actor survived owner stop; actions={:?}, replies={}, evidence={:?}\n{}",
                actions,
                replies.describe(),
                cleanup,
                actor_census(&runtime),
            );
            assert_mailboxes_drained(&runtime);
        }
    }

    struct IdleHelperActor;

    impl ActorInterface for IdleHelperActor {
        type Incoming = ();
        type Response = ();

        fn handle(&mut self, _ctx: &Ctx, (): ()) {}
    }

    #[test]
    fn fixed_helper_cardinality_invariant_detects_controlled_extra_spawn() {
        let parts = RuntimeParts::new(RuntimeConfig::default());
        let runtime = parts.runtime().clone();
        let backend = SteppingBackend::new();
        let _engine = Engine::new(parts, backend.clone()).expect("stepping engine");
        let baseline = runtime.stats().actors.len();
        let expected = runtime.spawn(IdleHelperActor).expect("expected helper");
        let injected = runtime
            .spawn(IdleHelperActor)
            .expect("controlled extra helper");
        let detected = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            assert_actor_delta_at_most(&runtime, baseline, 1);
        }));
        assert!(
            detected.is_err(),
            "actor-cardinality invariant accepted a controlled extra helper\n{}",
            actor_census(&runtime),
        );
        let _ = runtime.stop_actor(expected);
        let _ = runtime.stop_actor(injected);
        drive_steps(&backend, 16);
        assert_no_poison(&runtime);
        assert_eq!(runtime.stats().actors.len(), baseline);
    }

    struct PanickingCallbackActor;

    impl ActorInterface for PanickingCallbackActor {
        type Incoming = ();
        type Response = ();

        fn handle(&mut self, _ctx: &Ctx, (): ()) {
            panic!("controlled unguarded callback panic");
        }
    }

    #[test]
    fn callback_panic_invariant_detects_controlled_unguarded_panic() {
        let parts = RuntimeParts::new(RuntimeConfig::default());
        let runtime = parts.runtime().clone();
        let backend = SteppingBackend::new();
        let _engine = Engine::new(parts, backend.clone()).expect("stepping engine");
        let actor = runtime
            .spawn(PanickingCallbackActor)
            .expect("controlled panicking callback actor");
        runtime
            .send_to(actor, ())
            .expect("send controlled unguarded callback");
        drive_steps(&backend, 8);
        let detected = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            assert_no_poison_with_context(
                &runtime,
                "controlled unguarded callback must be rejected by the property invariant",
            );
        }));
        assert!(
            detected.is_err(),
            "poison invariant accepted a controlled unguarded callback panic\n{}",
            actor_census(&runtime),
        );
    }

    #[test]
    fn callback_panic_reports_typed_failure_without_poisoning_work_actor() {
        let parts = RuntimeParts::new(RuntimeConfig::default());
        let runtime = parts.runtime().clone();
        let backend = SteppingBackend::new();
        let engine = Engine::new(parts, backend.clone()).expect("stepping engine");
        let baseline = runtime.stats().actors.len();
        let failures = Arc::new(Mutex::new(Vec::new()));
        let observed_failures = Arc::clone(&failures);
        let actor = runtime
            .spawn(ManualWorkActor {
                blocking_work: engine.handle().blocking_work_sender(),
            })
            .expect("manual work actor");
        runtime
            .send_to(
                actor,
                ManualWork {
                    work: Arc::new(Mutex::new(Some(Box::new(|| {
                        panic!("controlled callback panic");
                    })))),
                    failure: Arc::new(Mutex::new(Some(Box::new(move |error| {
                        observed_failures.lock().push(error);
                    })))),
                },
            )
            .expect("send controlled callback");
        drive_steps(&backend, 8);
        backend
            .join_blocking()
            .expect("guarded callback must not escape the work boundary");
        drive_steps(&backend, 8);
        assert_eq!(
            failures.lock().as_slice(),
            ["manual control work panicked"],
            "callback panic was not converted into its typed terminal failure",
        );
        assert_no_poison(&runtime);
        assert_eq!(runtime.stats().actors.len(), baseline + 1);
        let _ = runtime.stop_actor(actor);
        drive_steps(&backend, 16);
        assert_no_poison(&runtime);
        assert_eq!(runtime.stats().actors.len(), baseline);
        assert_mailboxes_drained(&runtime);
    }

    #[test]
    fn runtime_ready_rejects_stale_deployment_identity() {
        let mut expected_spec = spec(1);
        expected_spec.deployment = Some(crate::provisioning::DeploymentIdentity {
            artifact_digest: "sha256:expected".to_owned(),
            deployment_generation: "deploy-gen-2".to_owned(),
        });
        // The persisted provision intent already demands generation two.
        let mut snapshot = ClusterSnapshot::fresh(7, "test");
        snapshot.upsert_node(crate::orchestration::daemon::SnapshotNode {
            logical_node_id: 1,
            spec: Some(expected_spec),
            selected_offer_id: None,
            provider_ref: None,
            phase: NodePhase::Joining,
            runtime: None,
            last_error: None,
        });
        let mut core = ManualControl::new(snapshot, ProviderReadiness::ready());

        let mut stale = facts(1, 55);
        stale.artifact_digest = Some("sha256:stale".to_owned());
        stale.deployment_generation = Some("deploy-gen-1".to_owned());
        let rejected = core.runtime_ready(1, stale).unwrap_err();
        assert!(rejected.contains("deployment identity mismatch"));

        let mut fresh = facts(1, 55);
        fresh.artifact_digest = Some("sha256:expected".to_owned());
        fresh.deployment_generation = Some("deploy-gen-2".to_owned());
        core.runtime_ready(1, fresh).unwrap();
    }

    #[test]
    fn rejoin_rejects_stale_deployment_identity() {
        let mut node_spec = spec(1);
        node_spec.deployment = Some(crate::provisioning::DeploymentIdentity {
            artifact_digest: "sha256:expected".to_owned(),
            deployment_generation: "deploy-gen-2".to_owned(),
        });
        let mut node = crate::orchestration::daemon::SnapshotNode {
            logical_node_id: 1,
            spec: Some(node_spec.clone()),
            selected_offer_id: None,
            provider_ref: Some("static-ssh:node".to_owned()),
            phase: NodePhase::Running,
            runtime: None,
            last_error: None,
        };
        node.runtime = Some({
            let mut facts = facts(1, 0);
            facts.artifact_digest = Some("sha256:expected".to_owned());
            facts.deployment_generation = Some("deploy-gen-2".to_owned());
            facts
        });
        let mut snapshot = ClusterSnapshot::fresh(7, "test");
        snapshot.upsert_node(node);
        let mut core = ManualControl::new(snapshot, ProviderReadiness::ready());

        let mut stale_hello = rejoin_hello(1);
        stale_hello.artifact_digest = Some("sha256:expected".to_owned());
        stale_hello.deployment_generation = Some("deploy-gen-1".to_owned());
        let rejected = core
            .rejoin(
                &stale_hello,
                ActorAddress::default(),
                0,
                1,
                ActorAddress::default(),
            )
            .unwrap_err();
        assert!(rejected.contains("deployment identity mismatch"));

        let mut fresh_hello = rejoin_hello(1);
        fresh_hello.artifact_digest = Some("sha256:expected".to_owned());
        fresh_hello.deployment_generation = Some("deploy-gen-2".to_owned());
        fresh_hello.readiness_id = 99;
        assert!(
            core.rejoin(
                &fresh_hello,
                ActorAddress::default(),
                0,
                2,
                ActorAddress::default(),
            )
            .is_err()
        );
        fresh_hello.readiness_id = 0;
        core.rejoin(
            &fresh_hello,
            ActorAddress::default(),
            0,
            3,
            ActorAddress::default(),
        )
        .unwrap();
    }

    #[test]
    fn recovery_rebootstraps_nodes_running_a_stale_deployment() {
        let mut node_spec = spec(1);
        node_spec.deployment = Some(crate::provisioning::DeploymentIdentity {
            artifact_digest: "sha256:expected".to_owned(),
            deployment_generation: "deploy-gen-2".to_owned(),
        });
        let mut node = crate::orchestration::daemon::SnapshotNode {
            logical_node_id: 1,
            spec: Some(node_spec),
            selected_offer_id: None,
            provider_ref: Some("static-ssh:node".to_owned()),
            phase: NodePhase::Running,
            runtime: None,
            last_error: None,
        };
        // The persisted worker still runs generation one.
        node.runtime = Some({
            let mut facts = facts(1, 0);
            facts.artifact_digest = Some("sha256:expected".to_owned());
            facts.deployment_generation = Some("deploy-gen-1".to_owned());
            facts
        });
        let mut snapshot = ClusterSnapshot::fresh(7, "test");
        snapshot.upsert_node(node);
        let mut core = ManualControl::new(snapshot, ProviderReadiness::ready());
        core.begin_recovery();
        assert!(matches!(
            core.take_actions().collect::<Vec<_>>().as_slice(),
            [ManualAction::Recover { node_id: 1, .. }]
        ));
        core.effect_finished(
            1,
            EffectKind::Recover,
            Ok(EffectOutcome::Recovered {
                provider_ref: Some("static-ssh:node".to_owned()),
            }),
        )
        .unwrap();
        let effects = settle_persistence(&mut core);
        assert!(matches!(
            effects.as_slice(),
            [ManualAction::StartBootstrap { node_id: 1 }]
        ));
        assert_eq!(
            core.snapshot().node(1).unwrap().phase,
            NodePhase::Bootstrapping
        );
        assert!(core.snapshot().node(1).unwrap().runtime.is_none());
    }

    fn rejoin_hello(node_id: u64) -> RejoinHello {
        RejoinHello {
            run_id: 7,
            logical_node_id: node_id,
            attempt_id: 0,
            readiness_id: 0,
            selected_offer_id: None,
            endpoint: "\"endpoint\"".to_owned(),
            swim_node_id: distribution::types::NodeId([1; 32]),
            stage_index: 0,
            node_actor: ActorAddress::default(),
            artifact_digest: None,
            deployment_generation: None,
        }
    }
}
