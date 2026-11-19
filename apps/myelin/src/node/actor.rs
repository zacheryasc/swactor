use distribution::directory_actor::DirectoryIn;
use iroh::EndpointAddr;
use iroh_driver::PeerConnector;
use myelin_control_contract::{ContextualProcessEvent, ContextualProcessEventKind};
use serde::{Deserialize, Serialize};
use swactor::actor::{ActorAddress, ActorInterface};
use swactor::runtime::Ctx;
use swactor_transport::{CodecRegistry, NetworkMessage};

use crate::contextual_process::{ContextualNodeCommand, ContextualProcessControllerIn};
use crate::gguf_shard::StageShardPlan;
use crate::run_plan;
use crate::staging as stage;

use crate::orchestration::actor::OrchestratorMsg;
// TODO: We shall use am ore efficient codec
use swactor_transport::JsonCodec;

/// Error text for contextual commands on a node whose controller is absent
/// (for example, a non-agent node); the event kind stays command-specific.
const CONTROL_UNAVAILABLE: &str = "contextual process control is unavailable on this node";

// TODO: We shall eliminate direct references to 'staging' and placement
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StageEdgeKindWire {
    TokenIn,
    Activation,
    TokenOut,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StageObjectSpecWire {
    pub max_extent: u64,
    pub alignment: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StageRingSpecWire {
    pub data_capacity: u64,
    pub alignment: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StageInboundEdgeWire {
    pub edge_id: u64,
    pub kind: StageEdgeKindWire,
    pub object_spec: StageObjectSpecWire,
    pub ring_spec: StageRingSpecWire,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StageOutboundEdgeWire {
    pub edge_id: u64,
    pub kind: StageEdgeKindWire,
    pub consumer_node_id: u64,
    pub consumer_endpoint: Option<EndpointAddr>,
    pub object_spec: StageObjectSpecWire,
    pub ring_spec: StageRingSpecWire,
}

impl StageInboundEdgeWire {
    fn fallback(edge_id: u64) -> Self {
        Self {
            edge_id,
            kind: StageEdgeKindWire::Activation,
            object_spec: StageObjectSpecWire {
                max_extent: 4096,
                alignment: 4,
            },
            ring_spec: StageRingSpecWire {
                data_capacity: 4096 + run_plan::MO01_HEADER_BYTES,
                alignment: 64,
            },
        }
    }
}

impl StageOutboundEdgeWire {
    fn fallback(edge_id: u64) -> Self {
        Self {
            edge_id,
            kind: StageEdgeKindWire::Activation,
            consumer_node_id: 0,
            consumer_endpoint: None,
            object_spec: StageObjectSpecWire {
                max_extent: 4096,
                alignment: 4,
            },
            ring_spec: StageRingSpecWire {
                data_capacity: 4096 + run_plan::MO01_HEADER_BYTES,
                alignment: 64,
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StageProvisionWire {
    pub run_id: u64,
    pub authorized_orchestrator: u64,
    pub node_id: u64,
    pub stage_index: u32,
    pub stage_count: u32,
    pub layer_start: u32,
    pub layer_end_exclusive: u32,
    pub inbound_edge_id: u64,
    pub outbound_edge_id: u64,
    pub inbound_edge: Option<StageInboundEdgeWire>,
    pub outbound_edge: Option<StageOutboundEdgeWire>,
    pub model_id: String,
    pub gguf_source: run_plan::GgufSource,
    pub tokenizer: run_plan::TokenizerSource,
    pub stage_shard_plan: Option<StageShardPlan>,
}

impl StageProvisionWire {
    fn to_core(&self) -> stage::ProvisionStage {
        stage::ProvisionStage {
            run_id: stage::RunId(self.run_id),
            authorized_orchestrator: stage::NodeId(self.authorized_orchestrator),
            node_id: stage::NodeId(self.node_id),
            stage_index: self.stage_index,
            stage_count: self.stage_count,
            layer_range: stage::LayerRange {
                start: self.layer_start,
                end_exclusive: self.layer_end_exclusive,
            },
            inbound: stage::EdgeProvision::inbound(stage::EdgeId(self.inbound_edge_id)),
            outbound: stage::EdgeProvision::outbound(stage::EdgeId(self.outbound_edge_id)),
            weight_source: stage::WeightSource::new(
                self.model_id.clone(),
                self.gguf_source.clone(),
                self.tokenizer.clone(),
            ),
            shard_plan: self.stage_shard_plan.clone(),
        }
    }
}

// TODO: Node agent should not be handling prompts and weights like this
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum NodeAgentMsg {
    ProvisionStage(Box<StageProvisionWire>),
    MarkWorkerReady,
    RuntimeLoaded {
        run_id: u64,
        node_id: u64,
        stage_index: u32,
        endpoint: EndpointAddr,
        node_actor: ActorAddress,
        readiness_id: u64,
        #[serde(default)]
        artifact_digest: Option<String>,
        #[serde(default)]
        deployment_generation: Option<String>,
    },
    JoinPeers {
        endpoints: Vec<EndpointAddr>,
    },
    ResyncRoutes,
    RuntimeReadyAck {
        run_id: u64,
        node_id: u64,
        stage_index: u32,
        readiness_id: u64,
    },
    RebindOrchestrator {
        orchestrator_actor: ActorAddress,
        control_generation: u64,
    },
    MarkWeightsReady {
        run_id: u64,
        node_id: u64,
        stage_index: u32,
    },
    MarkInboundEdgeReady {
        edge_id: u64,
    },
    MarkOutboundEdgeReady {
        edge_id: u64,
    },
    ObjectLoaded {
        edge_id: u64,
        object_id: u64,
        sequence: u64,
        handle_generation: u64,
        handle_id: u64,
    },
    StepCompleted {
        step_id: u64,
    },
    WorkerCrashed {
        reason: Option<String>,
    },
    StepFailed {
        step_id: u64,
    },
    ObjectFailed {
        edge_id: u64,
        object_id: Option<u64>,
    },
    OutputFault {
        edge_id: u64,
    },
    EdgeFault {
        edge_id: u64,
    },
    StopRun {
        run_id: u64,
    },
    LocalEdgesStopped {
        run_id: u64,
    },
    WorkerRingsQuiesced {
        run_id: u64,
    },
    DeviceObjectsReleased {
        run_id: u64,
    },
    WorkerRoleReset {
        run_id: u64,
    },
    Snapshot {
        reply_to: ActorAddress,
    },
    InferPrompt {
        request_id: u64,
        prompt: String,
        max_tokens: u32,
        reply_to: ActorAddress,
    },
    EncodePrompt {
        request_id: u64,
        prompt: String,
        reply_to: ActorAddress,
    },
    DecodeTokens {
        request_id: u64,
        tokens: Vec<u32>,
        reply_to: ActorAddress,
    },
    Contextual(ContextualNodeCommand),
}

impl NetworkMessage for NodeAgentMsg {
    fn type_tag() -> &'static str {
        "myelin::NodeAgentMsg"
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StageCommandWire {
    EstablishInboundEdge {
        edge_id: u64,
        edge: StageInboundEdgeWire,
    },
    EstablishOutboundEdge {
        edge_id: u64,
        edge: StageOutboundEdgeWire,
    },
    ConfigureWorkerRole {
        run_id: u64,
        stage_index: u32,
        layer_start: u32,
        layer_end_exclusive: u32,
    },
    LoadWeights {
        model_id: String,
        gguf_source: run_plan::GgufSource,
        tokenizer: run_plan::TokenizerSource,
        layer_start: u32,
        layer_end_exclusive: u32,
        stage_shard_plan: Option<StageShardPlan>,
    },
    ExecuteStep {
        step_id: u64,
        input_edge_id: u64,
        object_id: u64,
        sequence: u64,
        output_edge_ids: Vec<u64>,
    },
    ReleaseInputHandle {
        object_id: u64,
        handle_generation: u64,
        handle_id: u64,
    },
    StopLocalEdges {
        run_id: u64,
    },
    ReleaseRunDeviceObjects {
        run_id: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StageLifecycleWire {
    StageReady {
        run_id: u64,
        stage_index: u32,
    },
    StepAccepted {
        run_id: u64,
        stage_index: u32,
        sequence: u64,
    },
    StageFault {
        run_id: u64,
        stage_index: u32,
    },
    StageStopped {
        run_id: u64,
        stage_index: u32,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum NodeAgentReport {
    Command(Box<StageCommandWire>),
    Lifecycle(StageLifecycleWire),
    PromptRequested {
        request_id: u64,
        prompt: String,
        max_tokens: u32,
        reply_to: ActorAddress,
    },
    EncodePromptRequested {
        request_id: u64,
        prompt: String,
        reply_to: ActorAddress,
    },
    DecodeTokensRequested {
        request_id: u64,
        tokens: Vec<u32>,
        reply_to: ActorAddress,
    },
    RuntimeReadyAck {
        run_id: u64,
        node_id: u64,
        stage_index: u32,
        readiness_id: u64,
    },
    Snapshot {
        commands: Vec<StageCommandWire>,
        events: Vec<StageLifecycleWire>,
    },
}

impl NetworkMessage for NodeAgentReport {
    fn type_tag() -> &'static str {
        "myelin::NodeAgentReport"
    }
}

pub(crate) struct NodeAgentActor {
    core: stage::StageController,
    logical_node_id: u64,
    orchestrator: ActorAddress,
    report_to: Option<ActorAddress>,
    contextual_controller: Option<ActorAddress>,
    peer_connector: Option<PeerConnector>,
    directory: Option<ActorAddress>,
    control_generation: u64,
    inbound_edge: Option<StageInboundEdgeWire>,
    outbound_edge: Option<StageOutboundEdgeWire>,
    command_cursor: usize,
    event_cursor: usize,
    last_worker_crash: Option<String>,
}

impl NodeAgentActor {
    pub(crate) fn new(
        local_node_id: stage::NodeId,
        orchestrator: ActorAddress,
        report_to: Option<ActorAddress>,
    ) -> Self {
        Self {
            core: stage::StageController::new(local_node_id),
            logical_node_id: local_node_id.0,
            orchestrator,
            report_to,
            contextual_controller: None,
            peer_connector: None,
            directory: None,
            control_generation: 0,
            inbound_edge: None,
            outbound_edge: None,
            command_cursor: 0,
            event_cursor: 0,
            last_worker_crash: None,
        }
    }

    pub(crate) fn with_contextual_controller(mut self, controller: ActorAddress) -> Self {
        self.contextual_controller = Some(controller);
        self
    }

    pub(crate) fn with_peer_connector(mut self, connector: PeerConnector) -> Self {
        self.peer_connector = Some(connector);
        self
    }

    pub(crate) fn with_directory_actor(mut self, directory: ActorAddress) -> Self {
        self.directory = Some(directory);
        self
    }

    fn forward_prompt_or_snapshot(&mut self, ctx: &Ctx, msg: NodeAgentMsg) -> Option<NodeAgentMsg> {
        match msg {
            NodeAgentMsg::InferPrompt {
                request_id,
                prompt,
                max_tokens,
                reply_to,
            } => {
                self.report(
                    ctx,
                    NodeAgentReport::PromptRequested {
                        request_id,
                        prompt,
                        max_tokens,
                        reply_to,
                    },
                );
                None
            }
            NodeAgentMsg::EncodePrompt {
                request_id,
                prompt,
                reply_to,
            } => {
                self.report(
                    ctx,
                    NodeAgentReport::EncodePromptRequested {
                        request_id,
                        prompt,
                        reply_to,
                    },
                );
                None
            }
            NodeAgentMsg::DecodeTokens {
                request_id,
                tokens,
                reply_to,
            } => {
                self.report(
                    ctx,
                    NodeAgentReport::DecodeTokensRequested {
                        request_id,
                        tokens,
                        reply_to,
                    },
                );
                None
            }
            NodeAgentMsg::Snapshot { reply_to } => {
                let _ = ctx.send(
                    reply_to,
                    NodeAgentReport::Snapshot {
                        commands: self
                            .core
                            .commands()
                            .iter()
                            .map(StageCommandWire::from)
                            .collect(),
                        events: self
                            .core
                            .events()
                            .iter()
                            .map(StageLifecycleWire::from)
                            .collect(),
                    },
                );
                None
            }
            NodeAgentMsg::Contextual(command) => {
                let (request_id, reply_to, event) = match command {
                    ContextualNodeCommand::AcknowledgeEvent {
                        delivery_owner,
                        reply_to,
                        sequence,
                    } => {
                        let _ = ctx.send(
                            delivery_owner,
                            crate::contextual_process::ContextualEventDeliveryIn::Acknowledge {
                                reply_to,
                                sequence,
                            },
                        );
                        return None;
                    }
                    ContextualNodeCommand::Query {
                        request_id,
                        reply_to,
                    } if reply_to != self.orchestrator => (
                        request_id,
                        reply_to,
                        ContextualProcessEventKind::ControlUnavailable {
                            error: "contextual query targets a superseded orchestrator".to_owned(),
                        },
                    ),
                    command if self.contextual_controller.is_some() => {
                        let _ = ctx.send(
                            self.contextual_controller
                                .expect("controller presence checked"),
                            ContextualProcessControllerIn::Command(command),
                        );
                        return None;
                    }
                    // No controller means there is no pending operation to release.
                    ContextualNodeCommand::Cancel { .. } => return None,
                    ContextualNodeCommand::Spawn {
                        request_id,
                        reply_to,
                        ..
                    } => (
                        request_id,
                        reply_to,
                        ContextualProcessEventKind::SpawnRejected {
                            error: CONTROL_UNAVAILABLE.to_owned(),
                        },
                    ),
                    ContextualNodeCommand::Stop {
                        request_id,
                        reply_to,
                        ..
                    } => (
                        request_id,
                        reply_to,
                        ContextualProcessEventKind::StopRejected {
                            error: CONTROL_UNAVAILABLE.to_owned(),
                        },
                    ),
                    ContextualNodeCommand::Query {
                        request_id,
                        reply_to,
                    } => (
                        request_id,
                        reply_to,
                        ContextualProcessEventKind::ControlUnavailable {
                            error: CONTROL_UNAVAILABLE.to_owned(),
                        },
                    ),
                };
                let _ = ctx.send(
                    reply_to,
                    OrchestratorMsg::ContextualEvent {
                        observation: ContextualProcessEvent {
                            request_id,
                            logical_node_id: self.logical_node_id,
                            event,
                        },
                        delivery_owner: None,
                        sequence: 0,
                    },
                );
                None
            }
            other => Some(other),
        }
    }

    fn observe(&mut self, ctx: &Ctx, msg: NodeAgentMsg) {
        if let NodeAgentMsg::RebindOrchestrator {
            orchestrator_actor,
            control_generation,
        } = msg
        {
            if control_generation >= self.control_generation {
                if orchestrator_actor != self.orchestrator
                    && let Some(controller) = self.contextual_controller
                {
                    let _ = ctx.send(
                        controller,
                        ContextualProcessControllerIn::SupersedeOrchestrator {
                            previous: self.orchestrator,
                        },
                    );
                }
                self.orchestrator = orchestrator_actor;
                self.control_generation = control_generation;
            }
            return;
        }
        let Some(msg) = self.forward_prompt_or_snapshot(ctx, msg) else {
            return;
        };
        match msg {
            NodeAgentMsg::JoinPeers { endpoints } => {
                if let Some(connector) = &self.peer_connector {
                    for endpoint in endpoints {
                        connector.connect(endpoint);
                    }
                }
            }
            NodeAgentMsg::ResyncRoutes => {
                if let Some(directory) = self.directory {
                    let _ = ctx.send(directory, DirectoryIn::Resync);
                }
            }
            NodeAgentMsg::ProvisionStage(provision) => {
                self.core.observe(stage::StageEvent::ProvisionStage {
                    from: stage::NodeId(provision.authorized_orchestrator),
                    provision: Box::new(provision.to_core()),
                });
                self.inbound_edge = provision.inbound_edge;
                self.outbound_edge = provision.outbound_edge;
            }
            NodeAgentMsg::MarkWorkerReady => self.core.observe(stage::StageEvent::WorkerReady),
            NodeAgentMsg::RuntimeLoaded {
                run_id,
                node_id,
                stage_index,
                endpoint,
                node_actor,
                readiness_id,
                artifact_digest,
                deployment_generation,
            } => {
                self.core.observe(stage::StageEvent::WorkerReady);
                let _ = ctx.send(
                    self.orchestrator,
                    OrchestratorMsg::ObserveNodeRuntimeReady {
                        run_id,
                        node_id,
                        stage_index,
                        endpoint,
                        node_actor,
                        readiness_id,
                        artifact_digest,
                        deployment_generation,
                    },
                );
            }
            NodeAgentMsg::RuntimeReadyAck {
                run_id,
                node_id,
                stage_index,
                readiness_id,
            } => {
                let _ = ctx.send(
                    self.orchestrator,
                    OrchestratorMsg::ObserveNodeRuntimeReadyAck {
                        run_id,
                        node_id,
                        stage_index,
                        readiness_id,
                    },
                );
                self.report(
                    ctx,
                    NodeAgentReport::RuntimeReadyAck {
                        run_id,
                        node_id,
                        stage_index,
                        readiness_id,
                    },
                );
            }
            NodeAgentMsg::MarkWeightsReady {
                run_id,
                node_id,
                stage_index,
            } => {
                let _ = ctx.send(
                    self.orchestrator,
                    OrchestratorMsg::ObserveWeightsReady {
                        run_id,
                        node_id,
                        stage_index,
                    },
                );
                self.core.observe(stage::StageEvent::WeightsReady)
            }
            NodeAgentMsg::MarkInboundEdgeReady { edge_id } => {
                self.core.observe(stage::StageEvent::InboundEdgeReady {
                    edge_id: stage::EdgeId(edge_id),
                })
            }
            NodeAgentMsg::MarkOutboundEdgeReady { edge_id } => {
                self.core.observe(stage::StageEvent::OutboundEdgeReady {
                    edge_id: stage::EdgeId(edge_id),
                })
            }
            NodeAgentMsg::ObjectLoaded {
                edge_id,
                object_id,
                sequence,
                handle_generation,
                handle_id,
            } => self.core.observe(stage::StageEvent::ObjectLoaded {
                edge_id: stage::EdgeId(edge_id),
                object_id: stage::ObjectId(object_id),
                sequence,
                handle: stage::DeviceHandle {
                    generation: handle_generation,
                    id: handle_id,
                },
            }),
            NodeAgentMsg::StepCompleted { step_id } => {
                self.core.observe(stage::StageEvent::StepCompleted {
                    step_id: stage::StepId(step_id),
                })
            }
            NodeAgentMsg::WorkerCrashed { reason } => {
                self.last_worker_crash = reason;
                self.core.observe(stage::StageEvent::WorkerCrashed)
            }
            NodeAgentMsg::StepFailed { step_id } => {
                self.core.observe(stage::StageEvent::StepFailed {
                    step_id: stage::StepId(step_id),
                })
            }
            NodeAgentMsg::ObjectFailed { edge_id, object_id } => {
                self.core.observe(stage::StageEvent::ObjectFailed {
                    edge_id: stage::EdgeId(edge_id),
                    object_id: object_id.map(stage::ObjectId),
                })
            }
            NodeAgentMsg::OutputFault { edge_id } => {
                self.core.observe(stage::StageEvent::OutputFault {
                    edge_id: stage::EdgeId(edge_id),
                })
            }
            NodeAgentMsg::EdgeFault { edge_id } => {
                self.core.observe(stage::StageEvent::EdgeFault {
                    edge_id: stage::EdgeId(edge_id),
                })
            }
            NodeAgentMsg::StopRun { run_id } => self.core.observe(stage::StageEvent::StopRun {
                run_id: stage::RunId(run_id),
            }),
            NodeAgentMsg::LocalEdgesStopped { run_id } => {
                self.core.observe(stage::StageEvent::LocalEdgesStopped {
                    run_id: stage::RunId(run_id),
                })
            }
            NodeAgentMsg::WorkerRingsQuiesced { run_id } => {
                self.core.observe(stage::StageEvent::WorkerRingsQuiesced {
                    run_id: stage::RunId(run_id),
                })
            }
            NodeAgentMsg::DeviceObjectsReleased { run_id } => {
                self.core.observe(stage::StageEvent::DeviceObjectsReleased {
                    run_id: stage::RunId(run_id),
                })
            }
            NodeAgentMsg::WorkerRoleReset { run_id } => {
                self.core.observe(stage::StageEvent::WorkerRoleReset {
                    run_id: stage::RunId(run_id),
                })
            }
            NodeAgentMsg::InferPrompt { .. }
            | NodeAgentMsg::EncodePrompt { .. }
            | NodeAgentMsg::DecodeTokens { .. }
            | NodeAgentMsg::Snapshot { .. } => unreachable!("prompt messages returned early"),
            NodeAgentMsg::Contextual(_) => return,
            NodeAgentMsg::RebindOrchestrator { .. } => {
                unreachable!("rebind messages returned early")
            }
        }
        self.drain_outputs(ctx);
    }

    fn drain_outputs(&mut self, ctx: &Ctx) {
        for command in &self.core.commands()[self.command_cursor..] {
            self.report(
                ctx,
                NodeAgentReport::Command(Box::new(self.command_wire(command))),
            );
        }
        self.command_cursor = self.core.commands().len();

        for event in &self.core.events()[self.event_cursor..] {
            match event {
                stage::StageLifecycleEvent::StageReady {
                    run_id,
                    stage_index,
                } => {
                    let _ = ctx.send(
                        self.orchestrator,
                        OrchestratorMsg::ObserveStageReady {
                            run_id: run_id.0,
                            stage_index: *stage_index,
                        },
                    );
                }
                stage::StageLifecycleEvent::StageFault {
                    run_id,
                    stage_index,
                    ..
                } => {
                    let _ = ctx.send(
                        self.orchestrator,
                        OrchestratorMsg::ObserveStageFault {
                            run_id: run_id.0,
                            stage_index: *stage_index,
                            reason: self.last_worker_crash.clone(),
                        },
                    );
                }
                stage::StageLifecycleEvent::StageStopped {
                    run_id,
                    stage_index,
                } => {
                    let _ = ctx.send(
                        self.orchestrator,
                        OrchestratorMsg::ObserveStageStopped {
                            run_id: run_id.0,
                            stage_index: *stage_index,
                        },
                    );
                }
                stage::StageLifecycleEvent::StepAccepted { .. } => {}
            }
            self.report(ctx, NodeAgentReport::Lifecycle(event.into()));
        }
        self.event_cursor = self.core.events().len();
    }

    fn report(&self, ctx: &Ctx, report: NodeAgentReport) {
        if let Some(report_to) = self.report_to {
            let _ = ctx.send(report_to, report);
        }
    }

    fn command_wire(&self, command: &stage::StageCommand) -> StageCommandWire {
        match command {
            stage::StageCommand::EstablishInboundEdge { edge_id } => {
                let edge = self
                    .inbound_edge
                    .clone()
                    .filter(|edge| edge.edge_id == edge_id.0)
                    .unwrap_or_else(|| StageInboundEdgeWire::fallback(edge_id.0));
                StageCommandWire::EstablishInboundEdge {
                    edge_id: edge_id.0,
                    edge,
                }
            }
            stage::StageCommand::EstablishOutboundEdge { edge_id } => {
                let edge = self
                    .outbound_edge
                    .clone()
                    .filter(|edge| edge.edge_id == edge_id.0)
                    .unwrap_or_else(|| StageOutboundEdgeWire::fallback(edge_id.0));
                StageCommandWire::EstablishOutboundEdge {
                    edge_id: edge_id.0,
                    edge,
                }
            }
            _ => command.into(),
        }
    }
}

impl ActorInterface for NodeAgentActor {
    type Incoming = NodeAgentMsg;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, msg: Self::Incoming) {
        self.observe(ctx, msg);
    }
}

impl From<&stage::StageCommand> for StageCommandWire {
    fn from(command: &stage::StageCommand) -> Self {
        match command {
            stage::StageCommand::EstablishInboundEdge { edge_id } => Self::EstablishInboundEdge {
                edge_id: edge_id.0,
                edge: StageInboundEdgeWire::fallback(edge_id.0),
            },
            stage::StageCommand::EstablishOutboundEdge { edge_id } => Self::EstablishOutboundEdge {
                edge_id: edge_id.0,
                edge: StageOutboundEdgeWire::fallback(edge_id.0),
            },
            stage::StageCommand::ConfigureWorkerRole {
                run_id,
                stage_index,
                layer_range,
            } => Self::ConfigureWorkerRole {
                run_id: run_id.0,
                stage_index: *stage_index,
                layer_start: layer_range.start,
                layer_end_exclusive: layer_range.end_exclusive,
            },
            stage::StageCommand::LoadWeights {
                source,
                range,
                shard_plan,
            } => Self::LoadWeights {
                model_id: source.model_id.clone(),
                gguf_source: source.gguf_source.clone(),
                tokenizer: source.tokenizer.clone(),
                layer_start: range.start,
                layer_end_exclusive: range.end_exclusive,
                stage_shard_plan: shard_plan.as_ref().clone(),
            },
            stage::StageCommand::ExecuteStep(step) => Self::ExecuteStep {
                step_id: step.step_id.0,
                input_edge_id: step.input.edge_id.0,
                object_id: step.input.object_id.0,
                sequence: step.input.sequence,
                output_edge_ids: step.outputs.iter().map(|output| output.edge_id.0).collect(),
            },
            stage::StageCommand::ReleaseInputHandle { object_id, handle } => {
                Self::ReleaseInputHandle {
                    object_id: object_id.0,
                    handle_generation: handle.generation,
                    handle_id: handle.id,
                }
            }
            stage::StageCommand::StopLocalEdges { run_id } => {
                Self::StopLocalEdges { run_id: run_id.0 }
            }
            stage::StageCommand::ReleaseRunDeviceObjects { run_id } => {
                Self::ReleaseRunDeviceObjects { run_id: run_id.0 }
            }
        }
    }
}

impl From<&stage::StageLifecycleEvent> for StageLifecycleWire {
    fn from(event: &stage::StageLifecycleEvent) -> Self {
        match event {
            stage::StageLifecycleEvent::StageReady {
                run_id,
                stage_index,
            } => Self::StageReady {
                run_id: run_id.0,
                stage_index: *stage_index,
            },
            stage::StageLifecycleEvent::StepAccepted {
                run_id,
                stage_index,
                sequence,
            } => Self::StepAccepted {
                run_id: run_id.0,
                stage_index: *stage_index,
                sequence: *sequence,
            },
            stage::StageLifecycleEvent::StageFault {
                run_id,
                stage_index,
                ..
            } => Self::StageFault {
                run_id: run_id.0,
                stage_index: *stage_index,
            },
            stage::StageLifecycleEvent::StageStopped {
                run_id,
                stage_index,
            } => Self::StageStopped {
                run_id: run_id.0,
                stage_index: *stage_index,
            },
        }
    }
}

pub(crate) fn register_codecs(registry: &mut CodecRegistry) {
    registry
        .register::<NodeAgentMsg, _>(JsonCodec::<NodeAgentMsg>::default())
        .expect("unique codec registration");
    registry
        .register::<NodeAgentReport, _>(JsonCodec::<NodeAgentReport>::default())
        .expect("unique codec registration");
}
