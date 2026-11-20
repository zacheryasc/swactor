//! Myelin-system swactor distribution runtime wiring.
//!
//! This is the production version of the actor-stack setup that integration
//! tests used to copy by hand: a swactor runtime, event-driven membership and
//! distribution actors, codec/transport routing, and actor-directory mirrors.
//! Authenticated transport lifecycle and actual mutations drive progression.

use parking_lot::Mutex as ObservationMutex;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, RwLock, Weak};

use swactor::actor::{ActorAddress, ActorInterface};
use swactor::config::RuntimeConfig;
use swactor::runtime::{Ctx, Runtime, RuntimeParts};
use swactor::stats::StatsHook;
use swactor::std::StdExtension;
use swactor_engine::EngineHandle;
use swactor_transport::{CodecRegistry, CodecRemoteSink, NetworkMessage, TransportRouter};

use distribution::directory_actor::{DirectoryActor, DirectoryClaims, DirectoryIn};
use distribution::membership_actor::{ObservedMembershipTransition, TransportMembershipActor};
use distribution::messages::{
    DirectoryGossip, MetadataGossip, RegistryGossip, actor_codec_registry,
};
use distribution::node::DistributedNodeConfig;
use distribution::node_metadata_actor::{MetadataActor, MetadataIn};
use distribution::registry_actor::{RegistryActor, RegistryIn, RegistryView};
use distribution::swim::actor::MembershipChanged;
use distribution::swim::member_list::MemberList;
use distribution::telemetry::TransportMembershipTransition;
use distribution::transport_bridge::{
    Outbox, OutboxPeerDirectory, OutboxRouteBinder, RelayMirror, RouteView, RouteViewTransport,
};
use distribution::types::{DirectoryEntry, MemberState, NodeId};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DistributionActorAddrs {
    pub swim: ActorAddress,
    pub registry: ActorAddress,
    pub metadata: ActorAddress,
    pub directory: ActorAddress,
    pub membership_fanout: ActorAddress,
}

type MembershipWatchers = Arc<ObservationMutex<Vec<Weak<dyn Fn() + Send + Sync>>>>;

pub(crate) struct DistributionRuntimeStack {
    pub runtime: Runtime,
    /// The engine owning this runtime and its supporting I/O work.
    pub engine: EngineHandle,
    pub codec: Arc<CodecRegistry>,
    pub outbox: Outbox,
    pub relay_mirror: RelayMirror,
    pub route_view: RouteView,
    pub pinned_routes: RouteView,
    pub route_binder: Arc<OutboxRouteBinder>,
    pub registry_view: RegistryView,
    pub directory_claims: DirectoryClaims,
    pub membership_mirror: Arc<Mutex<MemberList>>,
    membership_transitions: Arc<ObservationMutex<VecDeque<ObservedMembershipTransition>>>,
    membership_watchers: MembershipWatchers,
    pub actors: DistributionActorAddrs,
}

pub(crate) struct RegistryServicePublication {
    _wake: Arc<dyn Fn() + Send + Sync>,
    _connection_watch: iroh_driver::ConnectionWatch,
}

impl RegistryServicePublication {
    pub(crate) fn start(
        stack: &DistributionRuntimeStack,
        driver: &iroh_driver::IrohDriver,
        name: &'static str,
        actor: ActorAddress,
        timestamp: u64,
        recovery_peers: Vec<NodeId>,
    ) -> Result<Self, String> {
        let wake = Self::watch_registry(stack, name, actor, timestamp, recovery_peers)?;
        let connection_watch = driver
            .connection_observer()
            .watch_connections(Arc::clone(&wake));
        Ok(Self {
            _wake: wake,
            _connection_watch: connection_watch,
        })
    }

    fn watch_registry(
        stack: &DistributionRuntimeStack,
        name: &'static str,
        actor: ActorAddress,
        timestamp: u64,
        recovery_peers: Vec<NodeId>,
    ) -> Result<Arc<dyn Fn() + Send + Sync>, String> {
        stack
            .runtime
            .send_to(
                stack.actors.registry,
                RegistryIn::RegisterNameAt {
                    name: name.to_owned(),
                    actor_addr: actor,
                    timestamp,
                },
            )
            .map_err(|error| format!("publish {name}: {error}"))?;
        let publisher = stack
            .runtime
            .spawn(RegistryServicePublisher {
                registry: stack.actors.registry,
                view: Arc::clone(&stack.registry_view),
                name,
                actor,
                timestamp,
                rebind: recovery_peers,
            })
            .map_err(|error| format!("spawn {name} publisher: {error}"))?;
        let sender = stack.runtime.create_sender();
        let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            let _ = sender.send_to(
                publisher,
                RegistryIn::RegisterNameAt {
                    name: name.to_owned(),
                    actor_addr: actor,
                    timestamp,
                },
            );
        });
        stack
            .runtime
            .send_to(
                stack.actors.registry,
                RegistryIn::WatchName {
                    name: name.to_owned(),
                    changed: Arc::downgrade(&wake),
                },
            )
            .map_err(|error| format!("watch {name} publication: {error}"))?;
        Ok(wake)
    }
}

struct RegistryServicePublisher {
    registry: ActorAddress,
    view: RegistryView,
    name: &'static str,
    actor: ActorAddress,
    timestamp: u64,
    /// Persist until each peer acknowledges the exact current binding.
    rebind: Vec<NodeId>,
}

impl ActorInterface for RegistryServicePublisher {
    type Incoming = RegistryIn;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx<'_>, message: RegistryIn) {
        match message {
            RegistryIn::NameAcknowledged { entry, peer } => {
                let current = entry.name == self.name
                    && entry.actor_addr == self.actor
                    && !entry.tombstone
                    && self
                        .view
                        .read()
                        .expect("registry view poisoned")
                        .entries
                        .iter()
                        .any(|current| {
                            current.name == entry.name
                                && current.actor_addr == entry.actor_addr
                                && current.node_id == entry.node_id
                                && current.timestamp == entry.timestamp
                                && current.generation == entry.generation
                                && !current.tombstone
                        });
                if current {
                    self.rebind.retain(|pending| *pending != peer);
                }
            }
            RegistryIn::RegisterNameAt {
                name,
                actor_addr,
                timestamp,
            } if name == self.name && actor_addr == self.actor && timestamp == self.timestamp => {
                let published = self
                    .view
                    .read()
                    .expect("registry view poisoned")
                    .entries
                    .iter()
                    .any(|entry| {
                        entry.name == self.name
                            && !entry.tombstone
                            && entry.actor_addr == self.actor
                    });
                if !published {
                    let _ = ctx.send(
                        self.registry,
                        RegistryIn::RegisterNameAt {
                            name: self.name.to_owned(),
                            actor_addr: self.actor,
                            timestamp: self.timestamp,
                        },
                    );
                }
                // Registry and transport observations retry outstanding recovery
                // obligations; elapsed time never abandons a persisted worker.
                if !self.rebind.is_empty() {
                    let _ = ctx.send(
                        self.registry,
                        RegistryIn::DisseminateNameTo {
                            name: self.name.to_owned(),
                            peers: self.rebind.clone(),
                            reply_to: ctx.self_addr(),
                        },
                    );
                }
            }
            _ => {}
        }
    }
}

impl DistributionRuntimeStack {
    /// Build and configure the core swactor runtime parts + codec, returning the
    /// cloned runtime handle and shared transport router needed by
    /// [`new_from_runtime`]. The parts are fully configured — extension, remote
    /// sink, statistics hook — but no actors are spawned yet.
    ///
    /// This split lets the engine own the runtime workers before the driver
    /// exists: construct the parts, clone the runtime handle, hand the parts to
    /// [`Engine::new`](swactor_engine::Engine), create the driver (which needs
    /// the engine handle), then spawn actors via [`new_from_runtime`] using
    /// `driver.node_id()`.
    pub(crate) fn build_runtime(
        extend_codecs: impl FnOnce(&mut CodecRegistry),
        stats_hook: Option<Arc<dyn StatsHook>>,
    ) -> (
        RuntimeParts,
        Runtime,
        Arc<CodecRegistry>,
        Arc<TransportRouter>,
    ) {
        let mut parts = RuntimeParts::new(RuntimeConfig::default())
            .with_extension(Arc::new(StdExtension::new()));
        let mut codec = actor_codec_registry();
        extend_codecs(&mut codec);
        let codec = Arc::new(codec);
        let transport_router = Arc::new(TransportRouter::new());
        let runtime = parts.runtime().clone();
        runtime.set_remote_sink(Arc::new(CodecRemoteSink::new(
            Arc::clone(&codec),
            Arc::clone(&transport_router),
        )));
        if let Some(hook) = stats_hook {
            parts = parts.with_stats_hook(hook);
        }
        (parts, runtime, codec, transport_router)
    }

    /// Spawn the four distribution protocol actors on a pre-built runtime.
    /// Used after [`build_runtime`] when the engine already owns the workers.
    pub(crate) fn new_from_runtime(
        runtime: Runtime,
        codec: Arc<CodecRegistry>,
        transport_router: Arc<TransportRouter>,
        node_id: NodeId,
        config: DistributedNodeConfig,
        engine: EngineHandle,
    ) -> Self {
        let outbox: Outbox = Arc::new(Default::default());
        let relay_mirror: RelayMirror = Arc::new(RwLock::new(HashMap::new()));
        let route_view: RouteView = Arc::new(RwLock::new(HashMap::new()));
        let pinned_routes: RouteView = Arc::new(RwLock::new(HashMap::new()));
        let peer_directory = Arc::new(OutboxPeerDirectory::new(
            Arc::clone(&transport_router),
            Arc::clone(&outbox),
        ));
        let registry_view = Arc::new(RwLock::new(Default::default()));

        let registry_addr = runtime
            .spawn(
                RegistryActor::new(node_id, config.registry.clone(), peer_directory.clone())
                    .with_view(Arc::clone(&registry_view))
                    .with_event_dissemination(),
            )
            .expect("spawn RegistryActor");
        let metadata_addr = runtime
            .spawn(
                MetadataActor::new(
                    node_id,
                    config.metadata_lambda,
                    peer_directory.clone(),
                    Arc::clone(&relay_mirror),
                )
                .with_event_dissemination(),
            )
            .expect("spawn MetadataActor");
        let route_view_transport = Arc::new(RouteViewTransport::new(
            Arc::clone(&route_view),
            Arc::clone(&outbox),
        ));
        let route_binder = Arc::new(OutboxRouteBinder::new(
            Arc::clone(&transport_router),
            Arc::clone(&route_view_transport),
        ));
        let directory = DirectoryActor::with_pinned_routes(
            node_id,
            peer_directory.clone(),
            Arc::clone(&route_view),
            Arc::clone(&pinned_routes),
            route_binder.clone(),
        )
        .with_event_dissemination();
        let directory_claims = directory.claims();
        let directory_addr = runtime.spawn(directory).expect("spawn DirectoryActor");

        let membership_mirror = Arc::new(Mutex::new(MemberList::new(NodeId([0xFF; 32]))));
        let membership_transitions = Arc::new(ObservationMutex::new(VecDeque::new()));
        let membership_watchers = Arc::new(ObservationMutex::new(Vec::new()));
        let fanout_addr = runtime
            .spawn(MembershipFanout {
                registry: registry_addr,
                metadata: metadata_addr,
                directory: directory_addr,
                mirror: Arc::clone(&membership_mirror),
                transitions: Arc::clone(&membership_transitions),
                watchers: Arc::clone(&membership_watchers),
            })
            .expect("spawn MembershipFanout");
        let swim_addr = runtime
            .spawn(TransportMembershipActor::new(
                node_id,
                peer_directory,
                fanout_addr,
            ))
            .expect("spawn transport membership actor");

        Self {
            runtime,
            engine,
            codec,
            outbox,
            relay_mirror,
            route_view,
            route_binder,
            pinned_routes,
            membership_mirror,
            registry_view,
            directory_claims,
            membership_transitions,
            membership_watchers,
            actors: DistributionActorAddrs {
                swim: swim_addr,
                registry: registry_addr,
                metadata: metadata_addr,
                directory: directory_addr,
                membership_fanout: fanout_addr,
            },
        }
    }

    pub(crate) fn actor_bridge_routes(&self) -> HashMap<String, ActorAddress> {
        let mut routes = HashMap::new();
        for tag in [
            "swactor_dist::Ping",
            "swactor_dist::Ack",
            "swactor_dist::PingReq",
            "swactor_dist::IndirectAck",
            "swactor_dist::JoinRequest",
            "swactor_dist::JoinResponse",
            "swactor_dist::MembershipGossip",
        ] {
            routes.insert(tag.to_owned(), self.actors.swim);
        }
        routes.insert(RegistryGossip::type_tag().to_owned(), self.actors.registry);
        routes.insert(MetadataGossip::type_tag().to_owned(), self.actors.metadata);
        routes.insert(
            DirectoryGossip::type_tag().to_owned(),
            self.actors.directory,
        );
        routes.insert(
            "swactor_dist::DirectoryRouteOffer".to_owned(),
            self.actors.directory,
        );
        routes.insert(
            "swactor_dist::DirectoryRouteAck".to_owned(),
            self.actors.directory,
        );
        routes
    }

    /// Observe the published membership mirror. Register before the initial
    /// callback so a concurrent transition cannot be lost.
    pub(crate) fn watch_membership(&self, changed: Weak<dyn Fn() + Send + Sync>) {
        let callback = changed.upgrade();
        self.membership_watchers.lock().push(changed);
        if let Some(callback) = callback {
            callback();
        }
    }

    pub(crate) fn register_local_actor(&self, entry: DirectoryEntry) {
        let _ = self
            .runtime
            .send_to(self.actors.directory, DirectoryIn::Register(entry));
    }

    pub(crate) fn member_state(&self, node_id: NodeId) -> Option<MemberState> {
        self.membership_mirror
            .lock()
            .ok()?
            .get(&node_id)
            .map(|entry| entry.state)
    }

    pub(crate) fn route_owner(&self, actor: ActorAddress) -> Option<NodeId> {
        self.route_view.read().ok()?.get(&actor).copied()
    }

    pub(crate) fn drain_membership_transitions(&self) -> Vec<ObservedMembershipTransition> {
        self.membership_transitions.lock().drain(..).collect()
    }

    pub(crate) fn membership_transition(
        &self,
        transition: &ObservedMembershipTransition,
    ) -> TransportMembershipTransition {
        TransportMembershipTransition {
            peer: format!("{:?}", transition.peer),
            from: transition
                .from
                .map(|state| format!("{:?}", state))
                .unwrap_or_default(),
            to: format!("{:?}", transition.to),
            reason: transition.reason.to_owned(),
        }
    }
}

struct MembershipFanout {
    registry: ActorAddress,
    metadata: ActorAddress,
    directory: ActorAddress,
    mirror: Arc<Mutex<MemberList>>,
    transitions: Arc<ObservationMutex<VecDeque<ObservedMembershipTransition>>>,
    watchers: MembershipWatchers,
}

impl ActorInterface for MembershipFanout {
    type Incoming = ObservedMembershipTransition;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, transition: Self::Incoming) {
        let change = MembershipChanged {
            node_id: transition.peer,
            state: transition.to,
            incarnation: transition.incarnation,
        };
        self.mirror
            .lock()
            .expect("membership mirror poisoned")
            .apply(change.node_id, change.state, change.incarnation);
        {
            let mut transitions = self.transitions.lock();
            if transitions.len() == 256 {
                transitions.pop_front();
            }
            transitions.push_back(transition);
        }
        let _ = ctx.send(self.registry, RegistryIn::Membership(change.clone()));
        let _ = ctx.send(self.metadata, MetadataIn::Membership(change.clone()));
        let _ = ctx.send(self.directory, DirectoryIn::Membership(change));
        let mut callbacks = Vec::new();
        self.watchers.lock().retain(|watcher| {
            if let Some(callback) = watcher.upgrade() {
                callbacks.push(callback);
                true
            } else {
                false
            }
        });
        for callback in callbacks {
            callback();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_namespace::DATA_DIRECTORY_SERVICE;
    use swactor_engine::{Engine, SteppingBackend};

    fn node(id: NodeId) -> (Engine, SteppingBackend, DistributionRuntimeStack) {
        let (parts, runtime, codec, router) = DistributionRuntimeStack::build_runtime(|_| {}, None);
        let backend = SteppingBackend::new();
        let engine = Engine::new(parts, backend.clone()).unwrap();
        let stack = DistributionRuntimeStack::new_from_runtime(
            runtime,
            codec,
            router,
            id,
            DistributedNodeConfig::default(),
            engine.handle(),
        );
        (engine, backend, stack)
    }

    fn step(backend: &SteppingBackend) {
        for _ in 0..4 {
            backend.step();
        }
    }

    #[test]
    fn recovered_control_binding_survives_higher_clock_stale_gossip() {
        use crate::orchestration::manual_control::CONTROL_REGISTRY_NAME;
        use distribution::messages::RegistryGossip;
        use distribution::registry::RegistryEntry;
        use distribution::registry_actor::NameResolved;

        let owner = NodeId([1; 32]);
        let current_actor = ActorAddress([2; 32]);
        let old_actor = ActorAddress([3; 32]);
        let (_engine, backend, stack) = node(owner);
        let _publication = RegistryServicePublication::watch_registry(
            &stack,
            CONTROL_REGISTRY_NAME,
            current_actor,
            2,
            Vec::new(),
        )
        .unwrap();
        step(&backend);
        stack
            .runtime
            .send_to(
                stack.actors.registry,
                RegistryIn::Gossip(RegistryGossip {
                    entries: vec![RegistryEntry {
                        name: CONTROL_REGISTRY_NAME.to_owned(),
                        actor_addr: old_actor,
                        node_id: owner,
                        timestamp: 10_000,
                        generation: 1,
                        tombstone: false,
                    }],
                    delivery: None,
                }),
            )
            .unwrap();
        step(&backend);
        let resolved = stack.runtime.new_inbox::<NameResolved>().unwrap();
        stack
            .runtime
            .send_to(
                stack.actors.registry,
                RegistryIn::ResolveName {
                    name: CONTROL_REGISTRY_NAME.to_owned(),
                    reply: *resolved.addr(),
                },
            )
            .unwrap();
        step(&backend);
        assert_eq!(
            resolved
                .try_recv()
                .expect("resolved control binding")
                .binding,
            Some((current_actor, owner)),
            "cached pre-restart gossip must not restore the dead control actor"
        );
    }

    #[test]
    fn recovery_acknowledgements_retire_only_exact_current_peer() {
        use distribution::registry::{ClusterRegistry, RegistryConfig, RegistryEntry};

        let owner = NodeId([1; 32]);
        let first = NodeId([2; 32]);
        let second = NodeId([3; 32]);
        let (_engine, backend, stack) = node(owner);
        let outbound = stack.runtime.new_inbox::<RegistryIn>().unwrap();
        let entry = RegistryEntry {
            name: DATA_DIRECTORY_SERVICE.to_owned(),
            actor_addr: ActorAddress([4; 32]),
            node_id: owner,
            timestamp: 100,
            generation: 2,
            tombstone: false,
        };
        let mut registry = ClusterRegistry::new(RegistryConfig::default());
        registry.merge(entry.clone());
        let publisher = stack
            .runtime
            .spawn(RegistryServicePublisher {
                registry: *outbound.addr(),
                view: Arc::new(std::sync::RwLock::new(registry.snapshot())),
                name: DATA_DIRECTORY_SERVICE,
                actor: entry.actor_addr,
                timestamp: entry.timestamp,
                rebind: vec![first, second],
            })
            .unwrap();
        let observe = || {
            stack
                .runtime
                .send_to(
                    publisher,
                    RegistryIn::RegisterNameAt {
                        name: DATA_DIRECTORY_SERVICE.to_owned(),
                        actor_addr: entry.actor_addr,
                        timestamp: entry.timestamp,
                    },
                )
                .unwrap();
            step(&backend);
            outbound.try_recv()
        };
        let acknowledge = |entry: RegistryEntry, peer| {
            stack
                .runtime
                .send_to(publisher, RegistryIn::NameAcknowledged { entry, peer })
                .unwrap();
        };
        let mut stale = entry.clone();
        stale.generation -= 1;
        acknowledge(stale, first);
        let mut stale = entry.clone();
        stale.actor_addr = ActorAddress([5; 32]);
        acknowledge(stale, first);
        let mut stale = entry.clone();
        stale.timestamp -= 1;
        acknowledge(stale, first);
        let mut stale = entry.clone();
        stale.node_id = second;
        acknowledge(stale, first);
        let mut stale = entry.clone();
        stale.name = "other-service".to_owned();
        acknowledge(stale, first);
        let mut stale = entry.clone();
        stale.tombstone = true;
        acknowledge(stale, first);
        assert!(matches!(observe(),
            Some(RegistryIn::DisseminateNameTo { peers, .. }) if peers == vec![first, second]
        ));

        acknowledge(entry.clone(), first);
        acknowledge(entry.clone(), first);
        acknowledge(entry.clone(), NodeId([9; 32]));
        assert!(matches!(observe(),
            Some(RegistryIn::DisseminateNameTo { peers, .. }) if peers == vec![second]
        ));
        acknowledge(entry.clone(), second);
        assert!(
            observe().is_none(),
            "all exact peer ACKs retire directed recovery"
        );
    }

    #[test]
    fn missing_recovery_peer_remains_pending_until_acknowledged() {
        use distribution::registry::{ClusterRegistry, RegistryConfig};

        let owner = NodeId([1; 32]);
        let peer = NodeId([2; 32]);
        let (_engine, backend, stack) = node(owner);
        let outbound = stack.runtime.new_inbox::<RegistryIn>().unwrap();
        let directory = ActorAddress([4; 32]);
        let mut registry = ClusterRegistry::new(RegistryConfig::default());
        registry.register_at(DATA_DIRECTORY_SERVICE.to_owned(), directory, owner, 100, 1);
        let publisher = stack
            .runtime
            .spawn(RegistryServicePublisher {
                registry: *outbound.addr(),
                view: Arc::new(std::sync::RwLock::new(registry.snapshot())),
                name: DATA_DIRECTORY_SERVICE,
                actor: directory,
                timestamp: 100,
                rebind: vec![peer],
            })
            .unwrap();
        for _ in 0..3 {
            stack
                .runtime
                .send_to(
                    publisher,
                    RegistryIn::RegisterNameAt {
                        name: DATA_DIRECTORY_SERVICE.to_owned(),
                        actor_addr: directory,
                        timestamp: 100,
                    },
                )
                .unwrap();
            step(&backend);
            assert!(matches!(outbound.try_recv(),
                Some(RegistryIn::DisseminateNameTo { peers, .. }) if peers == vec![peer]
            ));
        }
        step(&backend);
        assert!(
            outbound.try_recv().is_none(),
            "no observations means no retry work"
        );
    }
}
