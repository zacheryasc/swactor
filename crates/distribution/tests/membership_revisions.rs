use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use distribution::crypto::{Keypair, KeypairExt};
use distribution::directory_actor::{DirectoryActor, DirectoryIn};
use distribution::messages::{MetadataGossip, RegistryGossip};
use distribution::node_metadata::NodeMetadataEntry;
use distribution::node_metadata_actor::{MetadataActor, MetadataIn};
use distribution::registry::{RegistryConfig, RegistryEntry};
use distribution::registry_actor::{RegistryActor, RegistryIn, RegistryView};
use distribution::swim::actor::{MembershipChanged, MembershipVersions, SharedPeerDirectory};
use distribution::transport_bridge::{RelayMirror, RouteBinder, RouteView};
use distribution::types::{MemberState, NodeId};
use parking_lot::Mutex;
use swactor::actor::ActorAddress;
use swactor::runtime::{Runtime, RuntimeConfig, RuntimeParts};
use swactor::std::StdExtension;
use swactor_engine::{Engine, SteppingBackend};

#[derive(Default)]
struct BoundRoutes(Mutex<HashSet<ActorAddress>>);

impl RouteBinder for BoundRoutes {
    fn ensure_routable(&self, actor: ActorAddress) {
        self.0.lock().insert(actor);
    }

    fn remove_route(&self, actor: &ActorAddress) {
        self.0.lock().remove(actor);
    }
}

struct Consumers {
    rt: Runtime,
    _engine: Engine,
    backend: SteppingBackend,
    directory: ActorAddress,
    registry: ActorAddress,
    metadata: ActorAddress,
    peer: NodeId,
    actor: ActorAddress,
    routes: RouteView,
    bound: Arc<BoundRoutes>,
    relays: RelayMirror,
    names: RegistryView,
}

impl Consumers {
    fn new() -> Self {
        let parts = RuntimeParts::new(RuntimeConfig::default())
            .with_extension(Arc::new(StdExtension::new()));
        let rt = parts.runtime().clone();
        let backend = SteppingBackend::new();
        let engine = Engine::new(parts, backend.clone()).unwrap();
        let peers = Arc::new(SharedPeerDirectory::new());
        let local = NodeId([1; 32]);
        let key = Keypair::from_bytes(&[2; 32]);
        let peer = key.node_id();
        let actor = ActorAddress([3; 32]);
        let routes: RouteView = Arc::new(RwLock::new(HashMap::new()));
        let bound = Arc::new(BoundRoutes::default());
        let relays: RelayMirror = Arc::new(RwLock::new(HashMap::new()));
        let names: RegistryView = Arc::new(RwLock::new(Default::default()));
        let directory = rt
            .spawn(
                DirectoryActor::new(local, peers.clone(), routes.clone(), bound.clone())
                    .with_event_dissemination(),
            )
            .unwrap();
        let registry = rt
            .spawn(
                RegistryActor::new(local, RegistryConfig::default(), peers.clone())
                    .with_event_dissemination()
                    .with_view(names.clone()),
            )
            .unwrap();
        let metadata = rt
            .spawn(MetadataActor::new(local, 3, peers, relays.clone()).with_event_dissemination())
            .unwrap();
        rt.send_to(
            directory,
            DirectoryIn::Register(key.sign_directory_entry(actor, 1)),
        )
        .unwrap();
        rt.send_to(
            registry,
            RegistryIn::Gossip(RegistryGossip {
                entries: vec![RegistryEntry {
                    name: "peer-shell".into(),
                    actor_addr: actor,
                    node_id: peer,
                    timestamp: 1,
                    generation: 1,
                    tombstone: false,
                }],
                delivery: None,
            }),
        )
        .unwrap();
        rt.send_to(
            metadata,
            MetadataIn::Gossip(MetadataGossip {
                entries: vec![NodeMetadataEntry {
                    node_id: peer,
                    relay_url: Some("https://relay.invalid".into()),
                    node_name: Some("peer".into()),
                    generation: 1,
                }],
            }),
        )
        .unwrap();
        backend.step();
        Self {
            rt,
            _engine: engine,
            backend,
            directory,
            registry,
            metadata,
            peer,
            actor,
            routes,
            bound,
            relays,
            names,
        }
    }

    fn membership(&self, incarnation: u64, state: MemberState) {
        let change = MembershipChanged {
            node_id: self.peer,
            state,
            incarnation,
        };
        self.rt
            .send_to(self.directory, DirectoryIn::Membership(change.clone()))
            .unwrap();
        self.rt
            .send_to(self.registry, RegistryIn::Membership(change.clone()))
            .unwrap();
        self.rt
            .send_to(self.metadata, MetadataIn::Membership(change))
            .unwrap();
        self.backend.step();
    }

    fn assert_reachable(&self, reachable: bool) {
        assert_eq!(
            self.routes.read().unwrap().contains_key(&self.actor),
            reachable
        );
        assert_eq!(self.bound.0.lock().contains(&self.actor), reachable);
        assert_eq!(
            self.relays.read().unwrap().contains_key(&self.peer),
            reachable
        );
    }
}

#[test]
fn every_observer_permutation_and_duplicate_leaves_terminal_routes_removed() {
    for a in 0..4 {
        for b in 0..4 {
            for c in 0..4 {
                for d in 0..4 {
                    let order = [a, b, c, d];
                    if (0..4).any(|i| order[..i].contains(&order[i])) {
                        continue;
                    }
                    let consumers = Consumers::new();
                    let mut versions = MembershipVersions::default();
                    let mut latest = None;
                    for index in order {
                        let incarnation = 1 + index / 2;
                        let state = if index % 2 == 0 {
                            MemberState::Alive
                        } else {
                            MemberState::Dead
                        };
                        let change = MembershipChanged {
                            node_id: consumers.peer,
                            state,
                            incarnation,
                        };
                        for _ in 0..2 {
                            let should_accept =
                                latest.is_none_or(|current| (incarnation, state) > current);
                            assert_eq!(versions.accept(&change), should_accept);
                            if should_accept {
                                latest = Some((incarnation, state));
                            }
                            consumers.membership(incarnation, state);
                            consumers.assert_reachable(latest.unwrap().1 == MemberState::Alive);
                        }
                    }
                    consumers.assert_reachable(false);
                    assert_eq!(consumers.names.read().unwrap().tombstones, 1);
                }
            }
        }
    }
}

#[test]
fn delayed_old_disconnect_cannot_remove_replacement_routes_or_names() {
    let consumers = Consumers::new();
    consumers.membership(2, MemberState::Alive);
    for _ in 0..2 {
        consumers.membership(1, MemberState::Dead);
        consumers.membership(1, MemberState::Alive);
        consumers.membership(2, MemberState::Alive);
        consumers.assert_reachable(true);
        assert_eq!(consumers.names.read().unwrap().tombstones, 0);
    }
    consumers.membership(2, MemberState::Dead);
    consumers.membership(2, MemberState::Alive);
    consumers.assert_reachable(false);
    assert_eq!(consumers.names.read().unwrap().tombstones, 1);
    consumers.membership(3, MemberState::Alive);
    consumers.membership(2, MemberState::Dead);
    consumers.assert_reachable(true);
    // Membership alone must not resurrect a tombstoned service registration.
    assert_eq!(consumers.names.read().unwrap().tombstones, 1);
}
