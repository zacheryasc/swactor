use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use distribution::peer_record::PeerRecord;
use distribution::peer_record_actor::{
    PeerMap, PeerMapNotify, PeerMapResign, PeerMapView, PeerRecordActor, PeerRecordIn,
};

use distribution::directory_actor::{DirectoryActor, DirectoryIn};
use distribution::membership_actor::{ObservedMembershipTransition, TransportMembershipActor};
use distribution::messages::actor_codec_registry;
use distribution::node::DistributedNodeConfig;
use distribution::node_metadata_actor::{MetadataActor, MetadataIn};
use distribution::registry_actor::{RegistryActor, RegistryIn};
use distribution::swim::actor::{MembershipChanged, MembershipVersions};
use distribution::transport_bridge::{
    Outbox, OutboxPeerDirectory, OutboxRouteBinder, RelayMirror, RouteView, RouteViewTransport,
};
use distribution::types::{MemberState, NodeId};
use iroh_driver::{ActorBridgeConfig, IrohDriver};
use swactor::actor::{ActorAddress, ActorInterface, Ctx};
use swactor::runtime::{Runtime, RuntimeConfig, RuntimeParts};
use swactor_transport::{CodecRegistry, CodecRemoteSink, TransportRouter};
use tokio::sync::watch;

pub type Membership = watch::Receiver<HashMap<NodeId, MemberState>>;

pub struct PeerMapConfig {
    pub self_record: PeerRecord,
    pub records: Vec<PeerRecord>,
    pub notify: PeerMapNotify,
    pub resign: PeerMapResign,
    pub view: PeerMapView,
}

pub(crate) fn runtime_config() -> RuntimeConfig {
    // These are initial reservations, not admission limits. The node starts
    // with a handful of actors; bursts still use the runtime's overflow queues.
    RuntimeConfig {
        max_actors: 64,
        channel_buffer_size: 64,
        ..RuntimeConfig::default()
    }
}

pub fn runtime_parts_with(
    config: RuntimeConfig,
) -> (RuntimeParts, Arc<CodecRegistry>, Arc<TransportRouter>) {
    let parts = RuntimeParts::new(config);
    let codec = Arc::new(actor_codec_registry());
    let router = Arc::new(TransportRouter::new());
    parts
        .runtime()
        .set_remote_sink(Arc::new(CodecRemoteSink::new(
            codec.clone(),
            router.clone(),
        )));
    (parts, codec, router)
}

pub fn install(
    driver: &mut IrohDriver,
    runtime: Runtime,
    codec: Arc<CodecRegistry>,
    router: Arc<TransportRouter>,
    name: String,
    peer_map: PeerMapConfig,
) -> Result<(Membership, PeerMap), swactor::Error> {
    let node_id = driver.node_id();
    let config = DistributedNodeConfig::default();
    let outbox: Outbox = Arc::new(Default::default());
    let relay_mirror: RelayMirror = Arc::new(RwLock::new(HashMap::new()));
    let route_view: RouteView = Arc::new(RwLock::new(HashMap::new()));
    let peers = Arc::new(OutboxPeerDirectory::new(router.clone(), outbox.clone()));
    let registry = runtime.spawn(
        RegistryActor::new(node_id, config.registry, peers.clone()).with_event_dissemination(),
    )?;
    let metadata = runtime.spawn(
        MetadataActor::new(
            node_id,
            config.metadata_lambda,
            peers.clone(),
            relay_mirror.clone(),
        )
        .with_event_dissemination(),
    )?;
    let binder = Arc::new(OutboxRouteBinder::new(
        router,
        Arc::new(RouteViewTransport::new(route_view.clone(), outbox.clone())),
    ));
    let directory = runtime.spawn(
        DirectoryActor::new(node_id, peers.clone(), route_view.clone(), binder)
            .with_event_dissemination(),
    )?;
    let peer_view = peer_map.view.clone();
    let peer_records = runtime.spawn(PeerRecordActor::new(
        node_id,
        peer_map.self_record,
        peer_map.records,
        peer_view.clone(),
        peer_map.notify,
        peer_map.resign,
        peers.clone(),
    ))?;
    let (membership_tx, membership) = watch::channel(HashMap::new());
    let observer = runtime.spawn(MembershipFanout {
        registry,
        metadata,
        directory,
        peer_records,
        membership: membership_tx,
        versions: MembershipVersions::default(),
    })?;
    let swim = runtime.spawn(TransportMembershipActor::new(node_id, peers, observer))?;
    let mut routes = HashMap::new();
    for tag in [
        "swactor_dist::JoinRequest",
        "swactor_dist::JoinResponse",
        "swactor_dist::MembershipGossip",
    ] {
        routes.insert(tag.to_owned(), swim);
    }
    routes.insert("swactor_dist::RegistryGossip".to_owned(), registry);
    routes.insert("swactor_dist::MetadataGossip".to_owned(), metadata);
    routes.insert("swactor_dist::PeerRecordGossip".to_owned(), peer_records);
    for tag in [
        "swactor_dist::DirectoryGossip",
        "swactor_dist::DirectoryRouteOffer",
        "swactor_dist::DirectoryRouteAck",
    ] {
        routes.insert(tag.to_owned(), directory);
    }
    driver.enable_actor_bridge(ActorBridgeConfig {
        runtime: runtime.clone(),
        codec,
        routes,
        swim,
        relay_mirror,
        route_view,
        outbox,
    });
    runtime.send_to(metadata, MetadataIn::SetNodeName { name })?;
    runtime.send_to(
        metadata,
        MetadataIn::SetRelayUrl {
            url: driver.relay_url().map(str::to_owned),
        },
    )?;
    driver.install_actor_bridge();
    Ok((membership, PeerMap::new(peer_view)))
}

struct MembershipFanout {
    registry: ActorAddress,
    metadata: ActorAddress,
    directory: ActorAddress,
    peer_records: ActorAddress,
    membership: watch::Sender<HashMap<NodeId, MemberState>>,
    versions: MembershipVersions,
}

impl ActorInterface for MembershipFanout {
    type Incoming = ObservedMembershipTransition;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx<'_>, transition: Self::Incoming) {
        let change = MembershipChanged {
            node_id: transition.peer,
            state: transition.to,
            incarnation: transition.incarnation,
        };
        if !self.versions.accept(&change) {
            return;
        }
        self.membership.send_modify(|members| {
            members.insert(transition.peer, transition.to);
        });
        let _ = ctx.send(self.registry, RegistryIn::Membership(change.clone()));
        let _ = ctx.send(self.metadata, MetadataIn::Membership(change.clone()));
        let _ = ctx.send(self.directory, DirectoryIn::Membership(change.clone()));
        let _ = ctx.send(self.peer_records, PeerRecordIn::Membership(change));
    }
}
