//! iroh-based P2P network transport bridge for the actorized distribution
//! protocol (the SWIM / registry / metadata / directory actors).
//!
//! Uses iroh's QUIC-based peer-to-peer transport with built-in TLS, NAT
//! hole-punching, and relay server fallback.
//!
//! The driver receives explicit [`TaskSpawner`] and [`EngineHandle`]
//! capabilities from the engine owning the node's Tokio substrate. Accepts,
//! reads, dials, writes, retries, and teardown use the task capability; the driver
//! stores no raw Tokio handle and performs no ambient-runtime detection
//! (ENGINE_SPEC.md §7). Construct with
//! [`IrohDriver::with_engine`].

use parking_lot::Mutex;
use std::any::Any;
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
#[cfg(feature = "data-plane")]
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use iroh::endpoint::Connection;
use iroh::{Endpoint, EndpointAddr, PublicKey, RelayMode, SecretKey};
use swactor_engine::{Capabilities, EngineHandle, TaskSpawner};
use tokio::sync::mpsc as tokio_mpsc;

use crate::transport_observation::{ConnectionRegistration, TransportObserver};
use distribution::crypto::{Keypair, KeypairExt};
use distribution::directory_actor::DirectoryIn;
use distribution::messages::*;
use distribution::node::DistributedNodeConfig;
use distribution::peer_auth::PeerAllowList;
use distribution::registry_actor::RegistryIn;
use distribution::snapshot::DistributionNodeSnapshot;
use distribution::swim::actor::SwimIn;
use distribution::transport_bridge::{OutFrame, Outbox, RelayMirror, RouteView, peer_addr};
use distribution::types::NodeId;

#[cfg(feature = "data-plane")]
use crate::edge_transport::spawn_edge_send_pump as spawn_edge_sender_task;
#[cfg(feature = "data-plane")]
use crate::edge_transport::{EDGE_ALPN, EdgeSendHandle, EdgeSendRequest, spawn_edge_recv_pump};
#[cfg(feature = "data-plane")]
use crate::stream_transport::{IrohStreamTransport, STREAM_ALPN};
use crate::telemetry_transport::{
    TELEMETRY_ALPN, TelemetryQuicHeader, TelemetryQuicRead, read_events_from_stream,
    spawn_subscription_writer,
};
#[cfg(feature = "data-plane")]
use data_plane::edge_wire::WireEvent;
use swactor::actor::ActorAddress;
use swactor::runtime::Runtime;
use swactor_transport::CodecRegistry;

/// ALPN protocol identifier for SWIM messages over iroh.
const ALPN: &[u8] = b"swactor/swim/1";

// ─── Config ─────────────────────────────────────────────────────────────────

/// Configuration for the iroh-based driver.
pub struct IrohDriverConfig {
    /// Secret key for the iroh endpoint.
    /// If `None`, a fresh key is generated (node gets a random identity).
    pub secret_key: Option<SecretKey>,
    /// Relay server configuration.
    /// Defaults to `RelayMode::Default` (n0 production relays).
    pub relay_mode: RelayMode,
    /// Fixed UDP port for the endpoint's IPv4 bind. A restart that must be
    /// rediscovered by peers binds the same port; `None` asks the OS for one.
    pub bind_port: Option<u16>,
    /// Protocol-layer configuration.
    pub node: DistributedNodeConfig,
    /// Optional peer allow-list. If provided, only allowed peers can connect.
    pub peer_auth: Option<Arc<Mutex<PeerAllowList>>>,
    /// Additional ALPNs to register beyond SWIM. Opaque to the driver.
    pub additional_alpns: Vec<Vec<u8>>,
}
const PENDING_ACTOR_FRAME_LIMIT: usize = 1_024;

// Bound peer silence independently of path retries. In noq 1.4, the first send
// on each replacement path can reset the connection idle timer without a reply.
// Receive-frame counters include authenticated QUIC keepalives/ACKs, so quiet
// or backpressured application streams are not considered failed.
const PEER_RECEIVE_TIMEOUT: Duration = Duration::from_secs(30);
const PEER_RECEIVE_CHECK: Duration = Duration::from_secs(5);

struct ConnectionLiveness {
    tasks: TaskSpawner,
    clock: EngineHandle,
}

impl std::fmt::Debug for ConnectionLiveness {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionLiveness").finish_non_exhaustive()
    }
}

impl iroh::endpoint::EndpointHooks for ConnectionLiveness {
    async fn after_handshake(
        &self,
        connection: &Connection,
    ) -> iroh::endpoint::AfterHandshakeOutcome {
        let mut received = connection.stats().frame_rx;
        let connection = connection.weak_handle();
        let clock = self.clock.clone();
        let mut last_received = clock.now().to_instant();
        let closed = connection.closed();
        self.tasks.spawn(async move {
            tokio::pin!(closed);
            let mut check = clock.interval(PEER_RECEIVE_CHECK);
            loop {
                tokio::select! {
                    _ = &mut closed => break,
                    _ = &mut check => {
                        // Never retain a strong connection across an await:
                        // this observer must preserve ordinary close-on-drop.
                        let Some(connection) = connection.upgrade() else { break };
                        let current = connection.stats().frame_rx;
                        let now = clock.now().to_instant();
                        if current != received {
                            received = current;
                            last_received = now;
                        } else if now.duration_since(last_received) >= PEER_RECEIVE_TIMEOUT {
                            connection.close(0u32.into(), b"peer receive timeout");
                            break;
                        }
                    }
                }
            }
        });
        iroh::endpoint::AfterHandshakeOutcome::Accept
    }
}

// ─── Pending join result ────────────────────────────────────────────────────

/// Result of a background join attempt, collected during `recv()`.
struct JoinResult {
    node_id: NodeId,
    conn: Connection,
    /// Explicit `join` already sent the handshake on this connection.
    join_sent: bool,
}

#[derive(Clone)]
struct CachedConnection {
    generation: u64,
    /// Registration follows cached clones and is removed with the final owner.
    _observation: Arc<ConnectionRegistration>,
    /// Full anti-entropy is owed once this connection proves it carries cluster
    /// traffic. Exec-child actor connections never send SWIM and need no maps.
    needs_sync: bool,
    /// Admission survives duplicate-connection replacement until a real close.
    cluster_member: bool,
    /// An explicit or transport-initiated handshake is already queued/sent.
    join_sent: bool,
    conn: Connection,
    /// Feeds this connection's sequential frame writer. One uni stream carries
    /// every frame to the peer. This orders wire bytes only: actor delivery and
    /// execution remain unordered, so protocols must carry their own revisions.
    writer: tokio_mpsc::UnboundedSender<OutFrame>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FailedConnection {
    node_id: NodeId,
    generation: u64,
}

// ─── LAN IP Discovery ──────────────────────────────────────────────────────

/// How a peer is currently reachable, derived from iroh's `RemoteInfo`.
/// Strings on the wire (serde) rather than newtypes — iroh's own vocabulary
/// evolves and we want the format to be forgiving.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ConnType {
    Direct,
    Relay,
    Mixed,
    None,
}

/// Classify a peer's active connection type from its iroh `RemoteInfo`:
/// `Direct` (an active IP path), `Relay` (active relay path), `Mixed` (both),
/// or `None` (known peer but no active path).
pub fn conn_type_of(info: &iroh::endpoint::RemoteInfo) -> ConnType {
    let mut active_direct = false;
    let mut active_relay = false;
    for addr_info in info.addrs() {
        let is_active = matches!(
            addr_info.usage(),
            iroh::endpoint::TransportAddrUsage::Active
        );
        match addr_info.addr() {
            iroh::TransportAddr::Ip(_) => {
                if is_active {
                    active_direct = true;
                }
            }
            iroh::TransportAddr::Relay(_) => {
                if is_active {
                    active_relay = true;
                }
            }
            _ => {}
        }
    }
    match (active_direct, active_relay) {
        (true, true) => ConnType::Mixed,
        (true, false) => ConnType::Direct,
        (false, true) => ConnType::Relay,
        // We've heard of the peer but no addr is in active use.
        (false, false) => ConnType::None,
    }
}

/// Discover all non-loopback LAN IP addresses on this host.
///
/// Uses UDP socket tricks to multiple broadcast destinations to find
/// addresses across different subnets. Also parses `/proc/net/if_inet6`
/// for IPv6 addresses on Linux.
pub fn discover_lan_ips() -> Vec<IpAddr> {
    let mut ips = Vec::new();
    let mut seen = std::collections::HashSet::new();

    // UDP socket trick: connect to a broadcast-ish address, read local_addr
    let targets: &[&str] = &["10.255.255.255:1", "192.168.255.255:1", "172.31.255.255:1"];
    for target in targets {
        if let Ok(sock) = std::net::UdpSocket::bind("0.0.0.0:0")
            && sock.connect(target).is_ok()
            && let Ok(local) = sock.local_addr()
        {
            let ip = local.ip();
            if !ip.is_loopback() && !ip.is_unspecified() && seen.insert(ip) {
                ips.push(ip);
            }
        }
    }

    // Parse /proc/net/if_inet6 for IPv6 addresses (Linux only)
    if let Ok(contents) = std::fs::read_to_string("/proc/net/if_inet6") {
        for line in contents.lines() {
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() >= 6 {
                let hex = parts[0];
                if hex.len() == 32 {
                    let mut bytes = [0u8; 16];
                    let mut valid = true;
                    for i in 0..16 {
                        match u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16) {
                            Ok(b) => bytes[i] = b,
                            Err(_) => {
                                valid = false;
                                break;
                            }
                        }
                    }
                    if valid {
                        let ip = IpAddr::V6(std::net::Ipv6Addr::from(bytes));
                        if !ip.is_loopback() && !ip.is_unspecified() {
                            // Skip link-local (fe80::)
                            if let IpAddr::V6(v6) = ip
                                && (v6.segments()[0] & 0xffc0) == 0xfe80
                            {
                                continue;
                            }
                            if seen.insert(ip) {
                                ips.push(ip);
                            }
                        }
                    }
                }
            }
        }
    }

    ips
}

// ─── Join Status ───────────────────────────────────────────────────────────

/// Phase of a join attempt.
#[derive(Debug, Clone)]
pub enum JoinPhase {
    Connecting { attempt: u32, max_attempts: u32 },
    Sending { attempt: u32, max_attempts: u32 },
    Sent,
    Failed { error: String },
}

/// Real-time status of a join attempt to a specific peer.
#[derive(Debug, Clone)]
pub struct JoinStatus {
    pub phase: JoinPhase,
    pub has_relay: bool,
    pub has_direct: bool,
    pub direct_addr_count: usize,
    pub updated_at: Instant,
}

// ─── Driver ─────────────────────────────────────────────────────────────────

/// Actor-safe logical telemetry publisher requests. The external command
/// owner retains task authority; subscription/catalog semantics remain in
/// the telemetry crate.
#[derive(Clone)]
pub struct TelemetryPublishHandle {
    requests: tokio_mpsc::UnboundedSender<TelemetryPublishRequest>,
}

struct TelemetryPublishRequest {
    peer: EndpointAddr,
    header: TelemetryQuicHeader,
    subscription: telemetry::TelemetrySubscription,
}

impl TelemetryPublishHandle {
    pub fn publish_subscription(
        &self,
        peer: EndpointAddr,
        header: TelemetryQuicHeader,
        subscription: telemetry::TelemetrySubscription,
    ) {
        let _ = self.requests.send(TelemetryPublishRequest {
            peer,
            header,
            subscription,
        });
    }
}

/// Mutable connection state consolidated under a single lock: the cached
/// connections, the generation counter for generation-aware eviction, and
/// the per-peer relay and direct addresses learned from join seeds. Held inside an
/// `Arc<Mutex<ConnCache>>` shared between the driver and the engine-hosted
/// adapter pump so both can progress connections without `&mut self`.
struct ConnCache {
    connections: HashMap<NodeId, CachedConnection>,
    /// Authenticated cluster identities outlive any one cached connection.
    /// Actor-only contextual children never enter this set.
    known_cluster_peers: HashSet<NodeId>,
    next_generation: u64,
    peer_relay_urls: HashMap<NodeId, iroh::RelayUrl>,
    peer_direct_addrs: HashMap<NodeId, Vec<SocketAddr>>,
}

#[cfg(feature = "data-plane")]
/// Actor-safe request port for application-owned data-plane edge streams.
/// Only the external edge command owner retains task authority.
#[derive(Clone)]
pub struct EdgeConnector {
    requests: tokio_mpsc::UnboundedSender<EdgeSendRequest>,
}

#[cfg(feature = "data-plane")]
impl EdgeConnector {
    pub fn connect(
        &self,
        peer: EndpointAddr,
        edge_id: u64,
        timeout: Duration,
    ) -> Result<EdgeSendHandle, String> {
        let (handle, ready) = self.request(peer, edge_id)?;
        ready
            .recv_timeout(timeout)
            .map_err(|error| format!("edge {edge_id} sender startup: {error}"))??;
        Ok(handle)
    }

    fn request(
        &self,
        peer: EndpointAddr,
        edge_id: u64,
    ) -> Result<
        (
            EdgeSendHandle,
            std::sync::mpsc::Receiver<Result<(), String>>,
        ),
        String,
    > {
        let (handle, request, ready) = EdgeSendRequest::new(peer, edge_id);
        self.requests
            .send(request)
            .map_err(|_| format!("edge {edge_id} execution owner stopped"))?;
        Ok((handle, ready))
    }
}

#[cfg(feature = "data-plane")]
/// Actor-safe edge transport port: typed requests and inbound byte observations.
#[derive(Clone)]
pub struct IrohEdgePort {
    connector: EdgeConnector,
    events: Arc<Mutex<Vec<WireEvent>>>,
}

/// Cloneable capability for signing local actor-location claims.
#[derive(Clone)]
pub struct ActorRegistrar {
    keypair: Keypair,
}

impl ActorRegistrar {
    pub fn register_actor(
        &self,
        actor_addr: ActorAddress,
        generation: u64,
    ) -> distribution::types::DirectoryEntry {
        self.keypair.sign_directory_entry(actor_addr, generation)
    }

    pub fn node_id_bytes(&self) -> [u8; 32] {
        self.keypair.node_id().0
    }
}
type OtherAcceptedConnections = Arc<Mutex<Vec<(NodeId, Vec<u8>, Connection)>>>;
type AcceptedConnections = Arc<Mutex<Vec<(NodeId, Connection, Option<SocketAddr>)>>>;
type IncomingActorFrames = Arc<Mutex<Vec<(ActorAddress, String, Vec<u8>, NodeId, u64)>>>;
pub struct ActorBridgeConfig {
    pub runtime: Runtime,
    pub codec: Arc<CodecRegistry>,
    pub routes: HashMap<String, ActorAddress>,
    pub swim: ActorAddress,
    pub relay_mirror: RelayMirror,
    pub route_view: RouteView,
    pub outbox: Outbox,
}

/// Actor-safe connection requests. Only previously authenticated cluster peers
/// rejoin membership; actor-only children stay excluded. The dialer owns tasks.
#[derive(Clone)]
pub struct PeerConnector {
    requests: tokio_mpsc::UnboundedSender<EndpointAddr>,
}

impl PeerConnector {
    pub fn connect(&self, peer: EndpointAddr) {
        let _ = self.requests.send(peer);
    }
}

struct PeerDialer {
    endpoint: Endpoint,
    tasks: TaskSpawner,
    engine: EngineHandle,
    conns: Arc<Mutex<ConnCache>>,
    pending_joins: Arc<Mutex<Vec<JoinResult>>>,
    dialing: Arc<Mutex<HashSet<NodeId>>>,
    wake: Arc<tokio::sync::Notify>,
    changes: tokio::sync::watch::Sender<u64>,
    bridge: Option<Arc<ActorBridge>>,
}

impl PeerDialer {
    /// Establish a connection to `peer` in the background. Addresses already
    /// advertised for its node id are retained and used for later redials.
    pub fn connect(&self, peer: EndpointAddr) {
        let node_id = NodeId(*peer.id.as_bytes());
        let addr = self.cache_peer_address(&peer);
        if self
            .conns
            .lock()
            .connections
            .get(&node_id)
            .is_some_and(|cached| cached.conn.close_reason().is_none())
            || self
                .pending_joins
                .lock()
                .iter()
                .any(|pending| pending.node_id == node_id)
            || !self.dialing.lock().insert(node_id)
        {
            return;
        }
        let guard = DialGuard {
            node_id,
            dialing: Arc::clone(&self.dialing),
        };
        let wake = Arc::clone(&self.wake);
        let changes = self.changes.subscribe();
        let endpoint = self.endpoint.clone();
        let pending = Arc::clone(&self.pending_joins);
        let engine = self.engine.clone();
        let bridge = self.bridge.clone();
        self.tasks.spawn(async move {
            let _guard = guard;
            run_until_closed(changes, async {
                let mut delay = Duration::from_secs(2);
                let max_delay = Duration::from_secs(30);
                for attempt in 1..=5_u32 {
                    if attempt > 1 {
                        engine.timer(delay).await;
                        delay = (delay * 2).min(max_delay);
                    }
                    if let Ok(Ok(conn)) = engine
                        .timeout(
                            Duration::from_secs(10),
                            endpoint.connect(addr.clone(), ALPN),
                        )
                        .await
                    {
                        pending.lock().push(JoinResult {
                            node_id,
                            conn,
                            join_sent: false,
                        });
                        wake.notify_one();
                        return;
                    }
                }
                if let Some(bridge) = bridge {
                    bridge.dial_failed(node_id);
                }
            })
            .await;
        });
    }

    fn cache_peer_address(&self, seed_addr: &EndpointAddr) -> EndpointAddr {
        let seed_node_id = NodeId(*seed_addr.id.as_bytes());
        let advertised_direct = seed_addr.ip_addrs().copied().collect::<Vec<_>>();
        let (cached_direct, cached_relay) = {
            let mut cache = self.conns.lock();
            if !advertised_direct.is_empty() {
                cache
                    .peer_direct_addrs
                    .insert(seed_node_id, advertised_direct.clone());
            }
            if let Some(relay) = seed_addr.relay_urls().next() {
                cache.peer_relay_urls.insert(seed_node_id, relay.clone());
            }
            (
                cache
                    .peer_direct_addrs
                    .get(&seed_node_id)
                    .cloned()
                    .unwrap_or_default(),
                cache.peer_relay_urls.get(&seed_node_id).cloned(),
            )
        };
        let mut enriched = seed_addr.clone();
        if advertised_direct.is_empty() {
            for address in cached_direct {
                enriched = enriched.with_ip_addr(address);
            }
        }
        if seed_addr.relay_urls().next().is_none()
            && let Some(relay) = cached_relay
        {
            enriched = enriched.with_relay_url(relay);
        }
        enriched
    }
}

struct DialGuard {
    node_id: NodeId,
    dialing: Arc<Mutex<HashSet<NodeId>>>,
}

impl Drop for DialGuard {
    fn drop(&mut self) {
        self.dialing.lock().remove(&self.node_id);
    }
}

pub(crate) async fn run_until_closed<T>(
    mut changes: tokio::sync::watch::Receiver<u64>,
    operation: impl Future<Output = T>,
) -> Option<T> {
    tokio::pin!(operation);
    loop {
        if *changes.borrow_and_update() == 0 {
            return None;
        }
        tokio::select! {
            result = &mut operation => return Some(result),
            changed = changes.changed() => {
                if changed.is_err() {
                    return None;
                }
            }
        }
    }
}

/// Owns one connection-cache subscription. Dropping or cancelling the handle
/// interrupts its wait; driver shutdown also ends the subscription.
#[derive(Debug)]
#[must_use = "retain the watch for as long as connection observations are needed"]
pub struct ConnectionWatch {
    cancellation: tokio::sync::watch::Sender<bool>,
}

impl ConnectionWatch {
    pub fn cancel(&self) {
        self.cancellation.send_replace(true);
    }
}

impl Drop for ConnectionWatch {
    fn drop(&mut self) {
        self.cancel();
    }
}

/// Cloneable observation capability without ownership of the driver lifecycle.
#[derive(Clone)]
pub struct ConnectionObserver {
    requests: tokio_mpsc::UnboundedSender<ConnectionWatchRequest>,
    conns: Arc<Mutex<ConnCache>>,
    changes: tokio::sync::watch::Sender<u64>,
}

struct ConnectionWatchRequest {
    changed: Arc<dyn Fn() + Send + Sync>,
    changes: tokio::sync::watch::Receiver<u64>,
    cancelled: tokio::sync::watch::Receiver<bool>,
}

impl ConnectionWatchRequest {
    fn start(self, tasks: &TaskSpawner) {
        let Self {
            changed,
            mut changes,
            mut cancelled,
        } = self;
        tasks.spawn(async move {
            loop {
                if *cancelled.borrow() || *changes.borrow_and_update() == 0 {
                    break;
                }
                changed();
                tokio::select! {
                    biased;
                    _ = cancelled.changed() => break,
                    result = changes.changed() => {
                        if result.is_err() {
                            break;
                        }
                    }
                }
            }
        });
    }
}

impl ConnectionObserver {
    /// Identify the live connection, including replacement without a visible
    /// disconnect. Unrelated peers do not change this observation.
    pub fn generation(&self, node_id: &NodeId) -> Option<u64> {
        self.conns
            .lock()
            .connections
            .get(node_id)
            .filter(|cached| cached.conn.close_reason().is_none())
            .map(|cached| cached.generation)
    }

    /// Subscribe before the initial observation, then wake on cache changes.
    /// Callbacks only enqueue observations; the actor rechecks its own state.
    pub fn watch_connections(&self, changed: Arc<dyn Fn() + Send + Sync>) -> ConnectionWatch {
        let changes = self.changes.subscribe();
        let (cancellation, cancelled) = tokio::sync::watch::channel(false);
        let _ = self.requests.send(ConnectionWatchRequest {
            changed,
            changes,
            cancelled,
        });
        ConnectionWatch { cancellation }
    }
}

/// iroh P2P network transport bridge.
///
/// Bridges the actorized distribution protocol (running on a swactor runtime)
/// to iroh's async QUIC transport. Runs on caller-supplied [`TaskSpawner`] and
/// [`EngineHandle`] capabilities from the engine owning the node's substrate.
/// All accepts, reads, dials, writes, retries, and adapter progression
/// (actor-bridge, telemetry, edge) use the task capability; the engine handle
/// provides time and substrate capabilities. [`Self::install_actor_bridge`]
/// owns engine-hosted adapter progression; the driver stores
/// no raw Tokio handle. Endpoint construction and [`Self::shutdown`] are hosted
/// as engine tasks, never requiring the caller to enter or possess the raw
/// substrate runtime; the async loop uses [`Self::close`] for teardown.
pub struct IrohDriver {
    /// This node's signing identity (reconstructed from the iroh endpoint
    /// secret). Signs `DirectoryEntry` claims for locally-spawned actors
    /// ([`Self::register_actor`]) and is the source of [`Self::node_id`].
    keypair: Keypair,
    endpoint: Endpoint,
    /// Explicit authority for engine-hosted I/O and supporting tasks.
    tasks: TaskSpawner,
    /// Engine clocks, timers, and substrate capabilities (ENGINE_SPEC.md §7).
    engine: EngineHandle,
    #[cfg(feature = "data-plane")]
    stream_transport: Arc<IrohStreamTransport>,
    conns: Arc<Mutex<ConnCache>>,
    transport_observer: TransportObserver,
    peer_auth: Option<Arc<Mutex<PeerAllowList>>>,
    /// Collects connections from background join tasks.
    pending_joins: Arc<Mutex<Vec<JoinResult>>>,
    /// Peers with a background dial in flight. A cache-miss send checks this
    /// so it starts at most one dial per peer instead of blocking the SWIM
    /// pump on a synchronous 30s dial (fatal to failure detection: a probe to
    /// a dead peer would otherwise freeze the whole node for the dial budget).
    dialing: Arc<Mutex<HashSet<NodeId>>>,
    /// Connections accepted by the background accept loop (SWIM ALPN).
    accepted_conns: AcceptedConnections,
    /// Connections accepted on non-SWIM ALPNs before driver-owned adapters claim them.
    other_accepted_conns: OtherAcceptedConnections,
    /// Completed telemetry QUIC reads from driver-owned TELEMETRY_ALPN adapters.
    telemetry_reads: Arc<Mutex<Vec<TelemetryQuicRead>>>,
    #[cfg(feature = "data-plane")]
    /// Logical edge events emitted by driver-owned EDGE_ALPN byte pumps.
    edge_events: Arc<Mutex<Vec<WireEvent>>>,
    /// When set, TELEMETRY_ALPN connections are NOT claimed by the
    /// driver-owned telemetry ingress; the application drains them via
    /// [`Self::drain_accepted_for_alpn`] (e.g. to serve pulls itself).
    retain_telemetry_conns: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(feature = "data-plane")]
    next_edge_stream_group: Arc<AtomicU64>,
    /// Frames read by per-connection reader tasks, drained by the engine-hosted
    /// adapter task ([`Self::install_actor_bridge`]). This decouples network
    /// reads from the state machine. Each entry is `(dest, type_tag, payload,
    /// from)` — `dest` is the destination actor address carried on the wire
    /// (`DIRECTORY.md` §5).
    incoming: IncomingActorFrames,
    /// Connections whose fire-and-forget send failed; evicted (and re-dialed)
    /// on the next `recv()`. Populated by the spawned send tasks.
    evict: Arc<Mutex<Vec<FailedConnection>>>,
    /// Real-time join status for each peer being joined.
    join_statuses: Arc<Mutex<HashMap<NodeId, JoinStatus>>>,
    /// Relay URL configured or exposed by the bound endpoint, if any.
    relay_url: Option<iroh::RelayUrl>,
    /// Actor-bridge wiring, installed via [`Self::enable_actor_bridge`]. When
    /// present, the engine-hosted adapter pump decodes inbound frames into actor
    /// messages and writes actor-produced outbound frames drained from the shared
    /// outbox. Installed in production; `None` only in harnesses that route
    /// frames by hand.
    actor_bridge: Option<Arc<ActorBridge>>,
    wake: Arc<tokio::sync::Notify>,
    changes: tokio::sync::watch::Sender<u64>,
    #[cfg(feature = "data-plane")]
    edge_activity: tokio::sync::watch::Sender<()>,
    ingress_activity: tokio::sync::watch::Sender<()>,
}

/// State the driver needs to shuttle frames between iroh and the swactor runtime
/// once the protocol runs as actors (see [`IrohDriver::enable_actor_bridge`]).
struct ActorBridge {
    /// The swactor runtime handle, for `deliver_raw` of decoded inbound + `SendFailed`.
    rt: Runtime,
    /// Actor codec: wire `type_tag` → the actor `Incoming` variant and back.
    codec: Arc<CodecRegistry>,
    /// `type_tag` → the local actor mailbox that owns it (ingress routing table).
    routes: HashMap<String, ActorAddress>,
    /// The SwimActor's address, for delivering `SendFailed{to}` on a write failure.
    swim_addr: ActorAddress,
    /// This node's own peer-mailbox address (`peer_addr(self)`). A frame whose wire
    /// `dest` equals this was gossip addressed to the node (route it by tag);
    /// anything else is a §5 application message addressed to a specific actor.
    self_peer_addr: ActorAddress,
    /// Per-peer relay URLs published by the `MetadataActor`, read on the dial path
    /// (the egress can't block to `ask` the actor).
    relay_mirror: RelayMirror,
    /// The directory's converged actor→host view, published by the `DirectoryActor`.
    /// Read for the `directory_route_count` snapshot field (observability only).
    route_view: RouteView,
    /// The actors' shared outbound queue; drained by the engine-hosted pump.
    outbox: Outbox,
    /// Frames retained only for the current bounded connection attempt.
    pending_outbound: Mutex<VecDeque<OutFrame>>,
}

impl ActorBridge {
    fn peer_connected(&self, peer: NodeId) {
        // A new authenticated transport may be the same node after a restart.
        // SWIM can still consider it Alive, so membership-triggered gossip and
        // fire-and-forget resyncs sent before the connection cannot restore its
        // lost maps. Exchange both names and signed application routes now:
        // discovering a fresh actor is insufficient without its reply routes.
        if let Some(&directory) = self.routes.get("swactor_dist::DirectoryGossip") {
            let _ = self.rt.send_to(directory, DirectoryIn::SyncTo { peer });
        }
        if let Some(&registry) = self.routes.get("swactor_dist::RegistryGossip") {
            let _ = self.rt.send_to(registry, RegistryIn::SyncTo { peer });
        }
        if let Some(&metadata) = self.routes.get("swactor_dist::MetadataGossip") {
            let _ = self.rt.send_to(
                metadata,
                distribution::node_metadata_actor::MetadataIn::SyncTo { peer },
            );
        }
    }

    fn peer_disconnected(&self, peer: NodeId, generation: u64) {
        let _ = self.rt.send_to(
            self.swim_addr,
            SwimIn::TransportDisconnected { peer, generation },
        );
    }

    fn peer_failed(&self, peer: NodeId) {
        let _ = self
            .rt
            .send_to(self.swim_addr, SwimIn::SendFailed { to: peer });
    }

    fn dial_failed(&self, peer: NodeId) {
        // Fresh actor requests remain in `outbox`; only frames already waiting
        // on this exhausted attempt are discarded. Otherwise the next pump
        // wake would turn the same failed frame into an unbounded dial loop.
        self.pending_outbound
            .lock()
            .retain(|frame| frame.to != peer);
        self.peer_failed(peer);
    }

    fn peer_closed(&self, peer: NodeId, generation: u64, cluster_member: bool) {
        if cluster_member {
            self.peer_disconnected(peer, generation);
        } else {
            // Release a pending first admission, without admitting actor-only
            // children or starting a new dial from this failure observation.
            self.peer_failed(peer);
        }
    }
}

impl IrohDriver {
    /// Create a new iroh driver running on a caller-supplied swactor engine.
    ///
    /// The driver schedules all background work — accept loop, reads, dials,
    /// writes, retries — through `tasks`. Both capabilities must come from the
    /// same engine; its task, timer, and native I/O support is validated before
    /// any endpoint or background work is created (ENGINE_SPEC.md).
    ///
    /// Endpoint construction runs as an engine-hosted task; this constructor
    /// blocks on a synchronous channel until the endpoint is bound (or fails),
    /// so callers need not enter or possess the raw substrate runtime
    /// (ENGINE_SPEC.md).
    pub fn with_engine(
        tasks: TaskSpawner,
        engine: EngineHandle,
        config: IrohDriverConfig,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Self::build(tasks, engine, config)
    }

    /// Shared constructor body.
    ///
    /// `relay_mode` is passed directly to the endpoint. Custom relays remain
    /// supported as endpoint configuration; this driver no longer starts relay
    /// servers itself.
    fn build(
        tasks: TaskSpawner,
        engine: EngineHandle,
        config: IrohDriverConfig,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        // Validate engine capabilities before allocating any resources. The
        // driver needs task scheduling (spawn), the native I/O reactor (QUIC),
        // and timers (retry/backoff/timeout inside engine-hosted work). An
        // engine that cannot provide these is rejected before the endpoint
        // binds or background work starts (ENGINE_SPEC.md).
        engine.require(Capabilities {
            tasks: true,
            timers: true,
            io: true,
            ..Capabilities::TASKS_ONLY
        })?;

        let effective_relay_mode = config.relay_mode;
        let configured_relay_url = match &effective_relay_mode {
            RelayMode::Custom(relay_map) => relay_map.urls::<Vec<_>>().into_iter().next(),
            _ => None,
        };

        // Bind the endpoint inside an engine-hosted task. The result is
        // delivered through a synchronous channel so this constructor blocks
        // only on a std recv — never on a tokio block_on and never requiring
        // the caller to enter the raw substrate runtime.
        let additional_alpns = config.additional_alpns;
        let secret_key = config.secret_key;
        let (endpoint_tx, endpoint_rx) = std::sync::mpsc::channel::<Result<Endpoint, String>>();
        let liveness = ConnectionLiveness {
            tasks: tasks.clone(),
            clock: engine.clone(),
        };
        tasks.spawn(async move {
            let mut all_alpns = vec![ALPN.to_vec()];
            #[cfg(feature = "data-plane")]
            all_alpns.push(STREAM_ALPN.to_vec());
            all_alpns.extend(additional_alpns);
            // Public endpoints publish and resolve signed addresses through n0.
            // Explicit relay configurations stay isolated from public discovery.
            let mut builder = match &effective_relay_mode {
                RelayMode::Default => Endpoint::builder(iroh::endpoint::presets::N0),
                _ => Endpoint::builder(iroh::endpoint::presets::Minimal),
            }
            .hooks(liveness);
            // Android exposes system DNS only through JNI, which a Termux or
            // standalone executable does not have. iroh's default resolver
            // catches the missing-context panic and falls back, but the panic
            // hook still prints a fatal-looking message. Skip the system
            // lookup and use the resolver's public fallback servers directly.
            #[cfg(target_os = "android")]
            {
                builder = builder.dns_resolver(
                    iroh::dns::DnsResolver::builder()
                        .with_fallback_mode(iroh::dns::FallbackMode::Eager)
                        .build(),
                );
            }
            if let Some(port) = config.bind_port {
                builder = match builder.bind_addr((Ipv4Addr::UNSPECIFIED, port)) {
                    Ok(builder) => builder,
                    Err(error) => {
                        let _ = endpoint_tx.send(Err(error.to_string()));
                        return;
                    }
                };
            }
            builder = builder.relay_mode(effective_relay_mode).alpns(all_alpns);

            if let Some(key) = secret_key {
                builder = builder.secret_key(key);
            }

            let result = builder.bind().await;
            let _ = endpoint_tx.send(result.map_err(|e| e.to_string()));
        });
        let endpoint = endpoint_rx
            .recv()
            .map_err(|e| -> Box<dyn std::error::Error> {
                format!("engine endpoint-bind task dropped: {e}").into()
            })?
            .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
        #[cfg(feature = "data-plane")]
        let stream_transport = Arc::new(IrohStreamTransport::new(
            tasks.clone(),
            engine.clone(),
            endpoint.clone(),
        ));
        let relay_url = endpoint
            .addr()
            .relay_urls()
            .next()
            .cloned()
            .or(configured_relay_url);

        // The driver's signing identity matches the iroh endpoint: both use
        // ed25519-dalek, so we reconstruct our Keypair from iroh's secret key.
        // (`config.node` carries the per-protocol configs the node binary already
        // unpacked to build the actors; the transport-only driver doesn't use it.)
        let iroh_secret = endpoint.secret_key().to_bytes();
        let keypair = Keypair::from_bytes(&iroh_secret);

        let accepted_conns: AcceptedConnections = Arc::new(Mutex::new(Vec::new()));
        let other_accepted_conns: OtherAcceptedConnections = Arc::new(Mutex::new(Vec::new()));
        let telemetry_reads: Arc<Mutex<Vec<TelemetryQuicRead>>> = Arc::new(Mutex::new(Vec::new()));
        #[cfg(feature = "data-plane")]
        let edge_events: Arc<Mutex<Vec<WireEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let wake = Arc::new(tokio::sync::Notify::new());
        let (changes, _) = tokio::sync::watch::channel(1);
        #[cfg(feature = "data-plane")]
        let (edge_activity, _) = tokio::sync::watch::channel(());
        let (ingress_activity, _) = tokio::sync::watch::channel(());
        {
            let ep = endpoint.clone();
            let peer_auth = config.peer_auth.clone();
            let swim_buf = Arc::clone(&accepted_conns);
            let other_buf = Arc::clone(&other_accepted_conns);
            #[cfg(feature = "data-plane")]
            let accepted_streams = Arc::clone(&stream_transport);
            let wake = Arc::clone(&wake);
            let ingress_activity = ingress_activity.clone();
            let changes = changes.subscribe();
            tasks.spawn(async move {
                run_until_closed(changes, async {
                    while let Some(incoming) = ep.accept().await {
                        let remote = match incoming.remote_addr() {
                            iroh::endpoint::IncomingAddr::Ip(addr) => Some(addr),
                            _ => None,
                        };
                        if let Ok(conn) = incoming.await {
                            let remote_id = conn.remote_id();
                            let node_id = NodeId(*remote_id.as_bytes());
                            // Peer auth check
                            let allowed = match &peer_auth {
                                None => true,
                                Some(auth) => auth.lock().is_allowed(&node_id),
                            };
                            if !allowed {
                                conn.close(0u32.into(), b"unauthorized");
                                continue;
                            }
                            // Route by negotiated ALPN.
                            let negotiated_alpn = conn.alpn().to_vec();
                            if negotiated_alpn == ALPN {
                                swim_buf.lock().push((node_id, conn, remote));
                            } else {
                                #[cfg(feature = "data-plane")]
                                if negotiated_alpn == STREAM_ALPN {
                                    accepted_streams.accept_connection(conn);
                                    wake.notify_one();
                                    continue;
                                }
                                other_buf.lock().push((node_id, negotiated_alpn, conn));
                                ingress_activity.send_replace(());
                            }
                            wake.notify_one();
                        }
                    }
                })
                .await;
            });
        }

        Ok(Self {
            keypair,
            endpoint,
            tasks,
            engine,
            #[cfg(feature = "data-plane")]
            stream_transport,
            conns: Arc::new(Mutex::new(ConnCache {
                connections: HashMap::new(),
                known_cluster_peers: HashSet::new(),
                next_generation: 1,
                peer_relay_urls: HashMap::new(),
                peer_direct_addrs: HashMap::new(),
            })),
            transport_observer: TransportObserver::default(),
            peer_auth: config.peer_auth,
            pending_joins: Arc::new(Mutex::new(Vec::new())),
            dialing: Arc::new(Mutex::new(HashSet::new())),
            accepted_conns,
            #[cfg(feature = "data-plane")]
            edge_events,
            retain_telemetry_conns: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            other_accepted_conns,
            telemetry_reads,
            #[cfg(feature = "data-plane")]
            next_edge_stream_group: Arc::new(AtomicU64::new(1)),
            incoming: Arc::new(Mutex::new(Vec::new())),
            evict: Arc::new(Mutex::new(Vec::new())),
            join_statuses: Arc::new(Mutex::new(HashMap::new())),
            relay_url,
            actor_bridge: None,
            wake,
            changes,
            #[cfg(feature = "data-plane")]
            edge_activity,
            ingress_activity,
        })
    }

    /// Clone the iroh endpoint for creating outbound connections.
    pub fn endpoint(&self) -> Endpoint {
        self.endpoint.clone()
    }

    pub fn peer_connector(&self) -> PeerConnector {
        let dialer = PeerDialer {
            endpoint: self.endpoint.clone(),
            tasks: self.tasks.clone(),
            engine: self.engine.clone(),
            conns: Arc::clone(&self.conns),
            pending_joins: Arc::clone(&self.pending_joins),
            dialing: Arc::clone(&self.dialing),
            wake: Arc::clone(&self.wake),
            changes: self.changes.clone(),
            bridge: self.actor_bridge.clone(),
        };
        let (requests, mut receiver) = tokio_mpsc::unbounded_channel();
        let changes = self.changes.subscribe();
        self.tasks.spawn(async move {
            run_until_closed(changes, async {
                while let Some(peer) = receiver.recv().await {
                    dialer.connect(peer);
                }
            })
            .await;
        });
        PeerConnector { requests }
    }

    #[cfg(feature = "data-plane")]
    pub fn stream_transport(&self) -> Arc<IrohStreamTransport> {
        Arc::clone(&self.stream_transport)
    }

    /// Drain accepted connections whose negotiated ALPN exactly matches `alpn`.
    pub fn drain_accepted_for_alpn(&self, alpn: &[u8]) -> Vec<(NodeId, Connection)> {
        let mut pending = self.other_accepted_conns.lock();
        let mut keep = Vec::new();
        let mut drained = Vec::new();
        for (node, negotiated, conn) in pending.drain(..) {
            if negotiated == alpn {
                drained.push((node, conn));
            } else {
                keep.push((node, negotiated, conn));
            }
        }
        *pending = keep;
        drained
    }

    /// Drain non-SWIM, non-telemetry connections kept for legacy stream users.
    pub fn drain_other_connections(&self) -> Vec<(NodeId, Connection)> {
        let mut pending = self.other_accepted_conns.lock();
        let mut keep = Vec::new();
        let mut drained = Vec::new();
        for (node, negotiated, conn) in pending.drain(..) {
            if negotiated == TELEMETRY_ALPN {
                keep.push((node, negotiated, conn));
            } else {
                drained.push((node, conn));
            }
        }
        *pending = keep;
        drained
    }

    /// Drain decoded telemetry QUIC reads emitted by driver-owned adapter tasks.
    pub fn drain_telemetry_reads(&self) -> Vec<TelemetryQuicRead> {
        self.telemetry_reads.lock().drain(..).collect()
    }

    /// Actor-safe observation queue; it carries no endpoint or task authority.
    pub fn telemetry_reads_handle(&self) -> Arc<Mutex<Vec<TelemetryQuicRead>>> {
        Arc::clone(&self.telemetry_reads)
    }

    /// Subscribe before draining accepted ALPN connections or telemetry reads.
    /// Notifications coalesce; the corresponding queues remain authoritative.
    pub fn ingress_changed(&self) -> tokio::sync::watch::Receiver<()> {
        self.ingress_activity.subscribe()
    }

    /// Start a driver-owned telemetry subscription writer task.
    pub fn publish_telemetry_subscription(
        &self,
        peer: EndpointAddr,
        header: TelemetryQuicHeader,
        subscription: telemetry::TelemetrySubscription,
    ) {
        spawn_subscription_writer(
            &self.tasks,
            self.endpoint.clone(),
            peer,
            header,
            subscription,
        );
    }

    /// Return an actor-safe logical telemetry publisher request port.
    pub fn telemetry_publish_handle(&self) -> TelemetryPublishHandle {
        let (requests, mut receiver) = tokio_mpsc::unbounded_channel::<TelemetryPublishRequest>();
        let tasks = self.tasks.clone();
        let endpoint = self.endpoint.clone();
        let changes = self.changes.subscribe();
        self.tasks.spawn(async move {
            run_until_closed(changes, async {
                while let Some(request) = receiver.recv().await {
                    spawn_subscription_writer(
                        &tasks,
                        endpoint.clone(),
                        request.peer,
                        request.header,
                        request.subscription,
                    );
                }
            })
            .await;
        });
        TelemetryPublishHandle { requests }
    }

    #[cfg(feature = "data-plane")]
    /// Drain logical edge transport events emitted by driver-owned byte pumps.
    pub fn drain_edge_events(&self) -> Vec<WireEvent> {
        self.edge_events.lock().drain(..).collect()
    }

    #[cfg(feature = "data-plane")]
    /// Clone of the shared edge-event queue, so callers outside the driver
    /// (e.g. a job worker) can drain `EDGE_ALPN` byte events from their own
    /// thread/task without going through `&self`.
    pub fn edge_events_handle(&self) -> Arc<Mutex<Vec<WireEvent>>> {
        Arc::clone(&self.edge_events)
    }

    #[cfg(feature = "data-plane")]
    pub fn edge_events_changed(&self) -> tokio::sync::watch::Receiver<()> {
        self.edge_activity.subscribe()
    }

    #[cfg(feature = "data-plane")]
    pub fn edge_connector(&self) -> EdgeConnector {
        let (requests, mut receiver) = tokio_mpsc::unbounded_channel();
        let tasks = self.tasks.clone();
        let engine = self.engine.clone();
        let endpoint = self.endpoint.clone();
        let events = Arc::clone(&self.edge_events);
        let activity = self.edge_activity.clone();
        let changes = self.changes.subscribe();
        self.tasks.spawn(async move {
            run_until_closed(changes.clone(), async {
                while let Some(request) = receiver.recv().await {
                    spawn_edge_sender_task(
                        &tasks,
                        engine.clone(),
                        endpoint.clone(),
                        request,
                        Arc::clone(&events),
                        activity.clone(),
                        changes.clone(),
                    );
                }
            })
            .await;
        });
        EdgeConnector { requests }
    }

    #[cfg(feature = "data-plane")]
    /// Obtain edge commands and observations without retaining task authority.
    pub fn edge_port(&self) -> IrohEdgePort {
        IrohEdgePort {
            connector: self.edge_connector(),
            events: Arc::clone(&self.edge_events),
        }
    }

    #[cfg(feature = "data-plane")]
    /// Start a driver-owned EDGE_ALPN send pump and return its logical byte input handle.
    pub fn spawn_edge_send_pump(
        &self,
        peer: EndpointAddr,
        edge_id: u64,
    ) -> Result<EdgeSendHandle, String> {
        let (handle, ready) = self.edge_connector().request(peer, edge_id)?;
        ready
            .recv()
            .map_err(|error| format!("edge {edge_id} sender startup channel closed: {error}"))??;
        Ok(handle)
    }

    #[cfg(feature = "data-plane")]
    /// Start an EDGE_ALPN send pump with a bounded connection handshake.
    pub fn spawn_edge_send_pump_timeout(
        &self,
        peer: EndpointAddr,
        edge_id: u64,
        timeout: std::time::Duration,
    ) -> Result<EdgeSendHandle, String> {
        self.edge_connector().connect(peer, edge_id, timeout)
    }

    /// The node's identity.
    pub fn node_id(&self) -> NodeId {
        self.keypair.node_id()
    }

    /// The endpoint's current relay/direct advertised address.
    ///
    /// Starts from Iroh's live endpoint address, which includes the current
    /// home relay when one is available, then merges normalized direct socket
    /// addresses. For sockets bound to `0.0.0.0`, emits one address per
    /// discovered LAN IP so that peers on the same network can connect
    /// directly. IPv6 unspecified is mapped to localhost.
    pub fn endpoint_addr(&self) -> EndpointAddr {
        let mut addr = self.endpoint.addr();
        if addr.relay_urls().next().is_none()
            && let Some(relay) = self.relay_url.clone()
        {
            addr = addr.with_relay_url(relay);
        }
        for sa in self.direct_addresses() {
            addr = addr.with_ip_addr(sa);
        }
        addr
    }

    /// Returns a cheap source of the endpoint's current advertised address.
    ///
    /// The Iroh endpoint is read on every call so long-running provider setup
    /// cannot freeze an obsolete home relay into a later bootstrap attempt.
    pub fn endpoint_addr_supplier(&self) -> Arc<dyn Fn() -> EndpointAddr + Send + Sync> {
        let endpoint = self.endpoint.clone();
        let configured_relay = self.relay_url.clone();
        let direct_addresses = self.direct_addresses();
        Arc::new(move || {
            let mut addr = endpoint.addr();
            if addr.relay_urls().next().is_none()
                && let Some(relay) = configured_relay.clone()
            {
                addr = addr.with_relay_url(relay);
            }
            for direct in &direct_addresses {
                addr = addr.with_ip_addr(*direct);
            }
            addr
        })
    }

    /// Compute direct socket addresses from bound sockets + LAN discovery.
    ///
    /// For sockets bound to `0.0.0.0`, emits one `SocketAddr` per discovered
    /// LAN IP using the bound port. Specific-IP binds are kept as-is.
    pub fn direct_addresses(&self) -> Vec<SocketAddr> {
        let lan_ips = discover_lan_ips();
        let mut addrs = Vec::new();
        for sock in self.endpoint.bound_sockets() {
            match sock.ip() {
                IpAddr::V4(ip) if ip.is_unspecified() => {
                    // Emit one address per discovered LAN IP
                    for lip in &lan_ips {
                        if lip.is_ipv4() {
                            addrs.push(SocketAddr::new(*lip, sock.port()));
                        }
                    }
                    // Also include localhost for same-host connectivity
                    addrs.push(SocketAddr::new(
                        IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
                        sock.port(),
                    ));
                }
                IpAddr::V6(ip) if ip.is_unspecified() => {
                    addrs.push(SocketAddr::new(
                        IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
                        sock.port(),
                    ));
                }
                _ => {
                    addrs.push(sock);
                }
            }
        }
        addrs
    }

    /// Sign a host claim for a locally-spawned actor, to hand to the
    /// `DirectoryActor` (`DirectoryIn::Register`) so peers learn this node hosts
    /// it. The driver holds the same ed25519 identity as the iroh endpoint, so
    /// the signed [`DirectoryEntry`](distribution::types::DirectoryEntry) verifies
    /// against this node's `NodeId`.
    pub fn register_actor(
        &self,
        actor_addr: ActorAddress,
        generation: u64,
    ) -> distribution::types::DirectoryEntry {
        self.keypair.sign_directory_entry(actor_addr, generation)
    }

    pub fn actor_registrar(&self) -> ActorRegistrar {
        ActorRegistrar {
            keypair: self.keypair.clone(),
        }
    }

    /// Capture the driver-owned slice of the node's observable state: identity,
    /// listen address, and the directory route-view extent. The core node no
    /// longer polls this (its telemetry flows over the telemetry), so this is
    /// kept as a convenience over [`listen_addr`](Self::listen_addr) and
    /// [`directory_route_count`](Self::directory_route_count).
    pub fn snapshot(&self) -> DistributionNodeSnapshot {
        let mut snap = DistributionNodeSnapshot::empty(self.node_id());
        snap.listen_addr = Some(self.listen_addr());
        snap.directory_route_count = self.directory_route_count();
        snap
    }

    /// This node's listen / endpoint address. `endpoint.id()` is synchronous, so
    /// no runtime bridge is needed.
    pub fn listen_addr(&self) -> String {
        format!("{}", self.endpoint.id())
    }

    /// The number of actor→host routes this node currently knows — the converged
    /// directory `RouteView` extent. The view lives in the `DirectoryActor`; the
    /// driver holds a read-mirror of it, so report the mirror's length.
    pub fn directory_route_count(&self) -> usize {
        self.actor_bridge
            .as_ref()
            .and_then(|b| b.route_view.read().ok().map(|v| v.len()))
            .unwrap_or(0)
    }

    /// This node's location cache: every directory route whose host is a *remote*
    /// peer — the `(actor, host)` locations the node has learned in order to route
    /// across the network. Read off the same directory `RouteView` mirror as
    /// [`directory_route_count`](Self::directory_route_count), but filtered to
    /// peer-hosted actors: a node never needs to "cache" the location of an actor
    /// it hosts itself, so self-hosted routes are excluded. This is the honest
    /// `dist.state.cache_*` source, distinct from the all-routes count above.
    pub fn location_cache_entries(&self) -> Vec<(ActorAddress, NodeId)> {
        let self_id = self.node_id();
        self.actor_bridge
            .as_ref()
            .and_then(|b| {
                b.route_view.read().ok().map(|view| {
                    let mut entries: Vec<(ActorAddress, NodeId)> = view
                        .iter()
                        .filter(|(_, host)| **host != self_id)
                        .map(|(actor, host)| (*actor, *host))
                        .collect();
                    // Stable order so observers don't reshuffle each tick.
                    entries.sort_by_key(|a| a.0.0);
                    entries
                })
            })
            .unwrap_or_default()
    }

    /// Get a snapshot of all join statuses.
    pub fn join_statuses(&self) -> HashMap<NodeId, JoinStatus> {
        self.join_statuses.lock().clone()
    }
    /// Whether an open iroh connection to `node_id` is currently cached. A
    /// connection lands here from either an outbound join/dial or an inbound
    /// connection accepted from the peer, so this is true once the actor-plane
    /// data path is ready in either direction.
    pub fn has_active_connection(&self, node_id: &NodeId) -> bool {
        self.conns
            .lock()
            .connections
            .get(node_id)
            .is_some_and(|cached| cached.conn.close_reason().is_none())
    }

    /// Close the cached direct connection to `node_id`, if any. Used when a
    /// local ACL change removes admission.
    pub fn close_peer(&self, node_id: &NodeId) -> bool {
        let connection = self
            .conns
            .lock()
            .connections
            .get(node_id)
            .map(|cached| cached.conn.clone());
        match connection {
            Some(connection) => {
                connection.close(iroh::endpoint::VarInt::from_u32(0), b"admission removed");
                true
            }
            None => false,
        }
    }

    /// Subscribe before checking connection state. Values identify cache
    /// revisions, not peer identity; zero means the owner is shutting down.
    pub fn connection_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.changes.subscribe()
    }

    /// Retain connection observation without retaining the driver or its
    /// shutdown obligations.
    pub fn connection_observer(&self) -> ConnectionObserver {
        let (requests, mut receiver) = tokio_mpsc::unbounded_channel::<ConnectionWatchRequest>();
        let tasks = self.tasks.clone();
        let changes = self.changes.subscribe();
        self.tasks.spawn(async move {
            run_until_closed(changes, async {
                while let Some(request) = receiver.recv().await {
                    request.start(&tasks);
                }
            })
            .await;
        });
        ConnectionObserver {
            requests,
            conns: Arc::clone(&self.conns),
            changes: self.changes.clone(),
        }
    }

    /// Observe every registered transport connection without creating tasks or
    /// retaining driver shutdown obligations. Membership is registered by the
    /// driver; applications register and retain guards for their own ALPNs.
    pub fn transport_observer(&self) -> TransportObserver {
        self.transport_observer.clone()
    }

    /// Clear join statuses for the given node IDs (e.g. peers that are now alive).
    pub fn clear_join_statuses(&self, node_ids: &[NodeId]) {
        let mut map = self.join_statuses.lock();
        for id in node_ids {
            map.remove(id);
        }
    }

    /// Clear a single join status entry.
    pub fn clear_join_status(&self, node_id: &NodeId) {
        self.join_statuses.lock().remove(node_id);
    }

    /// Join a cluster by connecting to seed nodes via iroh.
    ///
    /// Each seed is identified by its `EndpointAddr` (public key + optional
    /// direct addresses). Connect+send is spawned as a background task so
    /// that the peer can accept the connection during its `recv()` cycle.
    /// Results are collected in the next `recv()` call.
    pub fn join(&self, seeds: &[EndpointAddr]) {
        for seed_addr in seeds {
            let enriched = self.cache_peer_address(seed_addr);
            self.spawn_join_request(enriched);
        }
    }

    /// Establish an actor connection, restoring membership only for known cluster peers.
    ///
    /// Contextual child processes need only a routable transport to their
    /// host worker: replies ride the same bidirectional connection back.
    /// Sending a `JoinRequest` instead would admit the child as a cluster
    /// member; because membership gossips cluster-wide, every short-lived
    /// child then pollutes each node's alive set, and the extra dying
    /// members consume directory-claim dissemination budget until fresh
    /// claims can miss the peers that need them.
    pub fn connect_peer(&self, peer: EndpointAddr) {
        self.peer_connector().connect(peer);
    }

    /// Fold a peer's advertised direct addresses and relay URL into the
    /// connection cache so later redials keep the complete address, and
    /// return the enriched dial address.
    fn cache_peer_address(&self, seed_addr: &EndpointAddr) -> EndpointAddr {
        // Retain every advertised direct address and relay URL. Re-peer
        // commands may contain only the public key; reconnecting after a
        // cached connection fails must still have a dialable address.
        let seed_node_id = NodeId(*seed_addr.id.as_bytes());
        let advertised_direct = seed_addr.ip_addrs().copied().collect::<Vec<_>>();
        let (cached_direct, cached_relay) = {
            let mut cache = self.conns.lock();
            if !advertised_direct.is_empty() {
                cache
                    .peer_direct_addrs
                    .insert(seed_node_id, advertised_direct.clone());
            }
            if let Some(relay) = seed_addr.relay_urls().next() {
                cache.peer_relay_urls.insert(seed_node_id, relay.clone());
            }
            (
                cache
                    .peer_direct_addrs
                    .get(&seed_node_id)
                    .cloned()
                    .unwrap_or_default(),
                cache.peer_relay_urls.get(&seed_node_id).cloned(),
            )
        };
        let mut enriched = seed_addr.clone();
        if advertised_direct.is_empty() {
            for address in cached_direct {
                enriched = enriched.with_ip_addr(address);
            }
        }
        if seed_addr.relay_urls().next().is_none()
            && let Some(relay) = cached_relay
        {
            enriched = enriched.with_relay_url(relay);
        }
        enriched
    }

    fn spawn_join_request(&self, seed_addr: EndpointAddr) {
        let msg = JoinRequest {
            from: self.node_id(),
        };
        let payload = serde_json::to_vec(&msg).expect("serialize JoinRequest");
        let tag = <JoinRequest as swactor_transport::NetworkMessage>::type_tag();
        let endpoint = self.endpoint.clone();
        let seed_node_id = NodeId(*seed_addr.id.as_bytes());
        let pending = Arc::clone(&self.pending_joins);
        let statuses = Arc::clone(&self.join_statuses);
        let bridge = self.actor_bridge.clone();

        let has_relay = seed_addr.relay_urls().next().is_some();
        let direct_addr_count = seed_addr.ip_addrs().count();
        let has_direct = direct_addr_count > 0;

        let engine = self.engine.clone();
        let changes = self.changes.subscribe();
        let wake = Arc::clone(&self.wake);
        self.tasks.spawn(async move {
            run_until_closed(changes, async {
                let mut delay = Duration::from_secs(2);
                let max_delay = Duration::from_secs(30);
                let max_attempts: u32 = 5;
                let per_attempt_timeout = Duration::from_secs(10);

                for attempt in 1..=max_attempts {
                    if attempt > 1 {
                        engine.timer(delay).await;
                        delay = (delay * 2).min(max_delay);
                    }

                    // Update status: Connecting
                    {
                        let mut map = statuses.lock();
                        map.insert(
                            seed_node_id,
                            JoinStatus {
                                phase: JoinPhase::Connecting {
                                    attempt,
                                    max_attempts,
                                },
                                has_relay,
                                has_direct,
                                direct_addr_count,
                                updated_at: engine.now().to_instant(),
                            },
                        );
                    }

                    let connect_result = engine
                        .timeout(
                            per_attempt_timeout,
                            endpoint.connect(seed_addr.clone(), ALPN),
                        )
                        .await;

                    match connect_result {
                        Ok(Ok(conn)) => {
                            // Update status: Sending
                            {
                                let mut map = statuses.lock();
                                map.insert(
                                    seed_node_id,
                                    JoinStatus {
                                        phase: JoinPhase::Sending {
                                            attempt,
                                            max_attempts,
                                        },
                                        has_relay,
                                        has_direct,
                                        direct_addr_count,
                                        updated_at: engine.now().to_instant(),
                                    },
                                );
                            }

                            let send_result: Result<(), String> = async {
                                let mut send = conn.open_uni().await.map_err(|e| e.to_string())?;
                                // A JoinRequest is gossip to the seed, so its dest
                                // is the seed's peer-mailbox (the receiver routes
                                // it by tag).
                                let dest = peer_addr(seed_node_id);
                                write_message(&mut send, dest, tag.as_bytes(), &payload)
                                    .await
                                    .map_err(|e| e.to_string())?;
                                send.finish().map_err(|e| e.to_string())?;
                                Ok(())
                            }
                            .await;

                            match send_result {
                                Ok(()) => {
                                    // Update status: Sent
                                    {
                                        let mut map = statuses.lock();
                                        map.insert(
                                            seed_node_id,
                                            JoinStatus {
                                                phase: JoinPhase::Sent,
                                                has_relay,
                                                has_direct,
                                                direct_addr_count,
                                                updated_at: engine.now().to_instant(),
                                            },
                                        );
                                    }
                                    pending.lock().push(JoinResult {
                                        node_id: seed_node_id,
                                        conn,
                                        join_sent: true,
                                    });
                                    wake.notify_one();
                                    return;
                                }
                                Err(_) => {
                                    continue;
                                }
                            }
                        }
                        Ok(Err(_)) => {
                            continue;
                        }
                        Err(_) => {
                            continue;
                        }
                    }
                }
                // Update status: Failed
                {
                    let mut map = statuses.lock();
                    map.insert(
                        seed_node_id,
                        JoinStatus {
                            phase: JoinPhase::Failed {
                                error: "all attempts exhausted".into(),
                            },
                            has_relay,
                            has_direct,
                            direct_addr_count,
                            updated_at: engine.now().to_instant(),
                        },
                    );
                }
                if let Some(bridge) = bridge {
                    bridge.dial_failed(seed_node_id);
                }
            })
            .await;
        });
    }
    /// Fire-and-forget a single tagged gossip frame to the peer behind
    /// `addr`.
    ///
    /// The frame format matches the actor-bridge ingress (`write_message`)
    /// with the destination set to the peer's peer-mailbox, so a receiving
    /// bridge routes it by `type_tag` through its `routes` table. This is
    /// lightweight egress for clients that never install the actor bridge —
    /// e.g. a bootstrap node announcing its identity to a supervisor. The
    /// send reuses an open cached or pending connection, connects fresh
    /// otherwise, and retries with backoff; callers that need delivery
    /// guarantees re-send at their
    /// own cadence.
    pub fn send_tagged_gossip(&self, addr: EndpointAddr, tag: &[u8], payload: Vec<u8>) {
        let tag = tag.to_vec();
        let peer = NodeId(*addr.id.as_bytes());
        let endpoint = self.endpoint.clone();
        let engine = self.engine.clone();
        let conns = Arc::clone(&self.conns);
        let pending_joins = Arc::clone(&self.pending_joins);
        let bridge = self.actor_bridge.clone();
        let changes = self.changes.subscribe();
        let wake = Arc::clone(&self.wake);
        self.tasks.spawn(async move {
            run_until_closed(changes.clone(), async {
                let dest = peer_addr(peer);
                let mut delay = Duration::from_millis(250);
                let max_delay = Duration::from_secs(2);
                for _ in 0..4 {
                    // Installation and generation assignment belong exclusively
                    // to the adapter's authoritative connection cache. A tagged
                    // send may reuse a pending dial, but must not replace a
                    // concurrently admitted connection or strand its reader.
                    let reused = {
                        let cache = conns.lock();
                        cache
                            .connections
                            .get(&peer)
                            .filter(|cached| cached.conn.close_reason().is_none())
                            .map(|cached| cached.conn.clone())
                    }
                    .or_else(|| {
                        pending_joins
                            .lock()
                            .iter()
                            .find(|result| {
                                result.node_id == peer && result.conn.close_reason().is_none()
                            })
                            .map(|result| result.conn.clone())
                    });
                    let conn = match reused {
                        Some(conn) => conn,
                        None => {
                            let connect = engine
                                .timeout(
                                    Duration::from_secs(10),
                                    endpoint.connect(addr.clone(), ALPN),
                                )
                                .await;
                            match connect {
                                Ok(Ok(conn)) => {
                                    pending_joins.lock().push(JoinResult {
                                        node_id: peer,
                                        conn: conn.clone(),
                                        join_sent: false,
                                    });
                                    wake.notify_one();
                                    conn
                                }
                                _ => {
                                    engine.timer(delay).await;
                                    delay = (delay * 2).min(max_delay);
                                    continue;
                                }
                            }
                        }
                    };
                    let result: Result<(), Box<dyn std::error::Error + Send + Sync>> = async {
                        let mut send = conn.open_uni().await?;
                        write_message(&mut send, dest, &tag, &payload)
                            .await
                            .map_err(|error| -> Box<dyn std::error::Error + Send + Sync> {
                                error.to_string().into()
                            })?;
                        send.finish()?;
                        Ok(())
                    }
                    .await;
                    if result.is_ok() {
                        return;
                    }
                    // A failed old send cannot evict a replacement connection.
                    let removed = {
                        let mut cache = conns.lock();
                        if cache
                            .connections
                            .get(&peer)
                            .is_some_and(|cached| cached.conn.stable_id() == conn.stable_id())
                        {
                            cache.connections.remove(&peer)
                        } else {
                            None
                        }
                    };
                    if let Some(removed) = removed
                        && let Some(bridge) = &bridge
                    {
                        bridge.peer_closed(peer, removed.generation, removed.cluster_member);
                    }
                    pending_joins
                        .lock()
                        .retain(|result| result.conn.stable_id() != conn.stable_id());
                    engine.timer(delay).await;
                    delay = (delay * 2).min(max_delay);
                }
            })
            .await;
        });
    }
    // ─── Actor bridge: iroh ⇄ swactor runtime ─────────────────────────

    /// Install the actor-bridge wiring so the driver shuttles frames between iroh
    /// and the swactor runtime — the seam by which the protocol actors send and
    /// receive over iroh. Frame progression is driven by the engine-hosted
    /// adapter task ([`Self::install_actor_bridge`]).
    pub fn enable_actor_bridge(&mut self, config: ActorBridgeConfig) {
        let ActorBridgeConfig {
            runtime,
            codec,
            routes,
            swim,
            relay_mirror,
            route_view,
            outbox,
        } = config;
        let wake = Arc::clone(&self.wake);
        outbox.set_wake(Arc::new(move || wake.notify_one()));
        let self_peer_addr = peer_addr(self.node_id());
        self.actor_bridge = Some(Arc::new(ActorBridge {
            rt: runtime,
            codec,
            routes,
            swim_addr: swim,
            self_peer_addr,
            relay_mirror,
            route_view,
            outbox,
            pending_outbound: Mutex::new(VecDeque::new()),
        }));
    }

    /// Wait indefinitely until this endpoint has completed a relay handshake,
    /// then return its live advertised address.
    ///
    /// Callers must only use this when relays are enabled. Iroh intentionally
    /// leaves the future pending forever when no relays are configured.
    pub fn wait_for_relay_endpoint(&self) -> Result<EndpointAddr, String> {
        let ready_endpoint = self.endpoint.clone();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        self.tasks.spawn(async move {
            ready_endpoint.online().await;
            let _ = tx.send(ready_endpoint.addr());
        });
        let endpoint = rx
            .recv()
            .map_err(|error| format!("relay readiness task dropped: {error}"))?;
        if endpoint.relay_urls().next().is_none() {
            return Err("relay became online without an advertised relay URL".to_owned());
        }
        Ok(endpoint)
    }

    /// Relay URL configured or exposed by the bound endpoint, if any.
    pub fn relay_url(&self) -> Option<&str> {
        self.relay_url.as_ref().map(|url| url.as_str())
    }

    /// The endpoint's live or configured home relay URL, if any.
    pub fn home_relay_url(&self) -> Option<iroh::RelayUrl> {
        self.endpoint
            .addr()
            .relay_urls()
            .next()
            .cloned()
            .or_else(|| self.relay_url.clone())
    }

    /// Async teardown for the unified driver loop, which runs on a tokio worker
    /// where `block_on` would panic. Mirrors [`Self::shutdown`] without blocking.
    pub async fn close(&self) {
        self.changes.send_replace(0);
        self.wake.notify_one();
        self.endpoint.close().await;
    }

    /// Shut down the driver by closing the iroh endpoint.
    ///
    /// The close runs as an engine-hosted task; this method blocks on a
    /// synchronous channel until it completes, so it can be called from any
    /// non-async thread without entering or possessing the raw substrate
    /// runtime. The node's driver loop uses [`Self::close`] instead.
    pub fn shutdown(&self) {
        self.changes.send_replace(0);
        self.wake.notify_one();
        let (tx, rx) = std::sync::mpsc::channel();
        let endpoint = self.endpoint.clone();
        self.tasks.spawn(async move {
            endpoint.close().await;
            let _ = tx.send(());
        });
        let _ = rx.recv();
    }

    /// Best-effort graceful shutdown bounded by `timeout`.
    ///
    /// Use only after the application protocol has acknowledged session
    /// closure. This prevents QUIC close-notification retries from delaying
    /// teardown while still giving the peer a chance to acknowledge them.
    pub fn shutdown_bounded(&self, timeout: Duration) {
        self.changes.send_replace(0);
        self.wake.notify_one();
        let (tx, rx) = std::sync::mpsc::channel();
        let endpoint = self.endpoint.clone();
        let engine = self.engine.clone();
        self.tasks.spawn(async move {
            let _ = engine.timeout(timeout, endpoint.close()).await;
            let _ = tx.send(());
        });
        let _ = rx.recv();
    }

    /// Keep TELEMETRY_ALPN connections unclaimed by the driver-owned
    /// telemetry ingress, so the application can drain them with
    /// [`Self::drain_accepted_for_alpn`] and serve pulls itself. Call
    /// before [`Self::install_actor_bridge`].
    pub fn retain_telemetry_connections(&self) {
        self.retain_telemetry_conns
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Install the engine-hosted, wake-driven adapter task for actor ingress
    /// and egress, telemetry ingress, and edge ingress. Queue producers wake
    /// the task after enqueueing; it drains existing work before waiting.
    /// There is no periodic work while idle. The driver shutdown signal
    /// cancels the task and its ingress readers.
    pub fn install_actor_bridge(&self) {
        let pump = AdapterPump {
            tasks: self.tasks.clone(),
            engine: self.engine.clone(),
            endpoint: self.endpoint.clone(),
            conns: Arc::clone(&self.conns),
            transport_observer: self.transport_observer.clone(),
            self_node: self.node_id(),
            incoming: Arc::clone(&self.incoming),
            evict: Arc::clone(&self.evict),
            pending_joins: Arc::clone(&self.pending_joins),
            accepted_conns: Arc::clone(&self.accepted_conns),
            other_accepted_conns: Arc::clone(&self.other_accepted_conns),
            telemetry_reads: Arc::clone(&self.telemetry_reads),
            #[cfg(feature = "data-plane")]
            edge_events: Arc::clone(&self.edge_events),
            retain_telemetry_conns: Arc::clone(&self.retain_telemetry_conns),
            #[cfg(feature = "data-plane")]
            next_edge_stream_group: Arc::clone(&self.next_edge_stream_group),
            dialing: Arc::clone(&self.dialing),
            peer_auth: self.peer_auth.clone(),
            bridge: Arc::clone(self.actor_bridge.as_ref().expect("bridge installed")),
            wake: Arc::clone(&self.wake),
            changes: self.changes.clone(),
            #[cfg(feature = "data-plane")]
            edge_activity: self.edge_activity.clone(),
            ingress_activity: self.ingress_activity.clone(),
        };
        let changes = self.changes.subscribe();
        #[cfg(feature = "data-plane")]
        let mut edge_activity = self.edge_activity.subscribe();
        let mut ingress_activity = self.ingress_activity.subscribe();
        self.tasks.spawn(async move {
            run_until_closed(changes, async {
                loop {
                    pump.run_pump_cycle();
                    // Notify retains a permit when an enqueue races the drain.
                    // Watches are subscribed before the first reconciliation.
                    #[cfg(feature = "data-plane")]
                    tokio::select! {
                        _ = pump.wake.notified() => {},
                        _ = edge_activity.changed() => {},
                        _ = ingress_activity.changed() => {},
                    }
                    #[cfg(not(feature = "data-plane"))]
                    tokio::select! {
                        _ = pump.wake.notified() => {},
                        _ = ingress_activity.changed() => {},
                    }
                }
            })
            .await;
        });
    }
}

// ─── Engine-hosted adapter pump ─────────────────────────────────────────────

/// Cloneable handles for the engine-hosted adapter pump task.
///
/// Held inside the spawned engine task installed by
/// [`IrohDriver::install_actor_bridge`]; each wake-driven cycle folds completed
/// joins/accepts into the connection cache, decodes inbound frames into actor
/// messages, drains the actors' outbound queue onto the wire, and drives the
/// driver-owned telemetry/edge ingress adapters. All shared state is behind
/// `Arc<Mutex<…>>` / `Arc<AtomicU64>`, so the pump needs only `&self`.
#[derive(Clone)]
struct AdapterPump {
    tasks: TaskSpawner,
    engine: EngineHandle,
    endpoint: Endpoint,
    conns: Arc<Mutex<ConnCache>>,
    transport_observer: TransportObserver,
    self_node: NodeId,
    incoming: IncomingActorFrames,
    evict: Arc<Mutex<Vec<FailedConnection>>>,
    pending_joins: Arc<Mutex<Vec<JoinResult>>>,
    accepted_conns: AcceptedConnections,
    other_accepted_conns: OtherAcceptedConnections,
    telemetry_reads: Arc<Mutex<Vec<TelemetryQuicRead>>>,
    #[cfg(feature = "data-plane")]
    edge_events: Arc<Mutex<Vec<WireEvent>>>,
    retain_telemetry_conns: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(feature = "data-plane")]
    next_edge_stream_group: Arc<AtomicU64>,
    dialing: Arc<Mutex<HashSet<NodeId>>>,
    peer_auth: Option<Arc<Mutex<PeerAllowList>>>,
    bridge: Arc<ActorBridge>,
    wake: Arc<tokio::sync::Notify>,
    changes: tokio::sync::watch::Sender<u64>,
    #[cfg(feature = "data-plane")]
    edge_activity: tokio::sync::watch::Sender<()>,
    ingress_activity: tokio::sync::watch::Sender<()>,
}

impl AdapterPump {
    /// Fold completed background dials/joins and accepted connections into the
    /// connection cache (spawning readers), then evict closed connections.
    /// Only pending or new outbound frames justify another dial.
    fn fold_connections(&self) {
        // Fold completed background join connections into the cache (+ read).
        let joins: Vec<JoinResult> = self.pending_joins.lock().drain(..).collect();
        for result in joins {
            self.cache_connection(result.node_id, result.conn, None, result.join_sent);
        }

        // Fold connections accepted from remote peers into the cache (+ read).
        let accepted: Vec<(NodeId, Connection, Option<SocketAddr>)> =
            self.accepted_conns.lock().drain(..).collect();
        for (node_id, conn, remote) in accepted {
            self.cache_connection(node_id, conn, remote, false);
        }
        let evicted: Vec<FailedConnection> = self.evict.lock().drain(..).collect();
        for failed in evicted {
            let removed = {
                let mut cache = self.conns.lock();
                let still_current = cache
                    .connections
                    .get(&failed.node_id)
                    .is_some_and(|cached| cached.generation == failed.generation);
                if still_current {
                    cache.connections.remove(&failed.node_id)
                } else {
                    None
                }
            };
            if let Some(removed) = removed {
                self.bridge
                    .peer_closed(failed.node_id, removed.generation, removed.cluster_member);
                self.changes.send_modify(|revision| {
                    if *revision != 0 {
                        *revision = revision.wrapping_add(1).max(1);
                    }
                });
            }
        }
    }

    /// Cache a connection, spawn its ordered frame writer, and start reading
    /// from it.
    ///
    /// When an inbound accept races our outbound dial, two physical
    /// connections to the same peer exist and both peers must agree on which
    /// one survives, or each side closes the other's connection and the pair
    /// is left with nothing. The rule is symmetric and locally computable:
    /// keep the connection initiated by the lesser node id, close the other.
    fn cache_connection(
        &self,
        node_id: NodeId,
        conn: Connection,
        remote: Option<SocketAddr>,
        join_sent: bool,
    ) {
        if conn.close_reason().is_some() {
            // A dial can complete and close before the pump installs its
            // reader. Do not strand first admission, or disturb a replacement.
            if !self.conns.lock().connections.contains_key(&node_id) {
                self.bridge.peer_failed(node_id);
            }
            return;
        }
        let (generation, cluster_member) = {
            let mut cache = self.conns.lock();
            let cluster_member = cache.connections.get(&node_id).is_some_and(|cached| {
                cached.cluster_member && cached.conn.close_reason().is_none()
            });
            if cache
                .connections
                .get(&node_id)
                .is_some_and(|existing| existing.conn.close_reason().is_some())
                && let Some(removed) = cache.connections.remove(&node_id)
            {
                self.bridge
                    .peer_closed(node_id, removed.generation, removed.cluster_member);
            }
            if let Some(existing) = cache.connections.get(&node_id) {
                if existing.conn.stable_id() == conn.stable_id() {
                    return;
                }
                let Ok(peer) = PublicKey::from_bytes(&node_id.0) else {
                    conn.close(
                        iroh::endpoint::VarInt::from_u32(0),
                        b"duplicate connection for node",
                    );
                    return;
                };
                let Ok(self_id) = PublicKey::from_bytes(&self.self_node.0) else {
                    conn.close(
                        iroh::endpoint::VarInt::from_u32(0),
                        b"duplicate connection for node",
                    );
                    return;
                };
                if connection_is_preferred(&conn, &self_id, &peer) {
                    // The newcomer wins: close the superseded connection (its
                    // writer fails and reports an old generation, which the
                    // evict path ignores) and re-insert at a new generation.
                    if let Some(superseded) = cache.connections.remove(&node_id) {
                        superseded.conn.close(
                            iroh::endpoint::VarInt::from_u32(0),
                            b"superseded by preferred connection",
                        );
                    }
                } else {
                    conn.close(
                        iroh::endpoint::VarInt::from_u32(0),
                        b"duplicate connection for node",
                    );
                    return;
                }
            }
            // An accepted connection is authoritative evidence of the peer's
            // CURRENT direct address. A restarted peer (fresh port) is
            // otherwise unreachable to redials until another path refreshes
            // the address cache: the entry may be missing (the peer dialed us
            // first) or stale (the peer restarted with a new port), and a
            // key-only redial without a relay cannot succeed.
            if let Some(addr) = remote.filter(|addr| !addr.ip().is_unspecified()) {
                let entry = cache.peer_direct_addrs.entry(node_id).or_default();
                if !entry.contains(&addr) {
                    entry.push(addr);
                }
            }
            let generation = cache.next_generation;
            cache.next_generation = generation
                .checked_add(1)
                .expect("connection generation exhausted");
            let writer = spawn_ordered_frame_writer(
                &self.tasks,
                &self.evict,
                Some(&self.bridge),
                FailedConnection {
                    node_id,
                    generation,
                },
                conn.clone(),
                Arc::clone(&self.wake),
                self.changes.subscribe(),
            );
            let needs_join = cache.known_cluster_peers.contains(&node_id) && !join_sent;
            if needs_join {
                // Queue before publishing the writer: ordinary pending actor
                // traffic cannot overtake this connection's one re-handshake.
                let _ = writer.send(OutFrame {
                    to: node_id,
                    dest: peer_addr(node_id),
                    type_tag: "swactor_dist::JoinRequest".to_owned(),
                    payload: serde_json::to_vec(&JoinRequest {
                        from: self.self_node,
                    })
                    .expect("serialize JoinRequest"),
                });
            }
            cache.connections.insert(
                node_id,
                CachedConnection {
                    generation,
                    _observation: Arc::new(self.transport_observer.register(&conn)),
                    needs_sync: true,
                    cluster_member,
                    join_sent: join_sent || needs_join,
                    conn: conn.clone(),
                    writer,
                },
            );
            (generation, cluster_member)
        };
        if cluster_member {
            self.observe_connected(node_id, generation);
        }
        self.spawn_reader(node_id, generation, conn);
        self.changes.send_modify(|revision| {
            if *revision != 0 {
                *revision = revision.wrapping_add(1).max(1);
            }
        });
    }

    fn observe_connected(&self, node_id: NodeId, generation: u64) {
        let peer = {
            let cache = self.conns.lock();
            MembershipPeer {
                node_id,
                direct_addrs: cache
                    .peer_direct_addrs
                    .get(&node_id)
                    .cloned()
                    .unwrap_or_default(),
                relay_url: cache.peer_relay_urls.get(&node_id).map(ToString::to_string),
            }
        };
        let endpoint = self.endpoint.addr();
        let local = MembershipPeer {
            node_id: self.self_node,
            direct_addrs: endpoint.ip_addrs().copied().collect(),
            relay_url: endpoint.relay_urls().next().map(ToString::to_string),
        };
        let _ = self.bridge.rt.send_to(
            self.bridge.swim_addr,
            SwimIn::TransportConnected {
                peer,
                local,
                generation,
            },
        );
    }

    /// Ingress: fold new connections, then decode each received frame and
    /// `deliver_raw` it to the right actor. Pure-sync.
    ///
    /// Two kinds of frame arrive on one stream, told apart by the wire `dest`
    /// (`DIRECTORY.md` §5):
    ///  - **Gossip to a well-known protocol actor** was addressed to this node's
    ///    peer-mailbox (`dest == peer_addr(self)`); it is routed by `type_tag` to
    ///    the local actor that owns it (SWIM / registry / metadata / directory).
    ///  - **An application message** routed by the directory carries the target
    ///    actor's own address as `dest`; it is delivered straight into that actor's
    ///    mailbox. A `dest` for an actor that isn't local here drops best-effort.
    fn pump_inbound(&self) {
        self.fold_connections();
        let messages: Vec<(ActorAddress, String, Vec<u8>, NodeId, u64)> =
            self.incoming.lock().drain(..).collect();
        for (dest, tag, payload, from, generation) in messages {
            if self
                .conns
                .lock()
                .connections
                .get(&from)
                .is_none_or(|cached| cached.generation != generation)
            {
                continue;
            }
            let Ok(boxed) = self.bridge.codec.decode(&tag, &payload) else {
                continue;
            };
            if !directory_sender_is_verified(&boxed, from) {
                continue;
            }
            if dest == self.bridge.self_peer_addr {
                // Gossip: route by tag to the protocol actor that owns it.
                // Direct SWIM frames carry their sender in plaintext; a
                // forged `from` would admit arbitrary identities into
                // membership (and thereby route dissemination), so the
                // claim must match the connection's verified peer.
                if is_swim_tag(&tag) {
                    if !swim_sender_is_verified(&boxed, from) {
                        continue;
                    }
                    if let Some(SwimIn::MembershipGossip(gossip)) = boxed.downcast_ref::<SwimIn>() {
                        let mut cache = self.conns.lock();
                        if cache
                            .connections
                            .get(&from)
                            .is_none_or(|cached| cached.generation != generation)
                        {
                            continue;
                        }
                        if gossip.leaving {
                            // Bind the terminal observation to the authenticated
                            // carrier BEFORE actor enqueue. A delayed leave on a
                            // replaced carrier is discarded by the generation check.
                            let removed = cache.connections.remove(&from).expect("current carrier");
                            removed
                                .conn
                                .close(iroh::endpoint::VarInt::from_u32(0), b"peer left cluster");
                            self.bridge.peer_disconnected(from, generation);
                            self.changes.send_modify(|revision| {
                                if *revision != 0 {
                                    *revision = revision.wrapping_add(1).max(1);
                                }
                            });
                            continue;
                        }
                        for peer in std::iter::once(&gossip.from).chain(gossip.peers.iter()) {
                            if !peer.direct_addrs.is_empty() {
                                cache
                                    .peer_direct_addrs
                                    .insert(peer.node_id, peer.direct_addrs.clone());
                            }
                            if let Some(relay) =
                                peer.relay_url.as_ref().and_then(|url| url.parse().ok())
                            {
                                cache.peer_relay_urls.insert(peer.node_id, relay);
                            }
                        }
                    }
                    let needs_sync = {
                        let mut cache = self.conns.lock();
                        let Some(cached) = cache
                            .connections
                            .get_mut(&from)
                            .filter(|cached| cached.generation == generation)
                        else {
                            continue;
                        };
                        cached.cluster_member = true;
                        let needs_sync = std::mem::take(&mut cached.needs_sync);
                        cache.known_cluster_peers.insert(from);
                        needs_sync
                    };
                    if needs_sync {
                        self.bridge.peer_connected(from);
                        self.observe_connected(from, generation);
                    }
                }
                if let Some(&addr) = self.bridge.routes.get(&tag) {
                    let _ = self.bridge.rt.deliver_raw(addr, boxed);
                }
            } else {
                // Application message: deliver straight to the addressed actor.
                let _ = self.bridge.rt.deliver_raw(dest, boxed);
            }
        }
    }

    /// Drain actor frames onto the wire. Frames that encounter a connection
    /// cache miss remain bounded in memory until the background dial completes;
    /// this prevents one-shot lifecycle messages from disappearing during
    /// ordinary connection replacement.
    fn drain_outbox(&self) {
        // Serialize this synchronous pass with terminal dial failure, so an
        // exhaustion cannot clear the queue while its frames are temporarily
        // drained and then have those stale frames reinstated afterward.
        let mut pending = self.bridge.pending_outbound.lock();
        let mut frames = std::mem::take(&mut *pending);
        frames.extend(self.bridge.outbox.lock().unwrap().drain(..));
        let mut retry = VecDeque::new();
        for frame in frames {
            if let Some(frame) = self.send_wire(frame)
                && retry.len() < PENDING_ACTOR_FRAME_LIMIT
            {
                retry.push_back(frame);
            }
        }
        *pending = retry;
    }
    /// Enqueue an already-encoded frame onto the peer's ordered writer. A
    /// connection cache miss starts or continues a background dial and
    /// returns the frame for a later bounded retry. Once queued, the frame is
    /// consumed exactly once; the writer reports write failures through
    /// eviction (and SWIM notification for probe frames).
    fn send_wire(&self, frame: OutFrame) -> Option<OutFrame> {
        let target_key = match PublicKey::from_bytes(&frame.to.0) {
            Ok(key) => key,
            Err(_) => return None,
        };
        let cached = match self.get_or_connect(frame.to, target_key) {
            Ok(cached) => cached,
            Err(_) => return Some(frame),
        };
        if frame.type_tag == "swactor_dist::JoinRequest" {
            let mut cache = self.conns.lock();
            let Some(current) = cache.connections.get_mut(&frame.to) else {
                return Some(frame);
            };
            if current.generation != cached.generation {
                return Some(frame);
            }
            if std::mem::replace(&mut current.join_sent, true) {
                return None;
            }
        }
        let _ = cached.writer.send(frame);
        None
    }

    /// Return an open cached connection. On a cache miss or closed entry, start
    /// or continue a background dial and report that the current frame must be
    /// dropped best-effort rather than retained by the driver.
    fn get_or_connect(
        &self,
        node_id: NodeId,
        key: PublicKey,
    ) -> Result<CachedConnection, Box<dyn std::error::Error>> {
        // Defense in depth: check peer auth before connecting
        if !self.is_peer_allowed(&node_id) {
            return Err(format!(
                "peer {} not in allow-list",
                swactor_transport::hex_encode(&node_id.0[..4])
            )
            .into());
        }

        // Check for cached connection that's still open
        {
            let cache = self.conns.lock();
            if let Some(cached) = cache.connections.get(&node_id)
                && cached.conn.close_reason().is_none()
            {
                return Ok(cached.clone());
            }
            // Preserve the generation until the reader's eviction is folded,
            // so transport membership observes this closed connection.
        }

        // Reconnect with the complete last advertised peer address. A bare
        // public key cannot redial direct-only mock/LAN peers after the initial
        // accepted connection closes.
        let (direct_addrs, relay) = {
            let cache = self.conns.lock();
            (
                cache
                    .peer_direct_addrs
                    .get(&node_id)
                    .cloned()
                    .unwrap_or_default(),
                cache.peer_relay_urls.get(&node_id).cloned(),
            )
        };
        let mut dial_addr = EndpointAddr::new(key);
        for address in direct_addrs {
            dial_addr = dial_addr.with_ip_addr(address);
        }
        if let Some(relay) = relay.or_else(|| {
            self.bridge
                .relay_mirror
                .read()
                .ok()
                .and_then(|view| view.get(&node_id).cloned())
                .and_then(|url| url.parse::<iroh::RelayUrl>().ok())
        }) {
            dial_addr = dial_addr.with_relay_url(relay);
        }
        self.spawn_connect(node_id, dial_addr);
        Err("connection not ready; background dial started".into())
    }

    /// Dial `node_id` in the background (never blocks the SWIM pump),
    /// mirroring `spawn_join_request`'s retry/backoff but without sending a
    /// join payload. At most one dial runs per peer at a time (`dialing`
    /// guards re-entry); on success the connection is queued in
    /// `pending_joins` for the next pump cycle to cache, and the in-flight
    /// flag is always cleared when the task ends.
    fn spawn_connect(&self, node_id: NodeId, dial_addr: EndpointAddr) {
        if !self.dialing.lock().insert(node_id) {
            return; // a dial is already in flight for this peer
        }
        let endpoint = self.endpoint.clone();
        let pending = Arc::clone(&self.pending_joins);
        let dialing = Arc::clone(&self.dialing);
        let engine = self.engine.clone();
        let guard = DialGuard { node_id, dialing };
        let wake = Arc::clone(&self.wake);
        let changes = self.changes.subscribe();
        let bridge = Arc::clone(&self.bridge);
        self.tasks.spawn(async move {
            let _guard = guard;
            run_until_closed(changes, async {
                const ATTEMPTS: u32 = 3;
                let per_attempt_timeout = Duration::from_secs(10);
                for attempt in 1..=ATTEMPTS {
                    let result = engine
                        .timeout(
                            per_attempt_timeout,
                            endpoint.connect(dial_addr.clone(), ALPN),
                        )
                        .await;
                    if let Ok(Ok(conn)) = result {
                        pending.lock().push(JoinResult {
                            node_id,
                            conn,
                            join_sent: false,
                        });
                        wake.notify_one();
                        return;
                    }
                    if attempt < ATTEMPTS {
                        let backoff = if attempt == 1 { 200 } else { 600 };
                        engine.timer(Duration::from_millis(backoff)).await;
                    }
                }
                bridge.dial_failed(node_id);
            })
            .await;
        });
    }

    /// Spawn a persistent reader task for `conn` that pushes each valid framed
    /// message into the shared `incoming` queue. A malformed or truncated
    /// unidirectional stream is dropped without destroying the connection; an
    /// accept failure queues generation-aware eviction for the closed
    /// connection.
    fn spawn_reader(&self, node_id: NodeId, generation: u64, conn: Connection) {
        let incoming = Arc::clone(&self.incoming);
        let evict = Arc::clone(&self.evict);
        let wake = Arc::clone(&self.wake);
        let changes = self.changes.subscribe();
        self.tasks.spawn(async move {
            run_until_closed(changes, async {
                loop {
                    match conn.accept_uni().await {
                        Ok(mut recv) => {
                            while let Ok((dest, tag, payload)) = read_message(&mut recv).await {
                                incoming
                                    .lock()
                                    .push((dest, tag, payload, node_id, generation));
                                wake.notify_one();
                            }
                        }
                        Err(_) => {
                            evict.lock().push(FailedConnection {
                                node_id,
                                generation,
                            });
                            wake.notify_one();
                            break;
                        }
                    }
                }
            })
            .await;
        });
    }

    /// Claim accepted telemetry connections and read them inside driver-owned
    /// tasks. Skipped when the application retained TELEMETRY_ALPN
    /// connections to serve pulls itself.
    fn pump_telemetry_ingress(&self) {
        if self
            .retain_telemetry_conns
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return;
        }
        let drained = {
            let mut pending = self.other_accepted_conns.lock();
            let mut keep = Vec::new();
            let mut drained = Vec::new();
            for (node, negotiated, conn) in pending.drain(..) {
                if negotiated == TELEMETRY_ALPN {
                    drained.push((node, conn));
                } else {
                    keep.push((node, negotiated, conn));
                }
            }
            *pending = keep;
            drained
        };
        for (_node, conn) in drained {
            let reads = Arc::clone(&self.telemetry_reads);
            let activity = self.ingress_activity.clone();
            let changes = self.changes.subscribe();
            self.tasks.spawn(async move {
                run_until_closed(changes, async {
                    while let Ok(recv) = conn.accept_uni().await {
                        match read_events_from_stream(recv).await {
                            Ok(read) => {
                                reads.lock().push(read);
                                activity.send_replace(());
                            }
                            Err(_) => break,
                        }
                    }
                })
                .await;
            });
        }
    }

    #[cfg(feature = "data-plane")]
    /// Claim accepted MVP edge connections and read opaque edge bytes inside
    /// the driver.
    fn pump_edge_ingress(&self) {
        let drained = {
            let mut pending = self.other_accepted_conns.lock();
            let mut keep = Vec::new();
            let mut drained = Vec::new();
            for (node, negotiated, conn) in pending.drain(..) {
                if negotiated == EDGE_ALPN {
                    drained.push((node, conn));
                } else {
                    keep.push((node, negotiated, conn));
                }
            }
            *pending = keep;
            drained
        };
        for (_node, conn) in drained {
            let stream_group = self
                .next_edge_stream_group
                .fetch_add(1, Ordering::Relaxed)
                .max(1);
            spawn_edge_recv_pump(
                self.tasks.clone(),
                conn,
                Arc::clone(&self.edge_events),
                stream_group,
                self.edge_activity.clone(),
                self.changes.subscribe(),
            );
        }
    }

    fn is_peer_allowed(&self, node_id: &NodeId) -> bool {
        match &self.peer_auth {
            None => true,
            Some(auth) => auth.lock().is_allowed(node_id),
        }
    }

    /// One full pump cycle: fold connections, drain inbound/outbound, drive
    /// the telemetry and edge ingress adapters.
    fn run_pump_cycle(&self) {
        self.fold_connections();
        self.pump_inbound();
        self.drain_outbox();
        self.pump_telemetry_ingress();
        #[cfg(feature = "data-plane")]
        self.pump_edge_ingress();
    }
}

fn spawn_ordered_frame_writer(
    tasks: &TaskSpawner,
    evict: &Arc<Mutex<Vec<FailedConnection>>>,
    bridge: Option<&Arc<ActorBridge>>,
    connection: FailedConnection,
    conn: Connection,
    wake: Arc<tokio::sync::Notify>,
    changes: tokio::sync::watch::Receiver<u64>,
) -> tokio_mpsc::UnboundedSender<OutFrame> {
    let (queue_tx, mut queue) = tokio_mpsc::unbounded_channel::<OutFrame>();
    let evict = Arc::clone(evict);
    let swim = bridge.map(|bridge| (bridge.rt.clone(), bridge.swim_addr));
    tasks.spawn(async move {
        run_until_closed(changes, async {
            let mut stream: Option<iroh::endpoint::SendStream> = None;
            while let Some(frame) = queue.recv().await {
                let OutFrame {
                    to,
                    dest,
                    type_tag,
                    payload,
                } = frame;
                let result: Result<(), Box<dyn std::error::Error>> = async {
                    let send = match stream.as_mut() {
                        Some(send) => send,
                        None => {
                            stream = Some(conn.open_uni().await?);
                            stream.as_mut().expect("stream just assigned")
                        }
                    };
                    write_message(send, dest, type_tag.as_bytes(), &payload).await?;
                    Ok(())
                }
                .await;
                if result.is_err() {
                    if is_swim_tag(&type_tag)
                        && let Some((runtime, swim_addr)) = &swim
                    {
                        let _ =
                            runtime.deliver_raw(*swim_addr, Box::new(SwimIn::SendFailed { to }));
                    }
                    evict.lock().push(connection);
                    wake.notify_one();
                    return;
                }
            }
        })
        .await;
    });
    queue_tx
}
// ─── Helpers ─────────────────────────────────────────────────────────────────

/// Whether a wire `type_tag` is a SWIM message — the frames whose write failure
/// must feed failure detection (`SendFailed`). Gossip frames are best-effort.
fn is_swim_tag(tag: &str) -> bool {
    matches!(
        tag,
        "swactor_dist::Ping"
            | "swactor_dist::Ack"
            | "swactor_dist::PingReq"
            | "swactor_dist::IndirectAck"
            | "swactor_dist::JoinRequest"
            | "swactor_dist::JoinResponse"
            | "swactor_dist::MembershipGossip"
    )
}

/// Symmetric duplicate-connection rule: among two racing connections between
/// the same pair of nodes, both peers keep the one initiated by the lesser
/// node id and close the other, so exactly one connection (and one ordered
/// writer/reader pair) survives on both sides.
fn connection_is_preferred(conn: &Connection, self_id: &PublicKey, peer: &PublicKey) -> bool {
    let initiator = if matches!(conn.side(), iroh::endpoint::Side::Client) {
        self_id
    } else {
        peer
    };
    initiator == self_id.min(peer)
}

/// Whether a decoded SWIM frame's claimed sender matches the peer that
/// actually delivered it. Ping, Ack, PingReq, and JoinRequest are direct
/// protocols: they travel only on the sender's own connection, so a
/// mismatching `from` is a forged identity trying to enter membership.
/// Indirectly delivered frames (IndirectAck, JoinResponse) carry no such
/// claim and always pass.
fn swim_sender_is_verified(message: &Box<dyn Any + Send>, carrier: NodeId) -> bool {
    let Some(swim) = message.downcast_ref::<SwimIn>() else {
        return true;
    };
    match swim {
        SwimIn::Ping(ping) => ping.from == carrier,
        SwimIn::Ack(ack) => ack.from == carrier,
        SwimIn::PingReq(request) => request.from == carrier,
        SwimIn::JoinRequest(join) => join.from == carrier,
        SwimIn::MembershipGossip(gossip) => gossip.from.node_id == carrier,
        _ => true,
    }
}

/// Route readiness must be acknowledged by the authenticated host itself.
/// Unlike ordinary directory gossip, offers and acknowledgements are direct.
fn directory_sender_is_verified(message: &Box<dyn Any + Send>, carrier: NodeId) -> bool {
    match message.downcast_ref::<DirectoryIn>() {
        Some(DirectoryIn::RouteOffer(offer)) => offer.claim.node_id == carrier,
        Some(DirectoryIn::RouteAck(ack)) => ack.from == carrier,
        _ => true,
    }
}

// ─── Wire Framing Over QUIC Streams ─────────────────────────────────────────

/// Write a tagged message to a QUIC send stream.
///
/// Frame format: `[32B dest][4B tag_len][tag_bytes][4B payload_len][payload_bytes]`.
/// `dest` is the destination actor address (`DIRECTORY.md` §5): the peer's
/// mailbox for gossip, or a specific actor for a directory-routed application
/// message. The explicit payload length lets one uni stream carry many
/// messages back-to-back, which is what preserves per-peer send order.
async fn write_message(
    send: &mut iroh::endpoint::SendStream,
    dest: ActorAddress,
    tag: &[u8],
    payload: &[u8],
) -> Result<(), Box<dyn std::error::Error>> {
    let tag_len = (tag.len() as u32).to_be_bytes();
    let payload_len = (payload.len() as u32).to_be_bytes();
    send.write_all(&dest.0).await?;
    send.write_all(&tag_len).await?;
    send.write_all(tag).await?;
    send.write_all(&payload_len).await?;
    send.write_all(payload).await?;
    Ok(())
}

/// Read one tagged message from a QUIC recv stream.
///
/// Returns `(dest, type_tag, payload)` (see [`write_message`] for the frame
/// format). Reading exactly one length-bounded message per call lets the
/// connection reader loop over many messages on one stream.
async fn read_message(
    recv: &mut iroh::endpoint::RecvStream,
) -> Result<(ActorAddress, String, Vec<u8>), Box<dyn std::error::Error>> {
    let mut dest_buf = [0u8; 32];
    recv.read_exact(&mut dest_buf).await?;
    let dest = ActorAddress(dest_buf);

    let mut tag_len_buf = [0u8; 4];
    recv.read_exact(&mut tag_len_buf).await?;
    let tag_len = u32::from_be_bytes(tag_len_buf) as usize;

    if tag_len > 1024 {
        return Err("tag too large".into());
    }

    let mut tag_buf = vec![0u8; tag_len];
    recv.read_exact(&mut tag_buf).await?;
    let tag = String::from_utf8(tag_buf)?;

    let mut payload_len_buf = [0u8; 4];
    recv.read_exact(&mut payload_len_buf).await?;
    let payload_len = u32::from_be_bytes(payload_len_buf) as usize;
    if payload_len > 4 * 1024 * 1024 {
        return Err("payload too large".into());
    }

    let mut payload = vec![0u8; payload_len];
    recv.read_exact(&mut payload).await?;

    Ok((dest, tag, payload))
}

#[cfg(test)]
#[path = "iroh_driver_reconnect_tests.rs"]
mod reconnect_tests;

#[cfg(test)]
mod recovery_tests {
    use super::*;
    use distribution::directory_actor::DirectoryActor;
    use distribution::registry::RegistryConfig;
    use distribution::registry_actor::{RegistryActor, RegistryView};
    use distribution::swim::actor::MembershipChanged;
    use distribution::transport_bridge::{
        OutboxPeerDirectory, OutboxRouteBinder, RouteViewTransport,
    };
    use distribution::types::MemberState;
    use std::sync::RwLock;
    use swactor::runtime::{RuntimeConfig, RuntimeParts};
    use swactor::std::StdExtension;
    use swactor_engine::{Engine, SteppingBackend};
    use swactor_transport::{CodecRemoteSink, TransportRouter};

    #[test]
    fn reconnect_restores_cold_reply_routes_and_registry_winners_without_membership_change() {
        let make_node = |node_id| {
            let parts = RuntimeParts::new(RuntimeConfig::default())
                .with_extension(Arc::new(StdExtension::new()));
            let rt = parts.runtime().clone();
            let backend = SteppingBackend::new();
            let engine = Engine::new(parts, backend.clone()).unwrap();
            let codec = Arc::new(actor_codec_registry());
            let router = Arc::new(TransportRouter::new());
            rt.set_remote_sink(Arc::new(CodecRemoteSink::new(
                codec.clone(),
                router.clone(),
            )));
            let outbox: Outbox = Arc::new(Default::default());
            let route_view: RouteView = Arc::new(RwLock::new(HashMap::new()));
            let peers = Arc::new(OutboxPeerDirectory::new(router.clone(), outbox.clone()));
            let binder = Arc::new(OutboxRouteBinder::new(
                router,
                Arc::new(RouteViewTransport::new(route_view.clone(), outbox.clone())),
            ));
            let directory = rt
                .spawn(DirectoryActor::new(
                    node_id,
                    peers.clone(),
                    route_view.clone(),
                    binder,
                ))
                .unwrap();
            let names: RegistryView = Arc::new(RwLock::new(Default::default()));
            let registry = rt
                .spawn(
                    RegistryActor::new(node_id, RegistryConfig::default(), peers)
                        .with_view(names.clone()),
                )
                .unwrap();
            let bridge = ActorBridge {
                rt,
                codec,
                routes: HashMap::from([
                    ("swactor_dist::DirectoryGossip".to_owned(), directory),
                    ("swactor_dist::RegistryGossip".to_owned(), registry),
                ]),
                swim_addr: ActorAddress([0; 32]),
                self_peer_addr: peer_addr(node_id),
                relay_mirror: Arc::new(RwLock::new(HashMap::new())),
                route_view,
                outbox,
                pending_outbound: Mutex::new(VecDeque::new()),
            };
            (engine, backend, bridge, names)
        };
        let transfer = |from: &ActorBridge, to: &ActorBridge, backend: &SteppingBackend| {
            for frame in from.outbox.lock().unwrap().drain(..) {
                let message = to.codec.decode(&frame.type_tag, &frame.payload).unwrap();
                to.rt
                    .deliver_raw(to.routes[&frame.type_tag], message)
                    .unwrap();
            }
            for _ in 0..4 {
                backend.step();
            }
        };
        let worker_key = Keypair::from_bytes(&[1; 32]);
        let authority_key = Keypair::from_bytes(&[2; 32]);
        let worker_id = worker_key.node_id();
        let authority_id = authority_key.node_id();
        let (_worker_engine, worker_backend, worker, worker_names) = make_node(worker_id);
        let (_recovered_engine, recovered_backend, recovered, recovered_names) =
            make_node(authority_id);
        let worker_directory = worker.routes["swactor_dist::DirectoryGossip"];
        let worker_registry = worker.routes["swactor_dist::RegistryGossip"];
        let recovered_directory = recovered.routes["swactor_dist::DirectoryGossip"];
        let recovered_registry = recovered.routes["swactor_dist::RegistryGossip"];
        for (bridge, peer) in [(&worker, authority_id), (&recovered, worker_id)] {
            let membership = MembershipChanged {
                node_id: peer,
                state: MemberState::Alive,
                incarnation: 1,
            };
            bridge
                .rt
                .send_to(
                    bridge.routes["swactor_dist::DirectoryGossip"],
                    DirectoryIn::Membership(membership.clone()),
                )
                .unwrap();
            bridge
                .rt
                .send_to(
                    bridge.routes["swactor_dist::RegistryGossip"],
                    RegistryIn::Membership(membership),
                )
                .unwrap();
        }

        // The retained worker has more than one gossip batch of cold routes.
        for index in 1..=40 {
            worker
                .rt
                .send_to(
                    worker_directory,
                    DirectoryIn::Register(
                        worker_key.sign_directory_entry(ActorAddress([index; 32]), 1),
                    ),
                )
                .unwrap();
        }
        let old_actor = ActorAddress([90; 32]);
        let new_actor = ActorAddress([91; 32]);
        let epoch_timestamp = (1_u64 << 63) + 2;
        worker
            .rt
            .send_to(
                worker_registry,
                RegistryIn::RegisterNameAt {
                    name: "service".to_owned(),
                    actor_addr: old_actor,
                    timestamp: epoch_timestamp + 100,
                },
            )
            .unwrap();
        worker
            .rt
            .send_to(
                worker_registry,
                RegistryIn::UnregisterName {
                    name: "service".to_owned(),
                },
            )
            .unwrap();
        for index in 0..10 {
            worker
                .rt
                .send_to(
                    worker_registry,
                    RegistryIn::RegisterName {
                        name: format!("retained-{index}"),
                        actor_addr: ActorAddress([index; 32]),
                    },
                )
                .unwrap();
        }
        for _ in 0..64 {
            worker
                .rt
                .send_to(worker_directory, DirectoryIn::Tick)
                .unwrap();
            worker
                .rt
                .send_to(worker_registry, RegistryIn::Tick)
                .unwrap();
            worker_backend.step();
            worker.outbox.lock().unwrap().clear();
        }
        worker
            .rt
            .send_to(worker_directory, DirectoryIn::Tick)
            .unwrap();
        worker
            .rt
            .send_to(worker_registry, RegistryIn::Tick)
            .unwrap();
        worker_backend.step();
        assert!(worker.outbox.lock().unwrap().is_empty());

        recovered
            .rt
            .send_to(
                recovered_directory,
                DirectoryIn::Register(authority_key.sign_directory_entry(new_actor, 2)),
            )
            .unwrap();
        recovered
            .rt
            .send_to(
                recovered_registry,
                RegistryIn::RegisterNameAt {
                    name: "service".to_owned(),
                    actor_addr: new_actor,
                    timestamp: epoch_timestamp,
                },
            )
            .unwrap();
        recovered_backend.step();

        // This is the production transport-established signal, not an Alive
        // transition or a rebootstrap of the retained worker.
        worker.peer_connected(authority_id);
        worker_backend.step();
        transfer(&worker, &recovered, &recovered_backend);
        let routes = recovered.route_view.read().unwrap();
        for index in 1..=40 {
            assert_eq!(routes.get(&ActorAddress([index; 32])), Some(&worker_id));
        }
        drop(routes);
        assert_eq!(recovered_names.read().unwrap().size, 11);
        assert!(
            recovered_names
                .read()
                .unwrap()
                .entries
                .iter()
                .any(|entry| { entry.name == "service" && entry.tombstone })
        );

        // Learning the surviving winner advances the fresh registry's clock.
        // The authority publisher can now replace even a newer tombstone using
        // its unchanged persisted epoch, then publish the fresh signed route.
        recovered
            .rt
            .send_to(
                recovered_registry,
                RegistryIn::RegisterNameAt {
                    name: "service".to_owned(),
                    actor_addr: new_actor,
                    timestamp: epoch_timestamp,
                },
            )
            .unwrap();
        recovered.peer_connected(worker_id);
        recovered_backend.step();
        transfer(&recovered, &worker, &worker_backend);
        assert_eq!(
            worker.route_view.read().unwrap().get(&new_actor),
            Some(&authority_id)
        );
        assert!(worker_names.read().unwrap().entries.iter().any(|entry| {
            entry.name == "service" && !entry.tombstone && entry.actor_addr == new_actor
        }));
    }
}

// ─── Data-plane edge transport port ────────────────────────────────────────

#[cfg(feature = "data-plane")]
/// Open one writer per outbound edge and expose inbound edge-stream events.
/// Opening enqueues the handshake without blocking the actor; writes queue
/// behind it, and an unsuccessful pump closes its byte input and completion.
impl data_plane::edge_wire::EdgeTransport for IrohEdgePort {
    type Writer = EdgeSendHandle;
    type PeerAddr = EndpointAddr;

    fn open_writer(
        &mut self,
        edge_id: data_plane::ids::EdgeId,
        peer: &EndpointAddr,
    ) -> Result<Self::Writer, String> {
        self.connector
            .request(peer.clone(), edge_id.0)
            .map(|(writer, _ready)| writer)
    }

    fn drain_events(&mut self) -> Vec<data_plane::edge_wire::WireEvent> {
        self.events.lock().drain(..).collect()
    }
}

/// Test-only seam used by the crate-local behavioral IR.
///
/// The IR executes the real endpoint, bridge, pump, and reader paths; these
/// helpers only expose the same internal handler seams the crate's private
/// reconnect tests already drive directly. They add no product behavior.
#[cfg(test)]
pub(crate) mod fuzz_seam {
    use super::*;

    pub(crate) fn enqueue_outbox(driver: &IrohDriver, frame: OutFrame) {
        driver
            .actor_bridge
            .as_ref()
            .expect("actor bridge installed")
            .outbox
            .lock()
            .unwrap()
            .push(frame);
        driver.wake.notify_one();
    }

    pub(crate) fn enqueue_pending(driver: &IrohDriver, frames: impl IntoIterator<Item = OutFrame>) {
        let bridge = driver
            .actor_bridge
            .as_ref()
            .expect("actor bridge installed");
        bridge.pending_outbound.lock().extend(frames);
    }

    pub(crate) fn inject_incoming(
        driver: &IrohDriver,
        dest: ActorAddress,
        tag: String,
        payload: Vec<u8>,
        from: NodeId,
        generation: u64,
    ) {
        driver
            .incoming
            .lock()
            .push((dest, tag, payload, from, generation));
        driver.wake.notify_one();
    }

    pub(crate) fn inject_evict(driver: &IrohDriver, node_id: NodeId, generation: u64) {
        driver.evict.lock().push(FailedConnection {
            node_id,
            generation,
        });
        driver.wake.notify_one();
    }

    pub(crate) fn bridge_dial_failed(driver: &IrohDriver, peer: NodeId) {
        driver
            .actor_bridge
            .as_ref()
            .expect("actor bridge installed")
            .dial_failed(peer);
    }

    pub(crate) fn pending_len(driver: &IrohDriver) -> usize {
        driver
            .actor_bridge
            .as_ref()
            .map(|bridge| bridge.pending_outbound.lock().len())
            .unwrap_or(0)
    }

    pub(crate) fn current_generation(driver: &IrohDriver, node: &NodeId) -> Option<u64> {
        driver
            .conns
            .lock()
            .connections
            .get(node)
            .filter(|cached| cached.conn.close_reason().is_none())
            .map(|cached| cached.generation)
    }

    pub(crate) fn close_current(driver: &IrohDriver, node: &NodeId) -> bool {
        let connection = driver
            .conns
            .lock()
            .connections
            .get(node)
            .map(|cached| cached.conn.clone());
        match connection {
            Some(conn) => {
                conn.close(iroh::endpoint::VarInt::from_u32(0), b"fuzz-ir close");
                true
            }
            None => false,
        }
    }

    pub(crate) fn known_cluster_peers(driver: &IrohDriver) -> Vec<NodeId> {
        let mut peers: Vec<NodeId> = driver
            .conns
            .lock()
            .known_cluster_peers
            .iter()
            .copied()
            .collect();
        peers.sort_by_key(|peer| peer.0);
        peers
    }

    pub(crate) fn self_peer_addr(driver: &IrohDriver) -> ActorAddress {
        driver
            .actor_bridge
            .as_ref()
            .expect("actor bridge installed")
            .self_peer_addr
    }

    pub(crate) fn directory_sender_verified(
        message: &Box<dyn Any + Send>,
        carrier: NodeId,
    ) -> bool {
        directory_sender_is_verified(message, carrier)
    }
}
