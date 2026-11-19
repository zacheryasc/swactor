//! Real-endpoint fixture world for the lifecycle and carrier languages.
//!
//! Every node owns a real iroh QUIC endpoint, a real engine-hosted actor bridge,
//! an application receiving actor, and a SWIM ingress probe. Nothing here
//! fabricates delivery: sends enter the real outbox or the real framed
//! connection path, and observations come from the real receiving actors,
//! connection cache, and private handler seams the crate's reconnect tests use.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use crossbeam_channel::{Receiver, Sender, after};
use std::time::{Duration, Instant};

use distribution::messages::actor_codec_registry;
use distribution::peer_auth::PeerAllowList;
use distribution::swim::actor::SwimIn;
use distribution::transport_bridge::OutFrame;
use iroh::{EndpointAddr, RelayMode, SecretKey};
use serde::{Deserialize, Serialize};
use swactor::actor::{ActorAddress, ActorInterface};
use swactor::runtime::{Ctx, Runtime};
use swactor_engine::Engine;
use swactor_transport::{JsonCodec, NetworkMessage};

use super::support;
use super::Failure;

pub const MAX_PRINCIPALS: usize = 3;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PrincipalSpec {
    pub key: u8,
    /// Open allow-list: every peer may connect.
    pub open: bool,
    /// Allowed principal indices when `open` is false. Empty denies everyone.
    #[serde(default)]
    pub allow: Vec<u8>,
}

impl PrincipalSpec {
    pub fn open(key: u8) -> Self {
        Self {
            key,
            open: true,
            allow: Vec::new(),
        }
    }

    pub fn restricted(key: u8, allow: Vec<u8>) -> Self {
        Self {
            key,
            open: false,
            allow,
        }
    }
}

pub fn validate_principals(principals: &[PrincipalSpec]) -> Result<(), String> {
    if principals.is_empty() || principals.len() > MAX_PRINCIPALS {
        return Err(format!(
            "fixture requires 1..={MAX_PRINCIPALS} principals"
        ));
    }
    let mut keys = HashSet::new();
    for (index, principal) in principals.iter().enumerate() {
        if !keys.insert(principal.key) {
            return Err(format!("duplicate test identity seed at principal {index}"));
        }
        if principal.allow.len() > MAX_PRINCIPALS {
            return Err("allow-list exceeds principal count".to_owned());
        }
        let mut seen = HashSet::new();
        for allowed in &principal.allow {
            if *allowed as usize >= principals.len() {
                return Err(format!(
                    "allow-list entry {allowed} has no principal producer"
                ));
            }
            if !seen.insert(*allowed) {
                return Err("duplicate allow-list entry".to_owned());
            }
        }
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize)]
pub enum SwimObservation {
    JoinRequest {
        from: [u8; 32],
    },
    Connected {
        peer: [u8; 32],
        generation: u64,
    },
    Disconnected {
        peer: [u8; 32],
        generation: u64,
    },
    SendFailed {
        to: [u8; 32],
    },
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct Application(u64);

impl NetworkMessage for Application {
    fn type_tag() -> &'static str {
        "iroh_driver::fuzz_ir::Application"
    }
}

struct ApplicationInbox(Sender<u64>);

impl ActorInterface for ApplicationInbox {
    type Incoming = Application;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx<'_>, message: Application) {
        let _ = self.0.send(message.0);
    }
}

struct SwimProbe(Sender<SwimObservation>);

impl ActorInterface for SwimProbe {
    type Incoming = SwimIn;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx<'_>, message: SwimIn) {
        let observation = match &message {
            SwimIn::JoinRequest(join) => Some(SwimObservation::JoinRequest { from: join.from.0 }),
            SwimIn::TransportConnected { peer, generation, .. } => {
                Some(SwimObservation::Connected {
                    peer: peer.node_id.0,
                    generation: *generation,
                })
            }
            SwimIn::TransportDisconnected { peer, generation } => Some(SwimObservation::Disconnected {
                peer: peer.0,
                generation: *generation,
            }),
            SwimIn::SendFailed { to } => Some(SwimObservation::SendFailed { to: to.0 }),
            _ => None,
        };
        if let Some(observation) = observation {
            let _ = self.0.send(observation);
        }
    }
}

pub struct Node {
    pub driver: crate::IrohDriver,
    pub app_rx: Receiver<u64>,
    pub swim_rx: Receiver<SwimObservation>,
    pub auth: Arc<parking_lot::Mutex<PeerAllowList>>,
    pending_deliveries: Vec<u64>,
    installed: bool,
    _engine: Engine,
    _runtime: Runtime,
}

impl Node {
    fn start(key: u8, install: bool) -> Result<Self, Failure> {
        let (engine, tasks, runtime) = support::engine_and_tasks()
            .ok_or_else(|| Failure::setup("test composition factory is not installed"))?;

        let auth = Arc::new(parking_lot::Mutex::new(PeerAllowList::open()));
        let mut driver = crate::IrohDriver::with_engine(
            tasks,
            engine.handle(),
            crate::IrohDriverConfig {
                secret_key: Some(SecretKey::from_bytes(&[key; 32])),
                relay_mode: RelayMode::Disabled,
                bind_port: None,
                node: distribution::node::DistributedNodeConfig::default(),
                peer_auth: Some(Arc::clone(&auth)),
                additional_alpns: Vec::new(),
            },
        )
        .map_err(|error| Failure::setup(format!("bind driver endpoint: {error}")))?;

        let mut codec = actor_codec_registry();
        codec
            .register::<Application, _>(JsonCodec::default())
            .map_err(|error| Failure::setup(format!("register test application codec: {error}")))?;
        let codec = Arc::new(codec);
        let (app_tx, app_rx) = crossbeam_channel::unbounded();
        let application = runtime
            .spawn(ApplicationInbox(app_tx))
            .map_err(|error| Failure::setup(format!("spawn application actor: {error}")))?;
        let (swim_tx, swim_rx) = crossbeam_channel::unbounded();
        let swim = runtime
            .spawn(SwimProbe(swim_tx))
            .map_err(|error| Failure::setup(format!("spawn swim probe: {error}")))?;

        let mut routes = HashMap::new();
        routes.insert(Application::type_tag().to_owned(), application);
        routes.insert("swactor_dist::JoinRequest".to_owned(), swim);
        routes.insert("swactor_dist::JoinResponse".to_owned(), swim);
        driver.enable_actor_bridge(crate::ActorBridgeConfig {
            runtime: runtime.clone(),
            codec,
            routes,
            swim,
            relay_mirror: Arc::new(std::sync::RwLock::new(HashMap::new())),
            route_view: Arc::new(std::sync::RwLock::new(HashMap::new())),
            outbox: Arc::new(Default::default()),
        });
        if install {
            driver.install_actor_bridge();
        }
        Ok(Self {
            driver,
            app_rx,
            swim_rx,
            auth,
            pending_deliveries: Vec::new(),
            installed: install,
            _engine: engine,
            _runtime: runtime,
        })
    }

    pub fn install(&mut self) {
        if !self.installed {
            self.driver.install_actor_bridge();
            self.installed = true;
        }
    }

    pub fn wait_delivery(&mut self, token: u64, timeout: Duration) -> bool {
        if let Some(index) = self
            .pending_deliveries
            .iter()
            .position(|pending| *pending == token)
        {
            self.pending_deliveries.remove(index);
            return true;
        }
        let deadline = Instant::now() + timeout;
        loop {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let remaining = deadline.saturating_duration_since(now);
            crossbeam_channel::select! {
                recv(self.app_rx) -> value => match value {
                    Ok(value) if value == token => return true,
                    Ok(value) => self.pending_deliveries.push(value),
                    Err(_) => return false,
                },
                recv(after(remaining)) -> _ => return false,
            }
        }
    }

    pub fn take_extra_deliveries(&mut self) -> Vec<u64> {
        let mut values = std::mem::take(&mut self.pending_deliveries);
        while let Ok(value) = self.app_rx.try_recv() {
            values.push(value);
        }
        values
    }

    pub fn no_delivery_for(&mut self, timeout: Duration) -> bool {
        if !self.pending_deliveries.is_empty() {
            return false;
        }
        crossbeam_channel::select! {
            recv(self.app_rx) -> value => match value {
                Ok(value) => {
                    self.pending_deliveries.push(value);
                    false
                }
                Err(_) => true,
            },
            recv(after(timeout)) -> _ => true,
        }
    }

    pub fn wait_join(&mut self, from: [u8; 32], timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let remaining = deadline.saturating_duration_since(now);
            crossbeam_channel::select! {
                recv(self.swim_rx) -> value => match value {
                    Ok(SwimObservation::JoinRequest { from: observed }) if observed == from => {
                        return true;
                    }
                    Ok(_) => {}
                    Err(_) => return false,
                },
                recv(after(remaining)) -> _ => return false,
            }
        }
    }

}

impl Drop for Node {
    fn drop(&mut self) {
        self.driver.shutdown();
    }
}

pub struct World {
    principals: Vec<PrincipalSpec>,
    installed: Vec<bool>,
    nodes: Vec<Option<Node>>,
}

impl World {
    pub fn start(principals: Vec<PrincipalSpec>) -> Result<Self, Failure> {
        Self::start_with_install(principals, None)
    }

    pub fn start_with_install(
        principals: Vec<PrincipalSpec>,
        install: Option<Vec<bool>>,
    ) -> Result<Self, Failure> {
        validate_principals(&principals).map_err(Failure::invalid)?;
        let installed = install.unwrap_or_else(|| vec![true; principals.len()]);
        if installed.len() != principals.len() {
            return Err(Failure::invalid("install flags do not match principals"));
        }
        let mut nodes = Vec::with_capacity(principals.len());
        for (index, principal) in principals.iter().enumerate() {
            nodes.push(Some(Node::start(principal.key, installed[index])?));
        }
        let mut world = Self {
            principals,
            installed,
            nodes,
        };
        world.apply_auth()?;
        Ok(world)
    }

    fn apply_auth(&mut self) -> Result<(), Failure> {
        let specs = self.principals.clone();
        for (index, spec) in specs.iter().enumerate() {
            let mut auth = self
                .node(index)
                .auth
                .lock();
            *auth = PeerAllowList::open();
            if spec.open {
                continue;
            }
            if spec.allow.is_empty() {
                // Adding one unrelated peer switches the list to restrictive
                // mode with no allowed fixture principal.
                auth.add_peer(distribution::types::NodeId([0xFE; 32]), "deny-all".to_owned());
                continue;
            }
            for allowed in &spec.allow {
                let node_id = self.node(*allowed as usize).driver.node_id();
                auth.add_peer(node_id, format!("principal-{allowed}"));
            }
        }
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn node(&self, index: usize) -> &Node {
        self.nodes
            .get(index)
            .and_then(Option::as_ref)
            .unwrap_or_else(|| panic!("principal {index} is not running"))
    }

    pub fn node_mut(&mut self, index: usize) -> &mut Node {
        self.nodes
            .get_mut(index)
            .and_then(Option::as_mut)
            .unwrap_or_else(|| panic!("principal {index} is not running"))
    }

    pub fn running(&self, index: usize) -> bool {
        self.nodes.get(index).is_some_and(Option::is_some)
    }

    pub fn node_id(&self, index: usize) -> distribution::types::NodeId {
        self.node(index).driver.node_id()
    }

    /// Stable public identity for a fixture principal, including one whose
    /// driver has been shut down. Used only for expected-absence observations.
    pub fn principal_id(&self, index: usize) -> distribution::types::NodeId {
        if self.running(index) {
            self.node(index).driver.node_id()
        } else {
            distribution::types::NodeId(
                *iroh::SecretKey::from_bytes(&[self.principals[index].key; 32])
                    .public()
                    .as_bytes(),
            )
        }
    }

    pub fn endpoint_addr(&self, index: usize) -> EndpointAddr {
        self.node(index).driver.endpoint_addr()
    }

    pub fn app_address(&self, index: usize) -> ActorAddress {
        // Frames addressed to the peer mailbox are routed by wire type tag to
        // the registered application actor.
        crate::iroh_driver::fuzz_seam::self_peer_addr(&self.node(index).driver)
    }

    pub fn restart_same(&mut self, index: usize) -> Result<(), Failure> {
        let spec = self.principals[index].clone();
        let install = self.installed[index];
        if let Some(old) = self.nodes[index].take() {
            old.driver.shutdown();
        }
        self.nodes[index] = Some(Node::start(spec.key, install)?);
        self.apply_auth()
    }

    pub fn replace_identity(&mut self, index: usize, key: u8) -> Result<(), Failure> {
        let mut spec = self.principals[index].clone();
        spec.key = key;
        self.principals[index] = spec.clone();
        let install = self.installed[index];
        if let Some(old) = self.nodes[index].take() {
            old.driver.shutdown();
        }
        self.nodes[index] = Some(Node::start(spec.key, install)?);
        self.apply_auth()
    }

    pub fn shutdown(&mut self, index: usize) {
        if let Some(node) = self.nodes[index].take() {
            node.driver.shutdown();
        }
    }

    pub fn wait_generation(
        &self,
        from: usize,
        peer: usize,
        timeout: Duration,
    ) -> Option<u64> {
        let observer = self.node(from).driver.connection_observer();
        let peer_id = self.node_id(peer);
        let mut generation = None;
        support::wait_until(timeout, || {
            generation = observer.generation(&peer_id);
            generation.is_some()
        });
        generation
    }

    pub fn generation(&self, from: usize, peer: usize) -> Option<u64> {
        crate::iroh_driver::fuzz_seam::current_generation(
            &self.node(from).driver,
            &self.principal_id(peer),
        )
    }

    pub fn wait_no_generation(
        &self,
        from: usize,
        peer: usize,
        timeout: Duration,
    ) -> bool {
        let peer_id = self.principal_id(peer);
        support::wait_until(timeout, || {
            crate::iroh_driver::fuzz_seam::current_generation(&self.node(from).driver, &peer_id)
                .is_none()
        })
    }

    pub fn wait_cluster_member(&self, node: usize, peer: usize, timeout: Duration) -> bool {
        let peer_id = self.principal_id(peer);
        support::wait_until(timeout, || {
            crate::iroh_driver::fuzz_seam::known_cluster_peers(&self.node(node).driver)
                .contains(&peer_id)
        })
    }

    pub fn cluster_peers(&self, node: usize) -> Vec<[u8; 32]> {
        crate::iroh_driver::fuzz_seam::known_cluster_peers(&self.node(node).driver)
            .into_iter()
            .map(|peer| peer.0)
            .collect()
    }

    pub fn close_current(&self, from: usize, peer: usize) -> bool {
        let peer_id = self.node_id(peer);
        crate::iroh_driver::fuzz_seam::close_current(&self.node(from).driver, &peer_id)
    }

    pub fn inject_evict(&self, from: usize, peer: usize, generation: u64) {
        crate::iroh_driver::fuzz_seam::inject_evict(
            &self.node(from).driver,
            self.node_id(peer),
            generation,
        );
    }

    pub fn join(&self, from: usize, to: usize) {
        self.node(from)
            .driver
            .join(&[self.endpoint_addr(to)]);
    }

    pub fn connect(&self, from: usize, to: usize) {
        self.node(from)
            .driver
            .connect_peer(self.endpoint_addr(to));
    }

    pub fn send_outbox(&self, from: usize, to: usize, token: u64) {
        // An application that addresses a peer by its actor mailbox has a
        // routable peer address. Dial actor-only first; the outbox frame then
        // rides the ordinary bounded retry path instead of a key-only dial.
        self.node(from)
            .driver
            .connect_peer(self.endpoint_addr(to));
        // Establish the actor-only connection before enqueueing; the fixture
        // does not model an application that drops a frame during dial.
        let _ = support::wait_until(Duration::from_secs(2), || {
            self.generation(from, to).is_some()
        });
        let target = self.app_address(to);
        let frame = OutFrame {
            to: self.node_id(to),
            dest: target,
            type_tag: Application::type_tag().to_owned(),
            payload: serde_json::to_vec(&Application(token)).expect("encode application"),
        };
        crate::iroh_driver::fuzz_seam::enqueue_outbox(&self.node(from).driver, frame);
    }

    pub fn send_gossip(&self, from: usize, to: usize, token: u64) {
        let payload = serde_json::to_vec(&Application(token)).expect("encode application");
        self.node(from).driver.send_tagged_gossip(
            self.endpoint_addr(to),
            Application::type_tag().as_bytes(),
            payload,
        );
    }

    pub fn withhold_outbox(&self, from: usize, to: usize, token: u64) {
        let frame = OutFrame {
            to: self.node_id(to),
            dest: self.app_address(to),
            type_tag: Application::type_tag().to_owned(),
            payload: serde_json::to_vec(&Application(token)).expect("encode application"),
        };
        crate::iroh_driver::fuzz_seam::enqueue_pending(&self.node(from).driver, [frame]);
    }

    pub fn dial_failed(&self, node: usize, peer: usize) {
        crate::iroh_driver::fuzz_seam::bridge_dial_failed(
            &self.node(node).driver,
            self.node_id(peer),
        );
    }

    pub fn install(&mut self, node: usize) {
        self.node_mut(node).install();
    }

    pub fn pending_len(&self, node: usize) -> usize {
        crate::iroh_driver::fuzz_seam::pending_len(&self.node(node).driver)
    }

    pub fn wait_delivery(&mut self, node: usize, token: u64, timeout: Duration) -> bool {
        self.node_mut(node).wait_delivery(token, timeout)
    }

    pub fn no_delivery(&mut self, node: usize, timeout: Duration) -> bool {
        self.node_mut(node).no_delivery_for(timeout)
    }

    pub fn extra_deliveries(&mut self, node: usize) -> Vec<u64> {
        self.node_mut(node).take_extra_deliveries()
    }

    pub fn wait_join(&mut self, node: usize, from: usize, timeout: Duration) -> bool {
        let from = self.node_id(from).0;
        self.node_mut(node).wait_join(from, timeout)
    }
}
