//! Small event-mode programs. A product instruction is a causal scheduling
//! barrier: only its message is outstanding when the stepping backend runs.
//! Outbound frames are a multiset, never an actor-notification FIFO. Frame slots
//! are assigned after canonicalization, so HashMap iteration cannot affect replay.
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, RwLock};

use distribution::crypto::{Keypair, KeypairExt};
use distribution::directory_actor::{DirectoryActor, DirectoryClaims, DirectoryIn, Located};
use distribution::messages::{
    DirectoryGossip, DirectoryRouteAck, DirectoryRouteOffer, MetadataGossip, RegistryGossip,
    actor_codec_registry,
};
use distribution::node_metadata::NodeMetadataEntry;
use distribution::node_metadata_actor::{MetadataActor, MetadataIn};
use distribution::registry::{RegistryConfig, RegistryEntry};
use distribution::registry_actor::{RegistryActor, RegistryIn, RegistryView};
use distribution::swim::actor::MembershipChanged;
use distribution::transport_bridge::{
    OutFrame, Outbox, OutboxPeerDirectory, RelayMirror, RouteBinder, RouteView, RouteViewTransport,
};
use distribution::types::{DirectoryEntry, MemberState, NodeId};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use swactor::actor::ActorAddress;
use swactor::runtime::{Runtime, RuntimeConfig, RuntimeParts};
use swactor::std::StdExtension;
use swactor_engine::{Engine, SteppingBackend};
use swactor_transport::{CodecRemoteSink, NetworkMessage, Transport, TransportRouter};

const NODES: usize = 2;
const ACTORS: usize = 2;
const MAX_OPS: usize = 320;
const MAX_CALLBACKS: u8 = 16;
const NAME: &str = "event-service";

type Node = u8;
type Actor = u8;
type Callback = u8;
type Id = u16;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
enum Service {
    Directory,
    Registry,
    Metadata,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
enum Tamper {
    Generation { signed: u64 },
    Host { signer: Node },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
struct Claim {
    actor: Actor,
    owner: Node,
    generation: u64,
    tamper: Option<Tamper>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
enum CallbackKind {
    Watch,
    Completion,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
struct FrameId {
    producer: Id,
    slot: u8,
    kind: FrameKind,
    to: Node,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
enum FrameKind {
    Claims,
    Offer,
    Ack,
    Names,
    Metadata,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum Op {
    // A revision is assigned here, not when an observer receives the event.
    Connect {
        peer: Node,
    },
    Disconnect {
        connection: Id,
    },
    DeliverMembership {
        at: Node,
        observer: Service,
        event: Id,
    },
    RegisterClaim {
        at: Node,
        claim: Claim,
    },
    NewCallback {
        callback: Callback,
        kind: CallbackKind,
    },
    WatchRoutes {
        at: Node,
        callback: Callback,
    },
    DropCallback {
        callback: Callback,
    },
    EnsureRoute {
        at: Node,
        claim: Claim,
        peer: Node,
        attempt: u64,
        callback: Callback,
    },
    // Adversarial protocol inputs exercise every exact-ACK identity component.
    Ack {
        at: Node,
        from: Node,
        actor: Actor,
        generation: u64,
        attempt: u64,
    },
    Resolve {
        at: Node,
        actor: Actor,
    },
    RegisterName {
        at: Node,
        actor: Actor,
    },
    UnregisterName {
        at: Node,
    },
    SetRelay {
        at: Node,
        value: Option<u8>,
    },
    SetNodeName {
        at: Node,
        value: u8,
    },
    SyncTo {
        at: Node,
        peer: Node,
        service: Service,
    },
    SendApplication {
        at: Node,
        actor: Actor,
        payload: u8,
    },
    DeliverFrame {
        frame: FrameId,
    },
    ReplayFrame {
        frame: FrameId,
    },
    DropFrame {
        frame: FrameId,
    },
    StepActors {
        at: Node,
        budget: u8,
    },
    Observe {
        at: Node,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Instruction {
    id: Id,
    op: Op,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    instructions: Vec<Instruction>,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
struct ConnectionEvent {
    peer: Node,
    generation: u64,
    dead: bool,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq, PartialOrd, Ord)]
struct NameRecord {
    actor: Option<Actor>,
    owner: Node,
    timestamp: u64,
    generation: u64,
    tombstone: bool,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq, PartialOrd, Ord)]
struct MetadataRecord {
    owner: Node,
    generation: u64,
    relay: Option<String>,
    name: Option<String>,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq, PartialOrd, Ord)]
struct Request {
    peer: Node,
    actor: Actor,
    generation: u64,
    attempt: u64,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq, PartialOrd, Ord)]
enum Body {
    Claims(Vec<Claim>),
    Offer {
        claim: Claim,
        attempt: u64,
    },
    Ack {
        from: Node,
        actor: Actor,
        generation: u64,
        attempt: u64,
    },
    Names(Vec<NameRecord>),
    Metadata(Vec<MetadataRecord>),
}

impl Body {
    fn kind(&self) -> FrameKind {
        match self {
            Self::Claims(_) => FrameKind::Claims,
            Self::Offer { .. } => FrameKind::Offer,
            Self::Ack { .. } => FrameKind::Ack,
            Self::Names(_) => FrameKind::Names,
            Self::Metadata(_) => FrameKind::Metadata,
        }
    }
    fn service(&self) -> Service {
        match self {
            Self::Names(_) => Service::Registry,
            Self::Metadata(_) => Service::Metadata,
            _ => Service::Directory,
        }
    }
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq, PartialOrd, Ord)]
struct Frame {
    from: Node,
    to: Node,
    body: Body,
}

#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
struct CallbackCounts {
    wakes: usize,
    completions: Vec<bool>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
struct Snapshot {
    at: Node,
    claims: Vec<Option<(Node, u64)>>,
    routes: Vec<Option<Node>>,
    bound: Vec<Actor>,
    name: Option<NameRecord>,
    relays: Vec<Option<String>>,
}

#[derive(Debug, Serialize)]
struct Emission {
    instruction: Id,
    frames: Vec<Frame>,
}

#[derive(Debug, Serialize)]
struct Checkpoint {
    instruction: Id,
    state: Vec<Snapshot>,
    callbacks: BTreeMap<Callback, CallbackCounts>,
}

#[derive(Clone, Debug, Serialize)]
struct AckEmission {
    from: Node,
    to: Node,
    actor: ActorAddress,
    generation: u64,
    attempt: u64,
    published: bool,
    bound: bool,
}

#[derive(Debug, Serialize)]
struct ApplicationEmission {
    instruction: Id,
    at: Node,
    actor: Actor,
    host: Node,
    payload: u8,
}

#[derive(Debug, Default, Serialize)]
pub struct Observation {
    source_events: Vec<(Id, ConnectionEvent)>,
    emissions: Vec<Emission>,
    checkpoints: Vec<Checkpoint>,
    ack_emissions: Vec<AckEmission>,
    applications: Vec<ApplicationEmission>,
    resolutions: Vec<(Id, Node, Actor, Option<Node>)>,
}

#[derive(Clone)]
struct CallbackModel {
    kind: CallbackKind,
    alive: bool,
    watched: bool,
    counts: CallbackCounts,
}

#[derive(Clone)]
struct Pending {
    request: Request,
    callback: Callback,
    settled: bool,
}

#[derive(Clone, Default)]
struct NodeModel {
    versions: BTreeMap<(Service, Node), (u64, bool)>,
    claims: [Option<Claim>; ACTORS],
    watchers: Vec<Callback>,
    offers: BTreeSet<Request>,
    attempts: BTreeMap<Actor, Pending>,
    name: Option<NameRecord>,
    clock: u64,
    metadata: [Option<MetadataRecord>; NODES],
}

#[derive(Clone)]
struct RecordedFrame {
    frame: Frame,
    delivered: bool,
    dropped: bool,
}

#[derive(Clone)]
struct Model {
    ids: [NodeId; NODES],
    nodes: [NodeModel; NODES],
    revisions: [u64; NODES],
    events: BTreeMap<Id, ConnectionEvent>,
    closed: BTreeSet<Id>,
    callbacks: BTreeMap<Callback, CallbackModel>,
    frames: BTreeMap<FrameId, RecordedFrame>,
}

fn keys() -> [Keypair; NODES] {
    [
        Keypair::from_bytes(&[71; 32]),
        Keypair::from_bytes(&[72; 32]),
    ]
}
fn actor(id: Actor) -> ActorAddress {
    ActorAddress([111 + id; 32])
}
fn relay(value: u8) -> String {
    format!("https://relay-{value}.invalid")
}
fn label(value: u8) -> String {
    format!("event-node-{value}")
}

impl Model {
    fn new() -> Self {
        static IDS: std::sync::LazyLock<[NodeId; NODES]> =
            std::sync::LazyLock::new(|| keys().map(|key| key.node_id()));
        let ids = *IDS;
        Self {
            ids,
            nodes: std::array::from_fn(|_| NodeModel::default()),
            revisions: [0; NODES],
            events: BTreeMap::new(),
            closed: BTreeSet::new(),
            callbacks: BTreeMap::new(),
            frames: BTreeMap::new(),
        }
    }
    fn live(&self, at: Node, service: Service, peer: Node) -> bool {
        self.nodes[at as usize]
            .versions
            .get(&(service, peer))
            .is_some_and(|v| !v.1)
    }
    fn routes(&self, at: Node) -> Vec<Option<Node>> {
        self.nodes[at as usize]
            .claims
            .iter()
            .map(|claim| {
                claim.and_then(|c| {
                    (c.owner == at || self.live(at, Service::Directory, c.owner)).then_some(c.owner)
                })
            })
            .collect()
    }
    fn snapshot(&self, at: Node) -> Snapshot {
        let n = &self.nodes[at as usize];
        let routes = self.routes(at);
        Snapshot {
            at,
            claims: n
                .claims
                .iter()
                .map(|c| c.map(|c| (c.owner, c.generation)))
                .collect(),
            bound: routes
                .iter()
                .enumerate()
                .filter_map(|(a, owner)| owner.filter(|o| *o != at).map(|_| a as Actor))
                .collect(),
            routes,
            name: n.name.clone(),
            relays: n
                .metadata
                .iter()
                .enumerate()
                .map(|(peer, value)| {
                    let dead = n
                        .versions
                        .get(&(Service::Metadata, peer as Node))
                        .is_some_and(|v| v.1);
                    if dead {
                        None
                    } else {
                        value.as_ref().and_then(|v| v.relay.clone())
                    }
                })
                .collect(),
        }
    }
    fn counts(&self) -> BTreeMap<Callback, CallbackCounts> {
        self.callbacks
            .iter()
            .map(|(&id, cb)| (id, cb.counts.clone()))
            .collect()
    }
    fn emit(&self, at: Node, service: Service, body: Body, out: &mut Vec<Frame>) {
        for to in 0..NODES as Node {
            if to != at && self.live(at, service, to) {
                out.push(Frame {
                    from: at,
                    to,
                    body: body.clone(),
                });
            }
        }
    }
    fn merge_claim(&mut self, at: Node, claim: Claim) -> bool {
        if claim.tamper.is_some() {
            return false;
        }
        let winner = &mut self.nodes[at as usize].claims[claim.actor as usize];
        if winner.is_none_or(|old| {
            (claim.generation, self.ids[claim.owner as usize])
                > (old.generation, self.ids[old.owner as usize])
        }) {
            *winner = Some(claim);
            true
        } else {
            false
        }
    }
    fn publish(
        &mut self,
        at: Node,
        old_routes: Vec<Option<Node>>,
        claims_changed: bool,
        out: &mut Vec<Frame>,
    ) {
        let routes = self.routes(at);
        let pending = self.nodes[at as usize]
            .offers
            .iter()
            .copied()
            .collect::<Vec<_>>();
        for request in pending {
            let winner = self.nodes[at as usize].claims[request.actor as usize];
            if !winner
                .is_some_and(|c| c.owner == request.peer && c.generation == request.generation)
            {
                self.nodes[at as usize].offers.remove(&request);
            } else if request.peer != at && routes[request.actor as usize] == Some(request.peer) {
                out.push(Frame {
                    from: at,
                    to: request.peer,
                    body: Body::Ack {
                        from: at,
                        actor: request.actor,
                        generation: request.generation,
                        attempt: request.attempt,
                    },
                });
                self.nodes[at as usize].offers.remove(&request);
            }
        }
        if old_routes != routes || claims_changed {
            for callback in &self.nodes[at as usize].watchers {
                let cb = self.callbacks.get_mut(callback).unwrap();
                if cb.alive {
                    cb.counts.wakes += 1;
                }
            }
        }
    }
    fn claims(&mut self, at: Node, claims: &[Claim], out: &mut Vec<Frame>) {
        let old = self.routes(at);
        let mut changed = BTreeMap::new();
        for &claim in claims {
            if self.merge_claim(at, claim) {
                changed.insert(claim.actor, claim);
            }
        }
        self.publish(at, old, !changed.is_empty(), out);
        if !changed.is_empty() {
            self.emit(
                at,
                Service::Directory,
                Body::Claims(changed.into_values().collect()),
                out,
            );
        }
    }
    fn merge_name(&mut self, at: Node, entry: NameRecord) -> bool {
        let n = &mut self.nodes[at as usize];
        let order = |r: &NameRecord| (r.timestamp, r.generation, self.ids[r.owner as usize]);
        if n.name
            .as_ref()
            .is_some_and(|old| order(&entry) <= order(old))
        {
            return false;
        }
        n.clock = n.clock.max(entry.timestamp + 1);
        n.name = Some(entry);
        true
    }
    fn change_name(
        &mut self,
        at: Node,
        owner: Node,
        a: Option<Actor>,
        tombstone: bool,
        out: &mut Vec<Frame>,
    ) {
        let n = &mut self.nodes[at as usize];
        n.clock += 1;
        let record = NameRecord {
            actor: a,
            owner,
            timestamp: n.clock,
            generation: n.name.as_ref().map_or(1, |v| v.generation + 1),
            tombstone,
        };
        self.merge_name(at, record.clone());
        self.emit(at, Service::Registry, Body::Names(vec![record]), out);
    }
    fn set_metadata(
        &mut self,
        at: Node,
        relay_value: Option<Option<String>>,
        name_value: Option<String>,
        out: &mut Vec<Frame>,
    ) {
        let n = &mut self.nodes[at as usize];
        let old = n.metadata[at as usize].clone();
        let mut record = old.unwrap_or(MetadataRecord {
            owner: at,
            generation: 0,
            relay: None,
            name: None,
        });
        record.generation += 1;
        if let Some(value) = relay_value {
            record.relay = value;
        }
        if let Some(value) = name_value {
            record.name = Some(value);
        }
        n.metadata[at as usize] = Some(record.clone());
        self.emit(at, Service::Metadata, Body::Metadata(vec![record]), out);
    }
    fn sync(&self, at: Node, peer: Node, service: Service, out: &mut Vec<Frame>) {
        let n = &self.nodes[at as usize];
        let body = match service {
            Service::Directory => {
                let entries: Vec<_> = n.claims.iter().flatten().copied().collect();
                if entries.is_empty() {
                    return;
                }
                Body::Claims(entries)
            }
            Service::Registry => {
                let Some(entry) = &n.name else {
                    return;
                };
                Body::Names(vec![entry.clone()])
            }
            Service::Metadata => {
                let entries: Vec<_> = n.metadata.iter().flatten().cloned().collect();
                if entries.is_empty() {
                    return;
                }
                Body::Metadata(entries)
            }
        };
        out.push(Frame {
            from: at,
            to: peer,
            body,
        });
    }
    fn ack(&mut self, at: Node, request: Request) {
        let Some(pending) = self.nodes[at as usize].attempts.get_mut(&request.actor) else {
            return;
        };
        if pending.request == request && !pending.settled {
            pending.settled = true;
            let cb = self.callbacks.get_mut(&pending.callback).unwrap();
            if cb.alive {
                cb.counts.completions.push(true);
            }
        }
    }
    fn receive(&mut self, at: Node, body: &Body, out: &mut Vec<Frame>) {
        match body {
            Body::Claims(claims) => self.claims(at, claims, out),
            Body::Offer { claim, attempt } => {
                if claim.tamper.is_none() {
                    self.nodes[at as usize].offers.insert(Request {
                        peer: claim.owner,
                        actor: claim.actor,
                        generation: claim.generation,
                        attempt: *attempt,
                    });
                    self.claims(at, &[*claim], out);
                }
            }
            Body::Ack {
                from,
                actor,
                generation,
                attempt,
            } => self.ack(
                at,
                Request {
                    peer: *from,
                    actor: *actor,
                    generation: *generation,
                    attempt: *attempt,
                },
            ),
            Body::Names(entries) => {
                let changed: Vec<_> = entries
                    .iter()
                    .filter_map(|entry| self.merge_name(at, entry.clone()).then_some(entry.clone()))
                    .collect();
                if !changed.is_empty() {
                    self.emit(at, Service::Registry, Body::Names(changed), out);
                }
            }
            Body::Metadata(entries) => {
                // Only records authored by these live fixtures cross this language's wire.
                // Echoed self records cannot have a future conflicting generation.
                let mut changed = Vec::new();
                for entry in entries {
                    let old = &mut self.nodes[at as usize].metadata[entry.owner as usize];
                    if old
                        .as_ref()
                        .is_none_or(|old| entry.generation > old.generation)
                    {
                        *old = Some(entry.clone());
                        changed.push(entry.clone());
                    }
                }
                if !changed.is_empty() {
                    self.emit(at, Service::Metadata, Body::Metadata(changed), out);
                }
            }
        }
    }
    fn apply(&mut self, instruction: &Instruction) -> Result<Vec<Frame>, String> {
        let mut out = Vec::new();
        match &instruction.op {
            Op::Connect { peer } => {
                self.revisions[*peer as usize] += 1;
                self.events.insert(
                    instruction.id,
                    ConnectionEvent {
                        peer: *peer,
                        generation: self.revisions[*peer as usize],
                        dead: false,
                    },
                );
            }
            Op::Disconnect { connection } => {
                let Some(mut event) = self.events.get(connection).copied() else {
                    return Err("disconnect without source connection".into());
                };
                if event.dead || !self.closed.insert(*connection) {
                    return Err("connection already closed or not an open event".into());
                }
                event.dead = true;
                self.events.insert(instruction.id, event);
            }
            Op::DeliverMembership {
                at,
                observer,
                event,
            } => {
                let event = *self
                    .events
                    .get(event)
                    .ok_or("membership before source event")?;
                if event.peer == *at {
                    return Err("self connection observation is outside fixture".into());
                }
                let n = &mut self.nodes[*at as usize];
                let next = (event.generation, event.dead);
                if n.versions
                    .get(&(*observer, event.peer))
                    .is_some_and(|old| *old >= next)
                {
                    return Ok(out);
                }
                let old_routes = self.routes(*at);
                self.nodes[*at as usize]
                    .versions
                    .insert((*observer, event.peer), next);
                match observer {
                    Service::Directory => {
                        if event.dead {
                            self.nodes[*at as usize]
                                .offers
                                .retain(|r| r.peer != event.peer);
                            self.nodes[*at as usize]
                                .attempts
                                .retain(|_, p| p.request.peer != event.peer);
                        }
                        self.publish(*at, old_routes, false, &mut out);
                    }
                    Service::Registry if event.dead => {
                        if let Some(name) = self.nodes[*at as usize].name.clone()
                            && name.owner == event.peer
                            && !name.tombstone
                        {
                            self.change_name(*at, event.peer, name.actor, true, &mut out);
                        }
                    }
                    _ => {}
                }
                if !event.dead {
                    self.sync(*at, event.peer, *observer, &mut out);
                }
            }
            Op::RegisterClaim { at, claim } => self.claims(*at, &[*claim], &mut out),
            Op::NewCallback { callback, kind } => {
                if self.callbacks.contains_key(callback) {
                    return Err("callback identity reused".into());
                }
                self.callbacks.insert(
                    *callback,
                    CallbackModel {
                        kind: *kind,
                        alive: true,
                        watched: false,
                        counts: CallbackCounts::default(),
                    },
                );
            }
            Op::WatchRoutes { at, callback } => {
                let cb = self
                    .callbacks
                    .get_mut(callback)
                    .ok_or("watch without callback")?;
                if cb.kind != CallbackKind::Watch || cb.watched {
                    return Err("callback is not an unused watcher".into());
                }
                cb.watched = true;
                if cb.alive {
                    cb.counts.wakes += 1;
                    self.nodes[*at as usize].watchers.push(*callback);
                }
            }
            Op::DropCallback { callback } => {
                let cb = self
                    .callbacks
                    .get_mut(callback)
                    .ok_or("drop before callback creation")?;
                cb.alive = false;
            }
            Op::EnsureRoute {
                at,
                claim,
                peer,
                attempt,
                callback,
            } => {
                let cb = self
                    .callbacks
                    .get(callback)
                    .ok_or("ensure without callback")?;
                if cb.kind != CallbackKind::Completion {
                    return Err("ensure uses watch callback".into());
                }
                if !cb.alive {
                    return Ok(out);
                }
                let n = &mut self.nodes[*at as usize];
                n.attempts
                    .retain(|_, pending| self.callbacks[&pending.callback].alive);
                let request = Request {
                    peer: *peer,
                    actor: claim.actor,
                    generation: claim.generation,
                    attempt: *attempt,
                };
                let invalid = claim.tamper.is_some() || claim.owner != *at;
                if let Some(pending) = n.attempts.get_mut(&claim.actor)
                    && pending.request == request
                {
                    pending.callback = *callback;
                    if invalid && !pending.settled {
                        pending.settled = true;
                        self.callbacks
                            .get_mut(callback)
                            .unwrap()
                            .counts
                            .completions
                            .push(false);
                    }
                } else {
                    n.attempts.insert(
                        claim.actor,
                        Pending {
                            request,
                            callback: *callback,
                            settled: invalid,
                        },
                    );
                    if invalid {
                        self.callbacks
                            .get_mut(callback)
                            .unwrap()
                            .counts
                            .completions
                            .push(false);
                    } else {
                        out.push(Frame {
                            from: *at,
                            to: *peer,
                            body: Body::Offer {
                                claim: *claim,
                                attempt: *attempt,
                            },
                        });
                    }
                }
            }
            Op::Ack {
                at,
                from,
                actor,
                generation,
                attempt,
            } => self.ack(
                *at,
                Request {
                    peer: *from,
                    actor: *actor,
                    generation: *generation,
                    attempt: *attempt,
                },
            ),
            Op::RegisterName { at, actor } => {
                self.change_name(*at, *at, Some(*actor), false, &mut out)
            }
            Op::UnregisterName { at } => {
                let a = self.nodes[*at as usize]
                    .name
                    .as_ref()
                    .and_then(|name| name.actor);
                self.change_name(*at, *at, a, true, &mut out);
            }
            Op::SetRelay { at, value } => {
                self.set_metadata(*at, Some(value.map(relay)), None, &mut out)
            }
            Op::SetNodeName { at, value } => {
                self.set_metadata(*at, None, Some(label(*value)), &mut out)
            }
            Op::SyncTo { at, peer, service } => self.sync(*at, *peer, *service, &mut out),
            Op::DeliverFrame { frame } | Op::ReplayFrame { frame } => {
                let record = self
                    .frames
                    .get_mut(frame)
                    .ok_or("frame producer/slot is absent")?;
                if record.dropped {
                    return Err("delivery of dropped frame".into());
                }
                if matches!(&instruction.op, Op::ReplayFrame { .. }) != record.delivered {
                    return Err("deliver must be first; replay must follow delivery".into());
                }
                record.delivered = true;
                let frame = record.frame.clone();
                self.receive(frame.to, &frame.body, &mut out);
            }
            Op::DropFrame { frame } => {
                let record = self
                    .frames
                    .get_mut(frame)
                    .ok_or("drop before frame capture")?;
                if record.delivered || record.dropped {
                    return Err("drop requires an undelivered frame".into());
                }
                record.dropped = true;
            }
            Op::Resolve { .. }
            | Op::SendApplication { .. }
            | Op::StepActors { .. }
            | Op::Observe { .. } => {}
        }
        canonicalize(&mut out);
        for (slot, frame) in out.iter().enumerate() {
            if slot >= 32 {
                return Err("frame emission bound exceeded".into());
            }
            self.frames.insert(
                FrameId {
                    producer: instruction.id,
                    slot: slot as u8,
                    kind: frame.body.kind(),
                    to: frame.to,
                },
                RecordedFrame {
                    frame: frame.clone(),
                    delivered: false,
                    dropped: false,
                },
            );
        }
        Ok(out)
    }
}

fn canonicalize(frames: &mut [Frame]) {
    for frame in frames.iter_mut() {
        match &mut frame.body {
            Body::Claims(v) => v.sort(),
            Body::Names(v) => v.sort(),
            Body::Metadata(v) => v.sort(),
            _ => {}
        }
    }
    frames.sort();
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.instructions.len() > MAX_OPS {
            return Err(format!("at most {MAX_OPS} instructions"));
        }
        let mut ids = BTreeSet::new();
        let mut model = Model::new();
        for instruction in &self.instructions {
            if !ids.insert(instruction.id) {
                return Err("duplicate instruction identity".into());
            }
            validate_op(&instruction.op)?;
            model
                .apply(instruction)
                .map_err(|e| format!("instruction {}: {e}", instruction.id))?;
        }
        Ok(())
    }
    pub fn reductions(&self) -> Vec<Self> {
        let mut result = Vec::new();
        // Stable producer IDs are never renumbered. Rejected candidates cannot
        // accidentally bind a frame/callback reference to a different producer.
        for width in [self.instructions.len() / 2, 8, 2, 1] {
            if width == 0 || width > self.instructions.len() {
                continue;
            }
            for start in (0..=self.instructions.len() - width).step_by(width) {
                let mut reduced = self.clone();
                reduced.instructions.drain(start..start + width);
                if reduced.validate().is_ok() {
                    result.push(reduced);
                }
            }
        }
        for (index, instruction) in self.instructions.iter().enumerate() {
            if let Op::StepActors { at, budget } = instruction.op
                && budget > 1
            {
                let mut reduced = self.clone();
                reduced.instructions[index].op = Op::StepActors { at, budget: 1 };
                if reduced.validate().is_ok() {
                    result.push(reduced);
                }
            }
        }
        result
    }
    pub fn execute(&self) -> Result<Observation, crate::Failure> {
        self.validate()
            .map_err(|error| crate::Failure::new("event.invalid_case", error))?;
        let mut observation = Observation::default();
        let result = self.run(&mut observation);
        match result {
            Ok(()) => Ok(observation),
            Err(error) => Err(error.with_observation(&observation)),
        }
    }
}

fn validate_op(op: &Op) -> Result<(), String> {
    let node = |n: Node| {
        if (n as usize) < NODES {
            Ok(())
        } else {
            Err("node outside fixture".to_string())
        }
    };
    let a = |a: Actor| {
        if (a as usize) < ACTORS {
            Ok(())
        } else {
            Err("actor outside fixture".to_string())
        }
    };
    let cb = |c: Callback| {
        if c < MAX_CALLBACKS {
            Ok(())
        } else {
            Err("callback outside fixture".to_string())
        }
    };
    let claim = |c: &Claim| -> Result<(), String> {
        node(c.owner)?;
        a(c.actor)?;
        if c.generation > 1024 {
            return Err("claim generation exceeds bound".into());
        }
        match c.tamper {
            Some(Tamper::Generation { signed }) if signed > 1024 || signed == c.generation => {
                return Err("invalid generation tamper".into());
            }
            Some(Tamper::Host { signer }) => {
                node(signer)?;
                if signer == c.owner {
                    return Err("host tamper must differ".into());
                }
            }
            _ => {}
        }
        Ok(())
    };
    match op {
        Op::Connect { peer } => node(*peer)?,
        Op::DeliverMembership { at, .. } | Op::UnregisterName { at } | Op::Observe { at } => {
            node(*at)?
        }
        Op::RegisterClaim { at, claim: c } => {
            node(*at)?;
            claim(c)?;
        }
        Op::NewCallback { callback, .. } | Op::DropCallback { callback } => cb(*callback)?,
        Op::WatchRoutes { at, callback } => {
            node(*at)?;
            cb(*callback)?;
        }
        Op::EnsureRoute {
            at,
            claim: c,
            peer,
            attempt,
            callback,
        } => {
            node(*at)?;
            node(*peer)?;
            claim(c)?;
            cb(*callback)?;
            if at == peer || *attempt > 4096 {
                return Err("invalid route target or attempt bound".into());
            }
        }
        Op::Ack {
            at,
            from,
            actor,
            generation,
            attempt,
        } => {
            node(*at)?;
            node(*from)?;
            a(*actor)?;
            if *generation > 1024 || *attempt > 4096 {
                return Err("ack counter bound".into());
            }
        }
        Op::Resolve { at, actor } | Op::RegisterName { at, actor } => {
            node(*at)?;
            a(*actor)?;
        }
        Op::SetRelay { at, value } => {
            node(*at)?;
            if value.is_some_and(|v| v > 3) {
                return Err("relay fixture bound".into());
            }
        }
        Op::SetNodeName { at, value } => {
            node(*at)?;
            if *value > 3 {
                return Err("label fixture bound".into());
            }
        }
        Op::SyncTo { at, peer, .. } => {
            node(*at)?;
            node(*peer)?;
            if at == peer {
                return Err("self sync outside fixture".into());
            }
        }
        Op::SendApplication { at, actor, payload } => {
            node(*at)?;
            a(*actor)?;
            if *payload == 0 {
                return Err("empty application payload outside fixture".into());
            }
        }
        Op::StepActors { at, budget } => {
            node(*at)?;
            if *budget > 4 {
                return Err("step budget exceeds bound".into());
            }
        }
        Op::Disconnect { .. }
        | Op::DeliverFrame { .. }
        | Op::ReplayFrame { .. }
        | Op::DropFrame { .. } => {}
    }
    Ok(())
}

#[path = "event_runtime.rs"]
mod execution;
#[path = "event_generate.rs"]
mod generation;

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    generation::generate(seed, count)
}
