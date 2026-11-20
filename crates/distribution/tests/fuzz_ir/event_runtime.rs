use super::*;

fn failure(invariant: &str, detail: impl std::fmt::Display) -> crate::Failure {
    crate::Failure::new(format!("event.{invariant}"), detail.to_string())
}
fn product<T, E: std::fmt::Display>(result: Result<T, E>) -> Result<T, crate::Failure> {
    result.map_err(|error| failure("product_execution", error))
}

#[derive(Default)]
struct Bound(Mutex<HashSet<ActorAddress>>);
impl RouteBinder for Bound {
    fn ensure_routable(&self, actor: ActorAddress) {
        self.0.lock().insert(actor);
    }
    fn remove_route(&self, actor: &ActorAddress) {
        self.0.lock().remove(actor);
    }
}

struct SutNode {
    rt: Runtime,
    backend: SteppingBackend,
    directory: ActorAddress,
    registry: ActorAddress,
    metadata: ActorAddress,
    claims: DirectoryClaims,
    routes: RouteView,
    names: RegistryView,
    relays: RelayMirror,
    bound: Arc<Bound>,
    outbox: Outbox,
    _engine: Engine,
}

impl SutNode {
    fn new(
        at: Node,
        ids: [NodeId; NODES],
        ack_log: Arc<Mutex<Vec<AckEmission>>>,
    ) -> Result<Self, crate::Failure> {
        let parts = RuntimeParts::new(RuntimeConfig::default())
            .with_extension(Arc::new(StdExtension::new()));
        let rt = parts.runtime().clone();
        let router = Arc::new(TransportRouter::new());
        rt.set_remote_sink(Arc::new(CodecRemoteSink::new(
            Arc::new(actor_codec_registry()),
            router.clone(),
        )));
        let backend = SteppingBackend::new();
        let engine = product(Engine::new(parts, backend.clone()))?;
        let outbox = Outbox::default();
        let peers = Arc::new(OutboxPeerDirectory::new(router, outbox.clone()));
        let routes = Arc::new(RwLock::new(HashMap::new()));
        let relays = Arc::new(RwLock::new(HashMap::new()));
        let names = Arc::new(RwLock::new(Default::default()));
        let bound = Arc::new(Bound::default());
        let directory = DirectoryActor::new(
            ids[at as usize],
            peers.clone(),
            routes.clone(),
            bound.clone(),
        )
        .with_event_dissemination();
        let claims = directory.claims();
        let directory = product(rt.spawn(directory))?;
        let registry = product(
            rt.spawn(
                RegistryActor::new(ids[at as usize], RegistryConfig::default(), peers.clone())
                    .with_event_dissemination()
                    .with_view(names.clone()),
            ),
        )?;
        let metadata = product(
            rt.spawn(
                MetadataActor::new(ids[at as usize], 3, peers, relays.clone())
                    .with_event_dissemination(),
            ),
        )?;
        let observed_outbox = Arc::downgrade(&outbox);
        let observed_routes = routes.clone();
        let observed_bound = bound.clone();
        outbox.set_wake(Arc::new(move || {
            let Some(outbox) = observed_outbox.upgrade() else {
                return;
            };
            let frames = outbox.lock().unwrap();
            let Some(frame) = frames.last() else {
                return;
            };
            if frame.type_tag != DirectoryRouteAck::type_tag() {
                return;
            }
            if let Ok(ack) = serde_json::from_slice::<DirectoryRouteAck>(&frame.payload) {
                ack_log.lock().push(AckEmission {
                    from: at,
                    to: ids
                        .iter()
                        .position(|id| *id == frame.to)
                        .map_or(u8::MAX, |i| i as Node),
                    actor: ack.actor,
                    generation: ack.generation,
                    attempt: ack.attempt,
                    published: ack.from == ids[at as usize]
                        && observed_routes.read().unwrap().get(&ack.actor) == Some(&frame.to),
                    bound: observed_bound.0.lock().contains(&ack.actor),
                });
            }
        }));
        Ok(Self {
            rt,
            backend,
            directory,
            registry,
            metadata,
            claims,
            routes,
            names,
            relays,
            bound,
            outbox,
            _engine: engine,
        })
    }
    fn address(&self, service: Service) -> ActorAddress {
        match service {
            Service::Directory => self.directory,
            Service::Registry => self.registry,
            Service::Metadata => self.metadata,
        }
    }
    fn directory(&self, message: DirectoryIn) -> Result<(), crate::Failure> {
        product(self.rt.send_to(self.directory, message))?;
        self.backend.step();
        Ok(())
    }
    fn registry(&self, message: RegistryIn) -> Result<(), crate::Failure> {
        product(self.rt.send_to(self.registry, message))?;
        self.backend.step();
        Ok(())
    }
    fn metadata(&self, message: MetadataIn) -> Result<(), crate::Failure> {
        product(self.rt.send_to(self.metadata, message))?;
        self.backend.step();
        Ok(())
    }
}

type Watch = dyn Fn() + Send + Sync;
type Completion = dyn Fn(Result<(), ()>) + Send + Sync;
enum OwnedCallback {
    Watch(Arc<Watch>),
    Completion(Arc<Completion>),
}
enum WeakCallback {
    Watch(std::sync::Weak<Watch>),
    Completion(std::sync::Weak<Completion>),
}
struct CallbackSlot {
    owner: Option<OwnedCallback>,
    weak: WeakCallback,
}

struct Sut {
    keys: [Keypair; NODES],
    ids: [NodeId; NODES],
    nodes: Vec<SutNode>,
    callbacks: BTreeMap<Callback, CallbackSlot>,
    counts: Arc<Mutex<BTreeMap<Callback, CallbackCounts>>>,
    ack_log: Arc<Mutex<Vec<AckEmission>>>,
    frames: BTreeMap<FrameId, (Node, OutFrame)>,
}

fn application_tag() -> &'static str {
    "distribution::fuzz_ir::Application"
}

impl Sut {
    fn new() -> Result<Self, crate::Failure> {
        let keys = keys();
        let ids = std::array::from_fn(|i| keys[i].node_id());
        let ack_log = Arc::new(Mutex::new(Vec::new()));
        let nodes = (0..NODES as Node)
            .map(|at| SutNode::new(at, ids, ack_log.clone()))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            keys,
            ids,
            nodes,
            callbacks: BTreeMap::new(),
            counts: Arc::new(Mutex::new(BTreeMap::new())),
            ack_log,
            frames: BTreeMap::new(),
        })
    }
    fn node_id(&self, id: NodeId) -> Result<Node, crate::Failure> {
        self.ids
            .iter()
            .position(|known| *known == id)
            .map(|i| i as Node)
            .ok_or_else(|| failure("fixture_identity", format!("unknown node {id:?}")))
    }
    fn actor_id(&self, address: ActorAddress) -> Result<Actor, crate::Failure> {
        (0..ACTORS as Actor)
            .find(|id| actor(*id) == address)
            .ok_or_else(|| failure("fixture_identity", format!("unknown actor {address:?}")))
    }
    fn sign(&self, claim: Claim) -> DirectoryEntry {
        let (signer, signed) = match claim.tamper {
            Some(Tamper::Host { signer }) => (signer, claim.generation),
            Some(Tamper::Generation { signed }) => (claim.owner, signed),
            None => (claim.owner, claim.generation),
        };
        let mut entry = self.keys[signer as usize].sign_directory_entry(actor(claim.actor), signed);
        entry.node_id = self.ids[claim.owner as usize];
        entry.generation = claim.generation;
        entry
    }
    fn claim(&self, entry: DirectoryEntry) -> Result<Claim, crate::Failure> {
        let claim = Claim {
            actor: self.actor_id(entry.actor_addr)?,
            owner: self.node_id(entry.node_id)?,
            generation: entry.generation,
            tamper: None,
        };
        // Compare with fixture-authored bytes, not a production verify/winner API.
        if product(serde_json::to_vec(&entry))? != product(serde_json::to_vec(&self.sign(claim)))? {
            return Err(failure(
                "claim_provenance",
                "outbound claim was not authored by its advertised owner",
            ));
        }
        Ok(claim)
    }
    fn name(&self, entry: RegistryEntry) -> Result<NameRecord, crate::Failure> {
        if entry.name != NAME {
            return Err(failure("name_identity", entry.name));
        }
        Ok(NameRecord {
            actor: if entry.actor_addr == ActorAddress([0; 32]) {
                None
            } else {
                Some(self.actor_id(entry.actor_addr)?)
            },
            owner: self.node_id(entry.node_id)?,
            timestamp: entry.timestamp,
            generation: entry.generation,
            tombstone: entry.tombstone,
        })
    }
    fn metadata(&self, entry: NodeMetadataEntry) -> Result<MetadataRecord, crate::Failure> {
        Ok(MetadataRecord {
            owner: self.node_id(entry.node_id)?,
            generation: entry.generation,
            relay: entry.relay_url,
            name: entry.node_name,
        })
    }
    fn decode(&self, from: Node, frame: &OutFrame) -> Result<Frame, crate::Failure> {
        let to = self.node_id(frame.to)?;
        let body = if frame.type_tag == DirectoryGossip::type_tag() {
            let message: DirectoryGossip = product(serde_json::from_slice(&frame.payload))?;
            Body::Claims(
                message
                    .claims
                    .into_iter()
                    .map(|c| self.claim(c))
                    .collect::<Result<_, _>>()?,
            )
        } else if frame.type_tag == DirectoryRouteOffer::type_tag() {
            let message: DirectoryRouteOffer = product(serde_json::from_slice(&frame.payload))?;
            Body::Offer {
                claim: self.claim(message.claim)?,
                attempt: message.attempt,
            }
        } else if frame.type_tag == DirectoryRouteAck::type_tag() {
            let message: DirectoryRouteAck = product(serde_json::from_slice(&frame.payload))?;
            Body::Ack {
                from: self.node_id(message.from)?,
                actor: self.actor_id(message.actor)?,
                generation: message.generation,
                attempt: message.attempt,
            }
        } else if frame.type_tag == RegistryGossip::type_tag() {
            let message: RegistryGossip = product(serde_json::from_slice(&frame.payload))?;
            if message.delivery.is_some() {
                return Err(failure(
                    "unexpected_registry_delivery",
                    "ordinary gossip became a directed acknowledgment",
                ));
            }
            Body::Names(
                message
                    .entries
                    .into_iter()
                    .map(|e| self.name(e))
                    .collect::<Result<_, _>>()?,
            )
        } else if frame.type_tag == MetadataGossip::type_tag() {
            let message: MetadataGossip = product(serde_json::from_slice(&frame.payload))?;
            Body::Metadata(
                message
                    .entries
                    .into_iter()
                    .map(|e| self.metadata(e))
                    .collect::<Result<_, _>>()?,
            )
        } else {
            return Err(failure("unexpected_wire_protocol", &frame.type_tag));
        };
        let mut result = Frame { from, to, body };
        canonicalize(std::slice::from_mut(&mut result));
        Ok(result)
    }
    fn collect(&mut self, instruction: Id) -> Result<Vec<Frame>, crate::Failure> {
        let mut emitted = Vec::new();
        for (from, node) in self.nodes.iter().enumerate() {
            for raw in node.outbox.lock().unwrap().drain(..) {
                emitted.push((self.decode(from as Node, &raw)?, raw));
            }
        }
        emitted.sort_by(|a, b| a.0.cmp(&b.0));
        if emitted.len() > 32 {
            return Err(failure(
                "bounded_egress",
                "more than 32 frames from one instruction",
            ));
        }
        let mut frames = Vec::new();
        for (slot, (frame, raw)) in emitted.into_iter().enumerate() {
            self.frames.insert(
                FrameId {
                    producer: instruction,
                    slot: slot as u8,
                    kind: frame.body.kind(),
                    to: frame.to,
                },
                (frame.to, raw),
            );
            frames.push(frame);
        }
        Ok(frames)
    }
    fn snapshot(&self, at: Node) -> Result<Snapshot, crate::Failure> {
        let node = &self.nodes[at as usize];
        let view = node.routes.read().unwrap();
        if view.len() > ACTORS || node.bound.0.lock().len() > ACTORS {
            return Err(failure(
                "route_domain",
                "unexpected additional routable actors",
            ));
        }
        let routes = (0..ACTORS as Actor)
            .map(|a| {
                view.get(&actor(a))
                    .copied()
                    .map(|id| self.node_id(id))
                    .transpose()
            })
            .collect::<Result<_, _>>()?;
        let claims = (0..ACTORS as Actor)
            .map(|a| {
                node.claims
                    .location(&actor(a))
                    .map(|(id, generation)| self.node_id(id).map(|id| (id, generation)))
                    .transpose()
            })
            .collect::<Result<_, _>>()?;
        let mut bound = node
            .bound
            .0
            .lock()
            .iter()
            .map(|a| self.actor_id(*a))
            .collect::<Result<Vec<_>, _>>()?;
        bound.sort();
        let names = node.names.read().unwrap();
        if names.entries.len() > 1
            || names.size != names.entries.len()
            || names.tombstones != names.entries.iter().filter(|e| e.tombstone).count()
        {
            return Err(failure(
                "name_snapshot",
                format!("incoherent registry snapshot {names:?}"),
            ));
        }
        let name = names
            .entries
            .first()
            .map(|e| {
                self.name(RegistryEntry {
                    name: e.name.clone(),
                    actor_addr: e.actor_addr,
                    node_id: e.node_id,
                    timestamp: e.timestamp,
                    generation: e.generation,
                    tombstone: e.tombstone,
                })
            })
            .transpose()?;
        let relays = node.relays.read().unwrap();
        if relays.len() > NODES {
            return Err(failure("metadata_domain", "unexpected metadata owner"));
        }
        let relays = self.ids.iter().map(|id| relays.get(id).cloned()).collect();
        Ok(Snapshot {
            at,
            claims,
            routes,
            bound,
            name,
            relays,
        })
    }
    fn perform(
        &mut self,
        instruction: &Instruction,
        model: &Model,
        observations: &mut Observation,
    ) -> Result<(), crate::Failure> {
        match &instruction.op {
            Op::Connect { .. } | Op::Disconnect { .. } => {
                observations
                    .source_events
                    .push((instruction.id, model.events[&instruction.id]));
            }
            Op::DeliverMembership {
                at,
                observer,
                event,
            } => {
                let event = model.events[event];
                let change = MembershipChanged {
                    node_id: self.ids[event.peer as usize],
                    incarnation: event.generation,
                    state: if event.dead {
                        MemberState::Dead
                    } else {
                        MemberState::Alive
                    },
                };
                let node = &self.nodes[*at as usize];
                match observer {
                    Service::Directory => node.directory(DirectoryIn::Membership(change))?,
                    Service::Registry => node.registry(RegistryIn::Membership(change))?,
                    Service::Metadata => node.metadata(MetadataIn::Membership(change))?,
                }
            }
            Op::RegisterClaim { at, claim } => {
                self.nodes[*at as usize].directory(DirectoryIn::Register(self.sign(*claim)))?
            }
            Op::NewCallback { callback, kind } => {
                let id = *callback;
                self.counts.lock().insert(id, CallbackCounts::default());
                let counts = self.counts.clone();
                let (owner, weak) = match kind {
                    CallbackKind::Watch => {
                        let callback: Arc<Watch> = Arc::new(move || {
                            counts.lock().get_mut(&id).unwrap().wakes += 1;
                        });
                        let weak = WeakCallback::Watch(Arc::downgrade(&callback));
                        (OwnedCallback::Watch(callback), weak)
                    }
                    CallbackKind::Completion => {
                        let callback: Arc<Completion> = Arc::new(move |result| {
                            counts
                                .lock()
                                .get_mut(&id)
                                .unwrap()
                                .completions
                                .push(result.is_ok());
                        });
                        let weak = WeakCallback::Completion(Arc::downgrade(&callback));
                        (OwnedCallback::Completion(callback), weak)
                    }
                };
                self.callbacks.insert(
                    id,
                    CallbackSlot {
                        owner: Some(owner),
                        weak,
                    },
                );
            }
            Op::WatchRoutes { at, callback } => {
                let WeakCallback::Watch(changed) = &self.callbacks[callback].weak else {
                    unreachable!("validated callback type")
                };
                self.nodes[*at as usize].directory(DirectoryIn::WatchRoutes {
                    changed: changed.clone(),
                })?;
            }
            Op::DropCallback { callback } => {
                if let Some(owner) = self.callbacks.get_mut(callback).unwrap().owner.take() {
                    match owner {
                        OwnedCallback::Watch(callback) => drop(callback),
                        OwnedCallback::Completion(callback) => drop(callback),
                    }
                }
            }
            Op::EnsureRoute {
                at,
                claim,
                peer,
                attempt,
                callback,
            } => {
                let WeakCallback::Completion(completed) = &self.callbacks[callback].weak else {
                    unreachable!("validated callback type")
                };
                self.nodes[*at as usize].directory(DirectoryIn::EnsureRoute {
                    claim: self.sign(*claim),
                    peer: self.ids[*peer as usize],
                    attempt: *attempt,
                    completed: completed.clone(),
                })?;
            }
            Op::Ack {
                at,
                from,
                actor: a,
                generation,
                attempt,
            } => {
                self.nodes[*at as usize].directory(DirectoryIn::RouteAck(DirectoryRouteAck {
                    from: self.ids[*from as usize],
                    actor: actor(*a),
                    generation: *generation,
                    attempt: *attempt,
                }))?;
            }
            Op::Resolve { at, actor: a } => {
                let node = &self.nodes[*at as usize];
                let inbox = product(node.rt.new_inbox::<Located>())?;
                node.directory(DirectoryIn::Resolve {
                    actor: actor(*a),
                    reply: *inbox.addr(),
                })?;
                let reply = inbox.try_recv().ok_or_else(|| {
                    failure(
                        "resolve_completion",
                        "causally stepped resolve has no reply",
                    )
                })?;
                let host = reply.host.map(|id| self.node_id(id)).transpose()?;
                observations
                    .resolutions
                    .push((instruction.id, *at, *a, host));
                if reply.actor != actor(*a)
                    || host != model.routes(*at)[*a as usize]
                    || inbox.try_recv().is_some()
                {
                    return Err(failure(
                        "resolve_route",
                        format!("resolve at {at} actor {a}: {reply:?}"),
                    ));
                }
            }
            Op::RegisterName { at, actor: a } => {
                self.nodes[*at as usize].registry(RegistryIn::RegisterName {
                    name: NAME.into(),
                    actor_addr: actor(*a),
                })?
            }
            Op::UnregisterName { at } => self.nodes[*at as usize]
                .registry(RegistryIn::UnregisterName { name: NAME.into() })?,
            Op::SetRelay { at, value } => {
                self.nodes[*at as usize].metadata(MetadataIn::SetRelayUrl {
                    url: value.map(relay),
                })?
            }
            Op::SetNodeName { at, value } => {
                self.nodes[*at as usize].metadata(MetadataIn::SetNodeName {
                    name: label(*value),
                })?
            }
            Op::SyncTo { at, peer, service } => {
                let node = &self.nodes[*at as usize];
                let peer = self.ids[*peer as usize];
                match service {
                    Service::Directory => node.directory(DirectoryIn::SyncTo { peer })?,
                    Service::Registry => node.registry(RegistryIn::SyncTo { peer })?,
                    Service::Metadata => node.metadata(MetadataIn::SyncTo { peer })?,
                }
            }
            Op::SendApplication {
                at,
                actor: a,
                payload,
            } => {
                let node = &self.nodes[*at as usize];
                let transport = RouteViewTransport::new(node.routes.clone(), node.outbox.clone());
                product(transport.send(swactor_transport::WireEnvelope {
                    dest: actor(*a),
                    type_tag: application_tag().to_owned(),
                    payload: vec![*payload],
                }))?;
                // The application route is real egress; drain exactly the frame
                // this instruction produced and compare it below.
                let frames = node.outbox.lock().unwrap().drain(..).collect::<Vec<_>>();
                let expected = model.routes(*at)[*a as usize];
                match (expected, frames.as_slice()) {
                    (None, []) => {}
                    (Some(host), [frame]) => {
                        if frame.to != self.ids[host as usize] || frame.dest != actor(*a) {
                            return Err(failure(
                                "route_use",
                                format!(
                                    "application routed to {}/{:?}, expected host {host} actor {:?}",
                                    frame.to,
                                    frame.dest,
                                    actor(*a)
                                ),
                            ));
                        }
                        observations.applications.push(ApplicationEmission {
                            instruction: instruction.id,
                            at: *at,
                            actor: *a,
                            host,
                            payload: *payload,
                        });
                    }
                    (None, frames) => {
                        return Err(failure(
                            "route_use",
                            format!("unroutable application produced {} frames", frames.len()),
                        ));
                    }
                    (Some(host), []) => {
                        return Err(failure(
                            "route_use",
                            format!("published route to {host} produced no application frame"),
                        ));
                    }
                    (Some(host), frames) => {
                        return Err(failure(
                            "route_use",
                            format!("published route to {host} produced {} frames", frames.len()),
                        ));
                    }
                }
            }
            Op::DeliverFrame { frame } | Op::ReplayFrame { frame } => {
                let (at, raw) = self
                    .frames
                    .get(frame)
                    .ok_or_else(|| failure("frame_capture", format!("missing {frame:?}")))?;
                let body = &model.frames[frame].frame.body;
                let node = &self.nodes[*at as usize];
                let decoded = product(actor_codec_registry().decode(&raw.type_tag, &raw.payload))?;
                product(node.rt.deliver_raw(node.address(body.service()), decoded))?;
                node.backend.step();
            }
            Op::DropFrame { frame } => {
                self.frames.remove(frame);
            }
            Op::StepActors { at, budget } => {
                for _ in 0..*budget {
                    self.nodes[*at as usize].backend.step();
                }
            }
            Op::Observe { .. } => {}
        }
        Ok(())
    }
}

// This oracle also accepts deliberately inconsistent *observations* in the
// regression below; the production runtime is never replaced or patched.
fn check_snapshot(expected: &Snapshot, actual: &Snapshot) -> Result<(), crate::Failure> {
    for (same, invariant) in [
        (expected.claims == actual.claims, "claim_winner"),
        (expected.routes == actual.routes, "published_routes"),
        (expected.bound == actual.bound, "bound_routes"),
        (expected.name == actual.name, "name_tombstones"),
        (expected.relays == actual.relays, "metadata_reachability"),
    ] {
        if !same {
            return Err(failure(
                invariant,
                format!(
                    "node {}: expected {expected:?}; observed {actual:?}",
                    actual.at
                ),
            ));
        }
    }
    Ok(())
}

impl Case {
    /// Independent route-use oracle over recorded application emissions. The
    /// production route view is not consulted here; the model's published route
    /// is the expected host.
    pub(super) fn check_applications(
        &self,
        observation: &Observation,
    ) -> Result<(), crate::Failure> {
        let mut model = Model::new();
        let mut seen = 0;
        for instruction in &self.instructions {
            model
                .apply(instruction)
                .map_err(|error| failure("invalid_case", error))?;
            if let Op::SendApplication {
                at,
                actor: a,
                payload,
            } = instruction.op
            {
                let expected = model.routes(at)[a as usize];
                match (expected, observation.applications.get(seen)) {
                    (None, None) => {}
                    (Some(host), Some(app))
                        if app.instruction == instruction.id
                            && app.at == at
                            && app.actor == a
                            && app.host == host
                            && app.payload == payload => {}
                    (expected, actual) => {
                        return Err(failure(
                            "route_use",
                            format!(
                                "application {seen}: expected host {expected:?}, recorded {actual:?}"
                            ),
                        ));
                    }
                }
                seen += 1;
            }
        }
        if seen != observation.applications.len() {
            return Err(failure(
                "route_use",
                format!(
                    "recorded {} application emissions, expected {seen}",
                    observation.applications.len()
                ),
            ));
        }
        Ok(())
    }

    pub(super) fn run(&self, observation: &mut Observation) -> Result<(), crate::Failure> {
        let mut sut = Sut::new()?;
        let mut model = Model::new();
        for instruction in &self.instructions {
            let expected_frames = model
                .apply(instruction)
                .map_err(|e| failure("invalid_case", e))?;
            sut.perform(instruction, &model, observation)?;
            let actual_frames = sut.collect(instruction.id)?;
            let snapshots = (0..NODES as Node)
                .map(|at| sut.snapshot(at))
                .collect::<Result<Vec<_>, _>>()?;
            let counts = sut.counts.lock().clone();
            observation
                .ack_emissions
                .extend(sut.ack_log.lock().drain(..));
            observation.emissions.push(Emission {
                instruction: instruction.id,
                frames: actual_frames,
            });
            observation.checkpoints.push(Checkpoint {
                instruction: instruction.id,
                state: snapshots,
                callbacks: counts,
            });
            let actual_frames = &observation.emissions.last().unwrap().frames;
            let checkpoint = observation.checkpoints.last().unwrap();
            if actual_frames != &expected_frames {
                return Err(failure(
                    "outbound_frames",
                    format!(
                        "instruction {}: expected {expected_frames:?}; observed {actual_frames:?}",
                        instruction.id
                    ),
                ));
            }
            if let Some(ack) = observation
                .ack_emissions
                .iter()
                .find(|ack| !ack.published || !ack.bound)
            {
                return Err(failure(
                    "ack_after_binding",
                    format!("ACK emitted before installation: {ack:?}"),
                ));
            }
            for actual in &checkpoint.state {
                check_snapshot(&model.snapshot(actual.at), actual)?;
            }
            let counts = &checkpoint.callbacks;
            if counts != &model.counts() {
                return Err(failure(
                    "callback_lifetime_and_attempt",
                    format!(
                        "instruction {}: expected {:?}; observed {counts:?}",
                        instruction.id,
                        model.counts()
                    ),
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "event_oracle_tests.rs"]
mod tests;
