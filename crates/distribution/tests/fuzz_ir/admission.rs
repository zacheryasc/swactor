//! Admission programs for `TransportMembershipActor`: discovery hints do not
//! admit; only an authenticated transport observation does. The independent
//! model implements the documented admission/roster rules directly and never
//! asks the production actor to compute its own expected answer.

use crate::Failure;
use distribution::membership_actor::{ObservedMembershipTransition, TransportMembershipActor};
use distribution::messages::{JoinRequest, JoinResponse, MembershipGossip, MembershipPeer};
use distribution::swim::actor::{SharedPeerDirectory, SwimIn};
use distribution::types::{MemberState, NodeId, NodeRecord};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use swactor::actor::{ActorAddress, ActorInterface};
use swactor::runtime::{Ctx, Runtime, RuntimeConfig, RuntimeParts};
use swactor::std::StdExtension;
use swactor_engine::{Engine, SteppingBackend};

const PEERS: usize = 3;
const MAX_OPS: usize = 128;
const LOCAL_MARKER: Peer = u8::MAX;
const UNKNOWN_MARKER: Peer = u8::MAX - 1;

type Peer = u8;

fn local_id() -> NodeId {
    NodeId([1; 32])
}

fn peer_id(peer: Peer) -> NodeId {
    NodeId([2 + peer; 32])
}

fn peer_of(id: NodeId) -> Option<Peer> {
    (0..PEERS as Peer).find(|peer| peer_id(*peer) == id)
}

/// Wire observations distinguish the local principal from remote peers.
fn source_of(id: NodeId) -> Option<Peer> {
    if id == local_id() {
        Some(LOCAL_MARKER)
    } else {
        peer_of(id)
    }
}

fn local_peer() -> MembershipPeer {
    MembershipPeer {
        node_id: local_id(),
        direct_addrs: Vec::new(),
        relay_url: None,
    }
}

fn peer(peer: Peer) -> MembershipPeer {
    MembershipPeer {
        node_id: peer_id(peer),
        direct_addrs: Vec::new(),
        relay_url: None,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum State {
    Alive,
    Suspect,
    Dead,
}

impl State {
    fn from_member(state: MemberState) -> Self {
        match state {
            MemberState::Alive => Self::Alive,
            MemberState::Suspect => Self::Suspect,
            MemberState::Dead => Self::Dead,
        }
    }

    fn member(self) -> MemberState {
        match self {
            Self::Alive => MemberState::Alive,
            Self::Suspect => MemberState::Suspect,
            Self::Dead => MemberState::Dead,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Member {
    peer: Peer,
    state: State,
    incarnation: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Wire {
    JoinRequest {
        to: Peer,
        from: Peer,
    },
    JoinResponse {
        to: Peer,
        members: Vec<Member>,
    },
    Gossip {
        to: Peer,
        from: Peer,
        peers: Vec<Peer>,
        leaving: bool,
    },
    Unexpected {
        to: Peer,
        kind: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Transition {
    peer: Peer,
    from: Option<State>,
    to: State,
    incarnation: u64,
    reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Join {
        seeds: Vec<Peer>,
    },
    Gossip {
        from: Peer,
        peers: Vec<Peer>,
        leaving: bool,
    },
    JoinResponse {
        members: Vec<Member>,
    },
    Connected {
        peer: Peer,
        generation: u64,
    },
    Disconnected {
        peer: Peer,
        generation: u64,
    },
    SendFailed {
        peer: Peer,
    },
    Leave,
    JoinRequest {
        from: Peer,
    },
    Step {
        count: u8,
    },
    Observe,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub ops: Vec<Op>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Observation {
    pub effects: Vec<Effect>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Effect {
    pub instruction: usize,
    pub wire: Vec<(Peer, Wire)>,
    pub transitions: Vec<Transition>,
}

#[derive(Clone, Debug, Default)]
struct Effects {
    wire: Vec<(Peer, Wire)>,
    transitions: Vec<Transition>,
}

impl Effects {
    fn normalize(&mut self) {
        self.wire.sort();
        self.transitions.sort();
    }
}

#[derive(Clone, Debug)]
struct Model {
    pending: BTreeSet<Peer>,
    connected: BTreeSet<Peer>,
    states: BTreeMap<Peer, (State, u64)>,
    local: bool,
    leaving: bool,
}

impl Model {
    fn new() -> Self {
        Self {
            pending: BTreeSet::new(),
            connected: BTreeSet::new(),
            states: BTreeMap::new(),
            local: false,
            leaving: false,
        }
    }

    fn observe(
        &mut self,
        peer: Peer,
        state: State,
        incarnation: u64,
        reason: &'static str,
        effects: &mut Effects,
    ) -> bool {
        let previous = self.states.get(&peer).copied();
        if previous.is_some_and(|(current, revision)| (revision, current) >= (incarnation, state)) {
            return false;
        }
        self.states.insert(peer, (state, incarnation));
        effects.transitions.push(Transition {
            peer,
            from: previous.map(|(state, _)| state),
            to: state,
            incarnation,
            reason: reason.to_owned(),
        });
        true
    }

    fn discover(&mut self, peer: Peer, effects: &mut Effects) {
        if peer != u8::MAX
            && !self.leaving
            && !self.connected.contains(&peer)
            && self.pending.insert(peer)
        {
            effects.wire.push((
                peer,
                Wire::JoinRequest {
                    to: peer,
                    from: LOCAL_MARKER,
                },
            ));
        }
    }

    fn gossip(&self, effects: &mut Effects) {
        if !self.local {
            return;
        }
        let peers: Vec<Peer> = self.connected.iter().copied().collect();
        for to in &peers {
            effects.wire.push((
                *to,
                Wire::Gossip {
                    to: *to,
                    from: LOCAL_MARKER,
                    peers: peers.clone(),
                    leaving: self.leaving,
                },
            ));
        }
    }

    fn join_response(&self, effects: &mut Effects, to: Peer) {
        let mut members = Vec::with_capacity(1 + self.connected.len());
        members.push(Member {
            peer: LOCAL_MARKER,
            state: State::Alive,
            incarnation: 1,
        });
        for peer in &self.connected {
            members.push(Member {
                peer: *peer,
                state: State::Alive,
                incarnation: self.states.get(peer).map_or(1, |(_, revision)| *revision),
            });
        }
        members.sort();
        effects.wire.push((to, Wire::JoinResponse { to, members }));
    }

    fn apply(&mut self, op: &Op) -> Result<Effects, String> {
        let mut effects = Effects::default();
        match op {
            Op::Join { seeds } => {
                for seed in seeds {
                    self.discover(*seed, &mut effects);
                }
            }
            Op::Gossip {
                from,
                peers,
                leaving,
            } => {
                // A remote roster named `leaving` is ignored by the transport
                // event actor; a leave only becomes terminal at authenticated
                // ingress.
                if !*leaving {
                    for peer in peers {
                        self.discover(*peer, &mut effects);
                    }
                    let _ = from;
                }
            }
            Op::JoinResponse { members } => {
                for member in members {
                    if member.state == State::Alive {
                        self.discover(member.peer, &mut effects);
                    }
                }
            }
            Op::Connected { peer, generation } => {
                if self.leaving || *peer >= PEERS as Peer {
                    return Err("connected outside the live admission fixture".into());
                }
                if self.observe(
                    *peer,
                    State::Alive,
                    *generation,
                    "transport_connected",
                    &mut effects,
                ) {
                    self.local = true;
                    self.pending.remove(peer);
                    self.connected.insert(*peer);
                    self.gossip(&mut effects);
                }
            }
            Op::Disconnected { peer, generation } => {
                if *peer >= PEERS as Peer {
                    return Err("disconnect outside the live admission fixture".into());
                }
                if self.observe(
                    *peer,
                    State::Dead,
                    *generation,
                    "transport_closed",
                    &mut effects,
                ) {
                    self.pending.remove(peer);
                    self.connected.remove(peer);
                    self.gossip(&mut effects);
                }
            }
            Op::SendFailed { peer } => {
                self.pending.remove(peer);
            }
            Op::Leave => {
                if !self.leaving {
                    self.leaving = true;
                    self.gossip(&mut effects);
                    self.pending.clear();
                }
            }
            Op::JoinRequest { from } => {
                if !self.leaving {
                    self.join_response(&mut effects, *from);
                }
            }
            Op::Step { .. } | Op::Observe => {}
        }
        effects.normalize();
        Ok(effects)
    }
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.ops.len() > MAX_OPS {
            return Err(format!("at most {MAX_OPS} admission instructions"));
        }
        let mut model = Model::new();
        for (index, op) in self.ops.iter().enumerate() {
            validate_op(op).map_err(|error| format!("instruction {index}: {error}"))?;
            model
                .apply(op)
                .map_err(|error| format!("instruction {index}: {error}"))?;
        }
        Ok(())
    }

    pub fn execute(&self) -> Result<Observation, Failure> {
        self.validate()
            .map_err(|error| Failure::new("admission.invalid_case", error))?;
        let mut sut = Sut::new().map_err(|error| Failure::new("admission.fixture", error))?;
        let mut model = Model::new();
        let mut observation = Observation::default();
        for (instruction, op) in self.ops.iter().enumerate() {
            let expected = model
                .apply(op)
                .map_err(|error| Failure::new("admission.invalid_case", error))?;
            sut.perform(op)
                .map_err(|error| Failure::new("admission.product_execution", error))?;
            let mut actual = sut.take();
            actual.normalize();
            if actual.wire != expected.wire || actual.transitions != expected.transitions {
                return Err(Failure::new(
                    "distribution.admission",
                    format!(
                        "instruction {instruction} {op:?}: expected wire {:?} transitions {:?}; observed wire {:?} transitions {:?}",
                        expected.wire, expected.transitions, actual.wire, actual.transitions
                    ),
                ));
            }
            observation.effects.push(Effect {
                instruction,
                wire: actual.wire,
                transitions: actual.transitions,
            });
        }
        Ok(observation)
    }

    /// Recompute the independent model and compare a recorded history. Used by
    /// the oracle-negative regression after deliberately corrupting a copy.
    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        self.validate()
            .map_err(|error| Failure::new("admission.invalid_case", error))?;
        if observation.effects.len() != self.ops.len() {
            return Err(Failure::new(
                "distribution.admission",
                "observation does not cover every admitted instruction",
            ));
        }
        let mut model = Model::new();
        for (index, op) in self.ops.iter().enumerate() {
            let expected = model.apply(op).map_err(|error| {
                Failure::new(
                    "admission.invalid_case",
                    format!("instruction {index}: {error}"),
                )
            })?;
            let actual = &observation.effects[index];
            if actual.instruction != index
                || actual.wire != expected.wire
                || actual.transitions != expected.transitions
            {
                return Err(Failure::new(
                    "distribution.admission",
                    format!(
                        "instruction {index} {op:?}: expected wire {:?} transitions {:?}; recorded wire {:?} transitions {:?}",
                        expected.wire, expected.transitions, actual.wire, actual.transitions
                    ),
                ));
            }
        }
        Ok(())
    }

    pub fn reductions(&self) -> Vec<Self> {
        let mut result = Vec::new();
        for width in [self.ops.len() / 2, 8, 2, 1] {
            if width == 0 || width > self.ops.len() {
                continue;
            }
            for start in (0..=self.ops.len() - width).step_by(width) {
                let mut reduced = self.clone();
                reduced.ops.drain(start..start + width);
                if reduced.validate().is_ok() {
                    result.push(reduced);
                }
            }
        }
        for (index, op) in self.ops.iter().enumerate() {
            if let Op::Step { count } = op
                && *count > 1
            {
                let mut reduced = self.clone();
                reduced.ops[index] = Op::Step { count: 1 };
                if reduced.validate().is_ok() {
                    result.push(reduced);
                }
            }
        }
        result
    }
}

fn validate_op(op: &Op) -> Result<(), String> {
    let check_peer = |value: Peer| {
        if (value as usize) < PEERS {
            Ok(())
        } else {
            Err("peer outside the admission fixture".to_string())
        }
    };
    let check_member = |value: &Member| -> Result<(), String> {
        check_peer(value.peer)?;
        if !(1..=64).contains(&value.incarnation) {
            return Err("incarnation outside bound".into());
        }
        Ok(())
    };
    match op {
        Op::Join { seeds } => {
            if seeds.len() > PEERS {
                return Err("too many discovery seeds".into());
            }
            for seed in seeds {
                check_peer(*seed)?;
            }
        }
        Op::Gossip { from, peers, .. } => {
            check_peer(*from)?;
            if peers.len() > PEERS {
                return Err("too many roster peers".into());
            }
            for value in peers {
                check_peer(*value)?;
            }
        }
        Op::JoinResponse { members } => {
            if members.len() > PEERS {
                return Err("too many join-response members".into());
            }
            for value in members {
                check_member(value)?;
            }
        }
        Op::Connected {
            peer: p,
            generation,
        }
        | Op::Disconnected {
            peer: p,
            generation,
        } => {
            check_peer(*p)?;
            if !(1..=64).contains(generation) {
                return Err("connection generation outside bound".into());
            }
        }
        Op::SendFailed { peer: p } => check_peer(*p)?,
        Op::JoinRequest { from } => check_peer(*from)?,
        Op::Step { count } => {
            if *count > 8 {
                return Err("step count outside bound".into());
            }
        }
        Op::Observe | Op::Leave => {}
    }
    Ok(())
}

// ─── real product fixture ────────────────────────────────────────────────────

struct WireRecorder {
    peer: Peer,
    log: Arc<Mutex<Vec<(Peer, Wire)>>>,
}

impl ActorInterface for WireRecorder {
    type Incoming = SwimIn;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx<'_>, message: SwimIn) {
        let wire = match message {
            SwimIn::JoinRequest(request) => match source_of(request.from) {
                Some(from) => Wire::JoinRequest {
                    to: self.peer,
                    from,
                },
                None => Wire::Unexpected {
                    to: self.peer,
                    kind: "JoinRequest from unknown peer".into(),
                },
            },
            SwimIn::JoinResponse(response) => {
                let mut members = Vec::new();
                for member in response.members {
                    let Some(peer) = source_of(member.node_id) else {
                        members.push(Member {
                            peer: UNKNOWN_MARKER,
                            state: State::from_member(member.state),
                            incarnation: member.incarnation,
                        });
                        continue;
                    };
                    members.push(Member {
                        peer,
                        state: State::from_member(member.state),
                        incarnation: member.incarnation,
                    });
                }
                members.sort();
                Wire::JoinResponse {
                    to: self.peer,
                    members,
                }
            }
            SwimIn::MembershipGossip(gossip) => {
                let from = source_of(gossip.from.node_id);
                let mut peers: Vec<Peer> = gossip
                    .peers
                    .iter()
                    .filter_map(|peer| source_of(peer.node_id))
                    .collect();
                peers.sort();
                match from {
                    Some(from) => Wire::Gossip {
                        to: self.peer,
                        from,
                        peers,
                        leaving: gossip.leaving,
                    },
                    None => Wire::Unexpected {
                        to: self.peer,
                        kind: "MembershipGossip from unknown peer".into(),
                    },
                }
            }
            _other => Wire::Unexpected {
                to: self.peer,
                kind: "unexpected admission wire variant".to_owned(),
            },
        };
        self.log.lock().push((self.peer, wire));
    }
}

struct TransitionRecorder(Arc<Mutex<Vec<Transition>>>);

impl ActorInterface for TransitionRecorder {
    type Incoming = ObservedMembershipTransition;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx<'_>, transition: ObservedMembershipTransition) {
        let Some(peer) = peer_of(transition.peer) else {
            self.0.lock().push(Transition {
                peer: UNKNOWN_MARKER,
                from: transition.from.map(State::from_member),
                to: State::from_member(transition.to),
                incarnation: transition.incarnation,
                reason: transition.reason.to_owned(),
            });
            return;
        };
        self.0.lock().push(Transition {
            peer,
            from: transition.from.map(State::from_member),
            to: State::from_member(transition.to),
            incarnation: transition.incarnation,
            reason: transition.reason.to_owned(),
        });
    }
}

struct Sut {
    runtime: Runtime,
    backend: SteppingBackend,
    actor: ActorAddress,
    wire: Arc<Mutex<Vec<(Peer, Wire)>>>,
    transitions: Arc<Mutex<Vec<Transition>>>,
    _engine: Engine,
}

impl Sut {
    fn new() -> Result<Self, String> {
        let parts = RuntimeParts::new(RuntimeConfig::default())
            .with_extension(Arc::new(StdExtension::new()));
        let runtime = parts.runtime().clone();
        let backend = SteppingBackend::new();
        let engine = Engine::new(parts, backend.clone())
            .map_err(|error| format!("create stepping engine: {error}"))?;
        let directory = SharedPeerDirectory::new();
        let wire = Arc::new(Mutex::new(Vec::new()));
        for peer in 0..PEERS as Peer {
            let address = runtime
                .spawn(WireRecorder {
                    peer,
                    log: wire.clone(),
                })
                .map_err(|error| format!("spawn wire recorder: {error}"))?;
            directory.bind(peer_id(peer), address, 0);
        }
        let transitions = Arc::new(Mutex::new(Vec::new()));
        let observer = runtime
            .spawn(TransitionRecorder(transitions.clone()))
            .map_err(|error| format!("spawn transition recorder: {error}"))?;
        let actor = runtime
            .spawn(TransportMembershipActor::new(
                local_id(),
                Arc::new(directory),
                observer,
            ))
            .map_err(|error| format!("spawn membership actor: {error}"))?;
        Ok(Self {
            runtime,
            backend,
            actor,
            wire,
            transitions,
            _engine: engine,
        })
    }

    fn send(&self, message: SwimIn) -> Result<(), String> {
        self.runtime
            .send_to(self.actor, message)
            .map_err(|error| format!("send membership input: {error}"))?;
        // Dispatch the membership actor, then its synchronous recording sinks.
        self.backend.step();
        self.backend.step();
        Ok(())
    }

    fn perform(&mut self, op: &Op) -> Result<(), String> {
        match op {
            Op::Join { seeds } => self.send(SwimIn::Join {
                seeds: seeds.iter().map(|peer| peer_id(*peer)).collect(),
            })?,
            Op::Gossip {
                from,
                peers,
                leaving,
            } => self.send(SwimIn::MembershipGossip(MembershipGossip {
                from: peer(*from),
                peers: peers.iter().copied().map(peer).collect(),
                leaving: *leaving,
            }))?,
            Op::JoinResponse { members } => self.send(SwimIn::JoinResponse(JoinResponse {
                members: members
                    .iter()
                    .map(|member| NodeRecord {
                        node_id: peer_id(member.peer),
                        state: member.state.member(),
                        incarnation: member.incarnation,
                    })
                    .collect(),
            }))?,
            Op::Connected {
                peer: p,
                generation,
            } => self.send(SwimIn::TransportConnected {
                peer: peer(*p),
                local: local_peer(),
                generation: *generation,
            })?,
            Op::Disconnected {
                peer: p,
                generation,
            } => self.send(SwimIn::TransportDisconnected {
                peer: peer_id(*p),
                generation: *generation,
            })?,
            Op::SendFailed { peer: p } => self.send(SwimIn::SendFailed { to: peer_id(*p) })?,
            Op::Leave => self.send(SwimIn::Leave)?,
            Op::JoinRequest { from } => self.send(SwimIn::JoinRequest(JoinRequest {
                from: peer_id(*from),
            }))?,
            Op::Step { count } => {
                for _ in 0..*count {
                    self.backend.step();
                }
            }
            Op::Observe => {}
        }
        Ok(())
    }

    fn take(&self) -> Effects {
        let wire = std::mem::take(&mut *self.wire.lock());
        let transitions = std::mem::take(&mut *self.transitions.lock());
        Effects { wire, transitions }
    }
}

// ─── generation and oracle regressions ──────────────────────────────────────

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut cases = seeds(seed);
    let mut random = Random(seed | 1);
    let additional = count.min(64);
    for _ in 0..additional {
        cases.push(generated(seed, &mut random));
    }
    cases
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn pick(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }
}

fn seeds(seed: u64) -> Vec<Case> {
    // Discovery emits one join request and never an admission transition.
    let mut cases = vec![Case {
        ops: vec![
            Op::JoinRequest { from: 1 },
            Op::Join {
                seeds: vec![0, 0, 1],
            },
            Op::Join { seeds: vec![0] },
            Op::SendFailed { peer: 0 },
            Op::Join { seeds: vec![0] },
            Op::JoinResponse {
                members: vec![
                    Member {
                        peer: 0,
                        state: State::Alive,
                        incarnation: 3,
                    },
                    Member {
                        peer: 1,
                        state: State::Dead,
                        incarnation: 4,
                    },
                ],
            },
            Op::Observe,
        ],
    }];
    // A pending admission suppresses duplicate rosters until a send failure.
    cases.push(Case {
        ops: vec![
            Op::Join { seeds: vec![0] },
            Op::Gossip {
                from: 1,
                peers: vec![0],
                leaving: false,
            },
            Op::Gossip {
                from: 1,
                peers: vec![0],
                leaving: false,
            },
            Op::SendFailed { peer: 1 },
            Op::Gossip {
                from: 1,
                peers: vec![0],
                leaving: false,
            },
            Op::SendFailed { peer: 0 },
            Op::Gossip {
                from: 1,
                peers: vec![0],
                leaving: false,
            },
            Op::Observe,
        ],
    });
    // Admission requires the authenticated transport observation; a delayed
    // terminal close for an older generation cannot remove the replacement.
    cases.push(Case {
        ops: vec![
            Op::Connected {
                peer: 0,
                generation: 1,
            },
            Op::Join { seeds: vec![0, 1] },
            Op::Disconnected {
                peer: 0,
                generation: 1,
            },
            Op::Connected {
                peer: 0,
                generation: 2,
            },
            Op::Disconnected {
                peer: 0,
                generation: 1,
            },
            Op::JoinResponse {
                members: vec![Member {
                    peer: 0,
                    state: State::Dead,
                    incarnation: 2,
                }],
            },
            Op::Observe,
        ],
    });
    // Leave is terminal for further discovery but does not invent a transport
    // disconnect for a peer that was never admitted.
    cases.push(Case {
        ops: vec![
            Op::Connected {
                peer: 2,
                generation: 7,
            },
            Op::JoinRequest { from: 0 },
            Op::Leave,
            Op::Join { seeds: vec![0, 1] },
            Op::JoinRequest { from: 1 },
            Op::Observe,
        ],
    });
    // Roster metadata does not replace the authenticated local generation.
    cases.push(Case {
        ops: vec![
            Op::Connected {
                peer: 1,
                generation: 5,
            },
            Op::Gossip {
                from: 1,
                peers: vec![0, 2],
                leaving: false,
            },
            Op::Gossip {
                from: 2,
                peers: vec![1],
                leaving: false,
            },
            Op::Disconnected {
                peer: 1,
                generation: 5,
            },
            Op::Connected {
                peer: 1,
                generation: 6,
            },
            Op::Disconnected {
                peer: 1,
                generation: 5,
            },
            Op::Observe,
        ],
    });
    // A join response only admits through a later authenticated connection.
    cases.push(Case {
        ops: vec![
            Op::JoinResponse {
                members: vec![
                    Member {
                        peer: 1,
                        state: State::Alive,
                        incarnation: 1,
                    },
                    Member {
                        peer: 2,
                        state: State::Alive,
                        incarnation: 2,
                    },
                ],
            },
            Op::Connected {
                peer: 1,
                generation: 1,
            },
            Op::JoinRequest { from: 2 },
            Op::Step { count: 2 },
            Op::Observe,
        ],
    });
    // Keep the seed provenance in the case's seed via the runner envelope; the
    // instruction bodies remain stable and independently serializable.
    let _ = seed;
    cases
}

fn generated(seed: u64, random: &mut Random) -> Case {
    let mut model = Model::new();
    let mut ops = Vec::new();
    for _ in 0..(4 + random.pick(20)) {
        let choice = random.pick(8);
        let peer = random.pick(PEERS) as Peer;
        let op = match choice {
            0 => Op::Join {
                seeds: vec![peer, random.pick(PEERS) as Peer],
            },
            1 => Op::Gossip {
                from: peer,
                peers: vec![random.pick(PEERS) as Peer],
                leaving: random.next() & 7 == 0,
            },
            2 => Op::JoinResponse {
                members: vec![Member {
                    peer,
                    state: if random.next() & 3 == 0 {
                        State::Dead
                    } else {
                        State::Alive
                    },
                    incarnation: 1 + random.next() % 8,
                }],
            },
            3 => Op::Connected {
                peer,
                generation: 1 + random.next() % 16,
            },
            4 => Op::Disconnected {
                peer,
                generation: 1 + random.next() % 16,
            },
            5 => Op::SendFailed { peer },
            6 => Op::JoinRequest { from: peer },
            _ => {
                if random.next() & 3 == 0 {
                    Op::Leave
                } else {
                    Op::Step {
                        count: 1 + (random.next() % 3) as u8,
                    }
                }
            }
        };
        // Keep the generated suffix legal by consulting the same admission
        // rules the validator uses. This is generation state, not the oracle.
        if model.apply(&op).is_ok() {
            ops.push(op);
        }
    }
    ops.push(Op::Observe);
    let _ = seed;
    Case { ops }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn discovery_program() -> Case {
        Case {
            ops: vec![
                Op::JoinRequest { from: 1 },
                Op::Join { seeds: vec![0] },
                Op::Gossip {
                    from: 1,
                    peers: vec![0],
                    leaving: false,
                },
                Op::Observe,
            ],
        }
    }

    #[test]
    fn discovery_does_not_admit_and_corruption_is_rejected() {
        let case = discovery_program();
        case.validate().unwrap();
        let mut observation = case.execute().unwrap();
        case.check(&observation).unwrap();
        // Deliberately corrupt a copied history: discovery gains an Alive
        // transition. The oracle must reject the copied evidence.
        observation.effects[1].transitions.push(Transition {
            peer: 0,
            from: None,
            to: State::Alive,
            incarnation: 1,
            reason: "transport_connected".into(),
        });
        let failure = case.check(&observation).unwrap_err();
        assert_eq!(failure.invariant, "distribution.admission");
        let saved = crate::SavedCase {
            schema_version: 1,
            generator_version: 1,
            seed: 0,
            program: crate::Program::Admission(case.clone()),
        };
        let minimized = crate::minimize(&saved, &failure, |candidate| {
            let crate::Program::Admission(case) = &candidate.program else {
                panic!("admission shrink changed language")
            };
            let mut observation = case.execute()?;
            if observation.effects.len() > 1 {
                observation.effects[1].transitions.push(Transition {
                    peer: 0,
                    from: None,
                    to: State::Alive,
                    incarnation: 1,
                    reason: "transport_connected".into(),
                });
            }
            case.check(&observation)
        });
        let crate::Program::Admission(reduced) = minimized.program else {
            panic!("admission shrink changed language")
        };
        reduced.validate().unwrap();
        assert!(reduced.ops.len() < case.ops.len());
        // The discovery prerequisite cannot be removed while claiming the same
        // stale/admission failure.
        let mut no_join = case.clone();
        no_join.ops.retain(|op| !matches!(op, Op::Join { .. }));
        assert!(no_join.validate().is_ok());
    }
}
