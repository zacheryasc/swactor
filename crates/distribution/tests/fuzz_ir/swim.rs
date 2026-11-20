//! Classic SWIM programs: synchronous protocol outputs, not actor FIFO observations.
//! The clock is relative, probes are directed by send failures, and periodic/dead
//! sweeps are parked outside the bounded program. Lifeguard is deliberately off.
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use distribution::messages::MembershipUpdate;
use distribution::swim::node::{NodeAction, SwimNode};
use distribution::swim::probe::SwimConfig;
use distribution::types::{MemberState, NodeId, NodeRecord};
use serde::{Deserialize, Serialize};

const NODES: u8 = 4;
const MAX_STEPS: usize = 256;
const MAX_TIME: u64 = 10_000;
const PROBE_MS: u64 = 3;
const SUSPECT_MS: u64 = 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Node(pub u8);
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum State {
    Alive,
    Suspect,
    Dead,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Record {
    pub peer: Node,
    pub state: State,
    pub incarnation: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Kind {
    Ping,
    Ack,
    PingReq,
    IndirectAck,
    JoinResponse,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct FrameRef {
    pub source: u32,
    pub to: Node,
    pub kind: Kind,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Tick {
        at: Node,
        millis: u64,
    },
    Join {
        at: Node,
        from: Node,
    },
    Leave {
        at: Node,
    },
    SendFailed {
        at: Node,
        peer: Node,
    },
    /// Freeze an author's incarnation BEFORE delivery; accusations use its view.
    Author {
        at: Node,
        peer: Node,
        state: State,
        incarnation: u64,
    },
    Ping {
        at: Node,
        from: Node,
        sequence: u64,
        updates: Vec<u32>,
    },
    Ack {
        at: Node,
        from: Node,
        sequence: u64,
        updates: Vec<u32>,
    },
    PingReq {
        at: Node,
        from: Node,
        target: Node,
        sequence: u64,
        updates: Vec<u32>,
    },
    IndirectAck {
        at: Node,
        target: Node,
        sequence: u64,
        updates: Vec<u32>,
    },
    Deliver {
        frame: FrameRef,
    },
    Duplicate {
        frame: FrameRef,
    },
    Lose {
        frame: FrameRef,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Step {
    pub id: u32,
    pub op: Op,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub steps: Vec<Step>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct Packet {
    pub from: Node,
    pub to: Node,
    pub kind: Kind,
    pub target: Option<Node>,
    pub sequence: u64,
    pub updates: Vec<Record>,
    pub roster: Vec<Record>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct View {
    pub at: Node,
    pub incarnation: u64,
    pub members: Vec<Record>,
}
#[derive(Clone, Debug, Serialize)]
pub struct Event {
    pub step: u32,
    pub notices: Vec<Record>,
    pub packets: Vec<Packet>,
    pub views: Vec<View>,
    pub authored: Option<Record>,
}
#[derive(Debug, Serialize)]
pub struct Observation {
    pub events: Vec<Event>,
}

fn id(n: Node) -> NodeId {
    NodeId([n.0; 32])
}
fn node(n: NodeId) -> Result<Node, crate::Failure> {
    let v = n.0[0];
    if v < NODES && n.0 == [v; 32] {
        Ok(Node(v))
    } else {
        Err(crate::Failure::new(
            "swim.output_domain",
            format!("unexpected node {n:?}"),
        ))
    }
}
fn state(s: MemberState) -> State {
    match s {
        MemberState::Alive => State::Alive,
        MemberState::Suspect => State::Suspect,
        MemberState::Dead => State::Dead,
    }
}
fn member_state(s: State) -> MemberState {
    match s {
        State::Alive => MemberState::Alive,
        State::Suspect => MemberState::Suspect,
        State::Dead => MemberState::Dead,
    }
}
fn record(n: NodeId, s: MemberState, incarnation: u64) -> Result<Record, crate::Failure> {
    Ok(Record {
        peer: node(n)?,
        state: state(s),
        incarnation,
    })
}
fn encode(records: &[Record]) -> Vec<u8> {
    if records.is_empty() {
        return Vec::new();
    }
    serde_json::to_vec(
        &records
            .iter()
            .map(|r| MembershipUpdate {
                node_id: id(r.peer),
                state: member_state(r.state),
                incarnation: r.incarnation,
            })
            .collect::<Vec<_>>(),
    )
    .expect("bounded membership records serialize")
}
fn decode(bytes: &[u8]) -> Result<Vec<Record>, crate::Failure> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let updates: Vec<MembershipUpdate> = serde_json::from_slice(bytes)
        .map_err(|e| crate::Failure::new("swim.piggyback_encoding", e.to_string()))?;
    updates
        .into_iter()
        .map(|u| record(u.node_id, u.state, u.incarnation))
        .collect()
}

#[derive(Clone, Copy, Debug)]
struct Probe {
    peer: Node,
    sequence: u64,
    indirect: bool,
    deadline: u64,
}
#[derive(Clone, Default)]
struct ModelNode {
    incarnation: u64,
    clock: u64,
    sequence: u64,
    members: BTreeMap<Node, Record>,
    queue: Vec<(Record, usize)>,
    probe: Option<Probe>,
    suspicions: BTreeMap<Node, u64>,
    relays: Vec<(Node, Node, u64)>,
    demand: BTreeSet<Node>,
}
#[derive(Clone)]
struct Model {
    nodes: Vec<ModelNode>,
    sources: BTreeMap<u32, Record>,
    frames: BTreeMap<FrameRef, Packet>,
    delivered: BTreeSet<FrameRef>,
    lost: BTreeSet<FrameRef>,
}
#[derive(Clone)]
enum Input {
    Tick(Node, u64),
    Join(Node, Node),
    Leave(Node),
    Failure(Node, Node),
    Author(Node, Record),
    Message(Packet),
    Nothing,
}
impl ModelNode {
    fn enqueue(&mut self, r: Record) {
        let size = 1 + self
            .members
            .values()
            .filter(|m| m.state != State::Dead)
            .count();
        // For this four-node domain the independently tabulated budgets are 3/6.
        let budget = if size <= 2 { 3 } else { 6 };
        if let Some((old, remaining)) = self.queue.iter_mut().find(|(old, _)| old.peer == r.peer) {
            if (r.incarnation, r.state) > (old.incarnation, old.state) {
                *old = r;
                *remaining = budget;
            }
        } else {
            self.queue.push((r, budget));
        }
    }
    fn gossip(&mut self) -> Vec<Record> {
        self.queue.sort_by_key(|(r, _)| std::cmp::Reverse(r.state));
        let records = self.queue.iter().map(|(r, _)| *r).collect();
        for (_, remaining) in &mut self.queue {
            *remaining -= 1;
        }
        self.queue.retain(|(_, remaining)| *remaining > 0);
        records
    }
    fn merge(&mut self, at: Node, r: Record, notices: &mut Vec<Record>) -> bool {
        if r.peer == at {
            return false;
        }
        if self
            .members
            .get(&r.peer)
            .is_some_and(|old| (old.incarnation, old.state) >= (r.incarnation, r.state))
        {
            return false;
        }
        self.members.insert(r.peer, r);
        notices.push(r);
        true
    }
    fn ingest(&mut self, at: Node, records: &[Record], notices: &mut Vec<Record>) {
        for &r in records {
            if r.peer == at {
                if r.state != State::Alive && r.incarnation >= self.incarnation {
                    self.incarnation += 1;
                    self.enqueue(Record {
                        peer: at,
                        state: State::Alive,
                        incarnation: self.incarnation,
                    });
                }
            } else if self.merge(at, r, notices) {
                self.enqueue(r);
            }
        }
    }
    fn packet(
        &mut self,
        at: Node,
        to: Node,
        kind: Kind,
        target: Option<Node>,
        sequence: u64,
    ) -> Packet {
        Packet {
            from: at,
            to,
            kind,
            target,
            sequence,
            updates: self.gossip(),
            roster: Vec::new(),
        }
    }
    fn views(&self, at: Node) -> View {
        View {
            at,
            incarnation: self.incarnation,
            members: self.members.values().copied().collect(),
        }
    }
}
impl Model {
    fn new() -> Self {
        Self {
            nodes: vec![ModelNode::default(); NODES as usize],
            sources: BTreeMap::new(),
            frames: BTreeMap::new(),
            delivered: BTreeSet::new(),
            lost: BTreeSet::new(),
        }
    }
    fn prepare(&self, op: &Op) -> Result<Input, String> {
        let check = |n: Node| {
            if n.0 < NODES {
                Ok(())
            } else {
                Err("node outside fixture".to_owned())
            }
        };
        let message = |at: Node,
                       from: Node,
                       kind: Kind,
                       target: Option<Node>,
                       sequence: u64,
                       updates: &[u32]| {
            check(at)?;
            check(from)?;
            if at == from {
                return Err("protocol sender must differ from receiver".to_owned());
            }
            if let Some(t) = target {
                check(t)?;
            }
            if sequence > 100_000 || updates.len() > NODES as usize {
                return Err("message bounds".to_owned());
            }
            let updates = updates
                .iter()
                .map(|s| {
                    self.sources
                        .get(s)
                        .copied()
                        .ok_or_else(|| "missing authored update".to_owned())
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Input::Message(Packet {
                from,
                to: at,
                kind,
                target,
                sequence,
                updates,
                roster: Vec::new(),
            }))
        };
        match op {
            Op::Tick { at, millis } => {
                check(*at)?;
                if *millis > 100 || self.nodes[at.0 as usize].clock + millis > MAX_TIME {
                    return Err("clock bound".into());
                }
                Ok(Input::Tick(*at, *millis))
            }
            Op::Join { at, from } => {
                check(*at)?;
                check(*from)?;
                if at == from {
                    return Err("self join".into());
                }
                Ok(Input::Join(*at, *from))
            }
            Op::Leave { at } => {
                check(*at)?;
                Ok(Input::Leave(*at))
            }
            Op::SendFailed { at, peer } => {
                check(*at)?;
                check(*peer)?;
                Ok(Input::Failure(*at, *peer))
            }
            Op::Author {
                at,
                peer,
                state,
                incarnation: authored_incarnation,
            } => {
                check(*at)?;
                check(*peer)?;
                let n = &self.nodes[at.0 as usize];
                let incarnation = if at == peer {
                    n.incarnation
                } else {
                    let known = n.members.get(peer).ok_or("author has not learned peer")?;
                    if *state == State::Alive && known.state != State::Alive {
                        return Err("author cannot invent peer refutation".into());
                    }
                    known.incarnation
                };
                if incarnation != *authored_incarnation {
                    return Err("authored incarnation prerequisite changed".into());
                }
                Ok(Input::Author(
                    *at,
                    Record {
                        peer: *peer,
                        state: *state,
                        incarnation,
                    },
                ))
            }
            Op::Ping {
                at,
                from,
                sequence,
                updates,
            } => message(*at, *from, Kind::Ping, None, *sequence, updates),
            Op::Ack {
                at,
                from,
                sequence,
                updates,
            } => message(*at, *from, Kind::Ack, None, *sequence, updates),
            Op::PingReq {
                at,
                from,
                target,
                sequence,
                updates,
            } => {
                if at == target || from == target {
                    return Err("relay requires three distinct nodes".into());
                }
                message(*at, *from, Kind::PingReq, Some(*target), *sequence, updates)
            }
            Op::IndirectAck {
                at,
                target,
                sequence,
                updates,
            } => message(
                *at,
                *target,
                Kind::IndirectAck,
                Some(*target),
                *sequence,
                updates,
            ),
            Op::Deliver { frame } | Op::Duplicate { frame } | Op::Lose { frame } => {
                let packet = self.frames.get(frame).ok_or("missing producer frame")?;
                if self.lost.contains(frame) {
                    return Err("frame was lost".into());
                }
                if matches!(op, Op::Duplicate { .. }) && !self.delivered.contains(frame) {
                    return Err("duplicate before delivery".into());
                }
                if matches!(op, Op::Deliver { .. }) && self.delivered.contains(frame) {
                    return Err("use Duplicate for replay".into());
                }
                if matches!(op, Op::Lose { .. }) {
                    Ok(Input::Nothing)
                } else {
                    Ok(Input::Message(packet.clone()))
                }
            }
        }
    }
    fn advance(&mut self, step: &Step) -> Result<(Input, Event), String> {
        let input = self.prepare(&step.op)?;
        let mut notices = Vec::new();
        let mut packets = Vec::new();
        let mut authored = None;
        match &input {
            Input::Author(_, r) => {
                self.sources.insert(step.id, *r);
                authored = Some(*r);
            }
            Input::Nothing => {}
            Input::Join(at, from) => {
                let n = &mut self.nodes[at.0 as usize];
                let r = Record {
                    peer: *from,
                    state: State::Alive,
                    incarnation: 0,
                };
                if n.merge(*at, r, &mut notices) {
                    n.enqueue(r);
                }
                let mut roster: Vec<_> = n.members.values().copied().collect();
                roster.push(Record {
                    peer: *at,
                    state: State::Alive,
                    incarnation: n.incarnation,
                });
                packets.push(Packet {
                    from: *at,
                    to: *from,
                    kind: Kind::JoinResponse,
                    target: None,
                    sequence: 0,
                    updates: Vec::new(),
                    roster,
                });
            }
            Input::Leave(at) => {
                let n = &mut self.nodes[at.0 as usize];
                n.enqueue(Record {
                    peer: *at,
                    state: State::Dead,
                    incarnation: n.incarnation,
                });
            }
            Input::Failure(at, peer) => {
                let n = &mut self.nodes[at.0 as usize];
                if n.members.get(peer).is_some_and(|m| m.state != State::Dead)
                    && !n.demand.contains(peer)
                    && n.probe.is_none_or(|p| p.peer != *peer)
                {
                    if n.probe.is_none() {
                        n.sequence += 1;
                        n.probe = Some(Probe {
                            peer: *peer,
                            sequence: n.sequence,
                            indirect: false,
                            deadline: n.clock + PROBE_MS,
                        });
                        if let Some(r) = n
                            .members
                            .get(peer)
                            .copied()
                            .filter(|r| r.state != State::Alive)
                        {
                            n.enqueue(r);
                        }
                        packets.push(n.packet(*at, *peer, Kind::Ping, None, n.sequence));
                    } else {
                        n.demand.insert(*peer);
                    }
                }
            }
            Input::Tick(at, millis) => {
                let n = &mut self.nodes[at.0 as usize];
                n.clock += millis;
                let mut suspect = None;
                if let Some(p) = n.probe.filter(|p| p.deadline <= n.clock) {
                    if !p.indirect {
                        let relays: Vec<_> = n
                            .members
                            .values()
                            .filter(|r| r.peer != p.peer && r.state != State::Dead)
                            .map(|r| r.peer)
                            .collect();
                        // Select every eligible relay; allocation of the final gossip
                        // budget slots among those destinations is not a contract.
                        for relay in relays {
                            packets.push(n.packet(
                                *at,
                                relay,
                                Kind::PingReq,
                                Some(p.peer),
                                p.sequence,
                            ));
                        }
                        n.probe = Some(Probe {
                            indirect: true,
                            deadline: n.clock + PROBE_MS,
                            ..p
                        });
                    } else {
                        suspect = Some(p.peer);
                        n.suspicions.entry(p.peer).or_insert(n.clock + SUSPECT_MS);
                        n.probe = None;
                    }
                }
                let expired: Vec<_> = n
                    .suspicions
                    .iter()
                    .filter(|(_, end)| **end <= n.clock)
                    .map(|(peer, _)| *peer)
                    .collect();
                for peer in expired {
                    n.suspicions.remove(&peer);
                    if let Some(mut r) = n
                        .members
                        .get(&peer)
                        .copied()
                        .filter(|r| r.state == State::Suspect)
                    {
                        r.state = State::Dead;
                        n.members.insert(peer, r);
                        notices.push(r);
                        n.enqueue(r);
                        if n.probe.is_some_and(|p| p.peer == peer) {
                            n.probe = None;
                        }
                    }
                }
                // The node applies the local Suspect action after the probe's timer pass.
                if let Some(peer) = suspect
                    && let Some(mut r) = n
                        .members
                        .get(&peer)
                        .copied()
                        .filter(|r| r.state == State::Alive)
                {
                    r.state = State::Suspect;
                    n.members.insert(peer, r);
                    notices.push(r);
                    n.enqueue(r);
                }
            }
            Input::Message(p) => {
                let n = &mut self.nodes[p.to.0 as usize];
                if p.kind == Kind::JoinResponse {
                    for &r in &p.roster {
                        if r.state == State::Alive
                            && n.members
                                .get(&r.peer)
                                .is_some_and(|m| m.state == State::Dead)
                        {
                            n.members.remove(&r.peer);
                            n.queue.retain(|(queued, _)| queued.peer != r.peer);
                        }
                        n.merge(p.to, r, &mut notices);
                    }
                } else {
                    n.ingest(p.to, &p.updates, &mut notices);
                    match p.kind {
                        Kind::Ping => {
                            n.merge(
                                p.to,
                                Record {
                                    peer: p.from,
                                    state: State::Alive,
                                    incarnation: 0,
                                },
                                &mut notices,
                            );
                            packets.push(n.packet(p.to, p.from, Kind::Ack, None, p.sequence));
                        }
                        Kind::PingReq => {
                            let target = p.target.ok_or("missing relay target")?;
                            if n.relays.len() == 16 {
                                n.relays.remove(0);
                            }
                            n.relays.push((p.from, target, p.sequence));
                            packets.push(n.packet(p.to, target, Kind::Ping, None, p.sequence));
                        }
                        Kind::Ack | Kind::IndirectAck => {
                            let peer = if p.kind == Kind::Ack {
                                p.from
                            } else {
                                p.target.ok_or("missing ack target")?
                            };
                            if n.probe.is_some_and(|probe| {
                                probe.peer == peer
                                    && probe.sequence == p.sequence
                                    && (p.kind == Kind::Ack || probe.indirect)
                            }) {
                                n.probe = None;
                                n.suspicions.remove(&peer);
                            }
                            if p.kind == Kind::Ack
                                && let Some(pos) = n.relays.iter().position(|(_, target, seq)| {
                                    *target == peer && *seq == p.sequence
                                })
                            {
                                let (requester, target, seq) = n.relays.remove(pos);
                                packets.push(n.packet(
                                    p.to,
                                    requester,
                                    Kind::IndirectAck,
                                    Some(target),
                                    seq,
                                ));
                            }
                        }
                        Kind::JoinResponse => unreachable!(),
                    }
                }
            }
        }
        match step.op {
            Op::Deliver { frame } | Op::Duplicate { frame } => {
                self.delivered.insert(frame);
            }
            Op::Lose { frame } => {
                self.lost.insert(frame);
            }
            _ => {}
        }
        for packet in &packets {
            let key = FrameRef {
                source: step.id,
                to: packet.to,
                kind: packet.kind,
            };
            if self.frames.insert(key, packet.clone()).is_some() {
                return Err("ambiguous frame identity".into());
            }
        }
        let views = self
            .nodes
            .iter()
            .enumerate()
            .map(|(i, n)| n.views(Node(i as u8)))
            .collect();
        Ok((
            input,
            Event {
                step: step.id,
                notices,
                packets,
                views,
                authored,
            },
        ))
    }
}

type CanonicalFanout = (Node, Option<Node>, u64, Vec<Record>);

fn canonical_packets(packets: &[Packet]) -> (Vec<Packet>, Vec<CanonicalFanout>) {
    let mut packets = packets.to_vec();
    let mut fanout_payloads = Vec::new();
    for p in &mut packets {
        p.updates.sort();
        p.roster.sort();
        if p.kind == Kind::PingReq {
            // Keep the full destination/target/sequence headers, but compare
            // payloads as a multiset within each prober/target/sequence fanout.
            // A legal relay ordering may spend the final budget on any relay.
            fanout_payloads.push((p.from, p.target, p.sequence, std::mem::take(&mut p.updates)));
        }
    }
    packets.sort();
    fanout_payloads.sort();
    (packets, fanout_payloads)
}
/// Compare actual product evidence with an independently advanced model. Public
/// so the runner can test oracle rejection using a corrupted *observation*.
pub fn verify(expected: &Event, actual: &Event) -> Result<(), crate::Failure> {
    let fail = |invariant, detail: String| {
        crate::Failure::new(invariant, format!("step {}: {detail}", actual.step))
    };
    if expected.views != actual.views {
        return Err(fail(
            "swim.membership",
            format!("expected {:?}, got {:?}", expected.views, actual.views),
        ));
    }
    let mut want = expected.notices.clone();
    want.sort();
    let mut got = actual.notices.clone();
    got.sort();
    if want != got {
        return Err(fail(
            "swim.membership_notices",
            format!("expected {want:?}, got {got:?}"),
        ));
    }
    if expected.authored != actual.authored {
        return Err(fail(
            "swim.source_incarnation",
            "authored revision differs".into(),
        ));
    }
    if canonical_packets(&expected.packets) != canonical_packets(&actual.packets) {
        return Err(fail(
            "swim.protocol_output",
            format!("expected {:?}, got {:?}", expected.packets, actual.packets),
        ));
    }
    // Ordering among equal-priority records is deliberately not a contract.
    for p in &actual.packets {
        if p.updates.len() > 6
            || p.updates.windows(2).any(|w| w[0].state < w[1].state)
            || p.updates
                .iter()
                .map(|r| r.peer)
                .collect::<BTreeSet<_>>()
                .len()
                != p.updates.len()
        {
            return Err(fail(
                "swim.dissemination_bounds",
                "unordered priority, duplicate peer, or oversized piggyback".into(),
            ));
        }
    }
    Ok(())
}

fn actions(
    at: Node,
    output: Vec<NodeAction>,
) -> Result<(Vec<Record>, Vec<Packet>), crate::Failure> {
    let mut notices = Vec::new();
    let mut packets = Vec::new();
    for action in output {
        let (to, kind, target, sequence, bytes, roster) = match action {
            NodeAction::MembershipChanged {
                node_id,
                state,
                incarnation,
            } => {
                notices.push(record(node_id, state, incarnation)?);
                continue;
            }
            NodeAction::SendPing {
                to,
                sequence,
                piggyback,
            } => (to, Kind::Ping, None, sequence, piggyback, Vec::new()),
            NodeAction::SendAck {
                to,
                sequence,
                piggyback,
            } => (to, Kind::Ack, None, sequence, piggyback, Vec::new()),
            NodeAction::SendPingReq {
                relay,
                target,
                sequence,
                piggyback,
            } => (
                relay,
                Kind::PingReq,
                Some(node(target)?),
                sequence,
                piggyback,
                Vec::new(),
            ),
            NodeAction::ForwardAck {
                to,
                target,
                sequence,
                piggyback,
            } => (
                to,
                Kind::IndirectAck,
                Some(node(target)?),
                sequence,
                piggyback,
                Vec::new(),
            ),
            NodeAction::SendJoinResponse { to, members } => (
                to,
                Kind::JoinResponse,
                None,
                0,
                Vec::new(),
                members
                    .into_iter()
                    .map(|r| record(r.node_id, r.state, r.incarnation))
                    .collect::<Result<Vec<_>, _>>()?,
            ),
        };
        packets.push(Packet {
            from: at,
            to: node(to)?,
            kind,
            target,
            sequence,
            updates: decode(&bytes)?,
            roster,
        });
    }
    Ok((notices, packets))
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.steps.len() > MAX_STEPS {
            return Err("step bound".into());
        }
        let mut model = Model::new();
        let mut ids = BTreeSet::new();
        for step in &self.steps {
            if !ids.insert(step.id) {
                return Err("duplicate step id".into());
            }
            model
                .advance(step)
                .map_err(|e| format!("step {}: {e}", step.id))?;
        }
        Ok(())
    }
    pub fn execute(&self) -> Result<Observation, crate::Failure> {
        self.validate()
            .map_err(|e| crate::Failure::new("swim.invalid_program", e))?;
        let mut observation = Observation { events: Vec::new() };
        let result = self.run(&mut observation);
        match result {
            Ok(()) => Ok(observation),
            Err(f) => Err(f.with_observation(&observation)),
        }
    }
    fn run(&self, observation: &mut Observation) -> Result<(), crate::Failure> {
        let base = Instant::now();
        let config = SwimConfig {
            probe_interval: Duration::from_millis(MAX_TIME + 1),
            probe_timeout: Duration::from_millis(PROBE_MS),
            indirect_probes: NODES as usize,
            suspicion_timeout: Duration::from_millis(SUSPECT_MS),
            dead_reprobe_interval: Duration::ZERO,
            lifeguard: None,
            ..SwimConfig::default()
        };
        let mut nodes: Vec<_> = (0..NODES)
            .map(|n| SwimNode::new(id(Node(n)), config.clone(), base))
            .collect();
        let mut clocks = [0u64; NODES as usize];
        let mut model = Model::new();
        let mut frames: BTreeMap<FrameRef, Packet> = BTreeMap::new();
        let mut sources: BTreeMap<u32, Record> = BTreeMap::new();
        for step in &self.steps {
            let (mut input, expected) = model
                .advance(step)
                .map_err(|e| crate::Failure::new("swim.invalid_program", e))?;
            match &step.op {
                Op::Deliver { frame } | Op::Duplicate { frame } => {
                    input = Input::Message(frames.get(frame).cloned().ok_or_else(|| {
                        crate::Failure::new("swim.missing_frame", format!("{frame:?}"))
                    })?);
                }
                Op::Ping { updates, .. }
                | Op::Ack { updates, .. }
                | Op::PingReq { updates, .. }
                | Op::IndirectAck { updates, .. } => {
                    if let Input::Message(p) = &mut input {
                        p.updates = updates.iter().map(|s| sources[s]).collect();
                    }
                }
                _ => {}
            }
            let mut authored = None;
            let (at, output) = match input {
                Input::Nothing => (Node(0), Vec::new()),
                Input::Author(at, mut r) => {
                    let n = &nodes[at.0 as usize];
                    r.incarnation = if r.peer == at {
                        n.members().self_incarnation()
                    } else {
                        n.members()
                            .get(&id(r.peer))
                            .ok_or_else(|| {
                                crate::Failure::new(
                                    "swim.source_incarnation",
                                    "missing source peer",
                                )
                            })?
                            .incarnation
                    };
                    sources.insert(step.id, r);
                    authored = Some(r);
                    (at, Vec::new())
                }
                Input::Tick(at, millis) => {
                    clocks[at.0 as usize] += millis;
                    (
                        at,
                        nodes[at.0 as usize]
                            .tick(base + Duration::from_millis(clocks[at.0 as usize])),
                    )
                }
                Input::Join(at, from) => (at, nodes[at.0 as usize].handle_join_request(id(from))),
                Input::Leave(at) => (at, nodes[at.0 as usize].leave()),
                Input::Failure(at, peer) => {
                    (at, nodes[at.0 as usize].report_send_failure(id(peer)))
                }
                Input::Message(p) => {
                    let n = &mut nodes[p.to.0 as usize];
                    let bytes = encode(&p.updates);
                    let output = match p.kind {
                        Kind::Ping => n.handle_ping(id(p.from), p.sequence, &bytes),
                        Kind::Ack => n.handle_ack(id(p.from), p.sequence, &bytes),
                        Kind::PingReq => n.handle_ping_req(
                            id(p.from),
                            id(p.target.expect("validated target")),
                            p.sequence,
                            &bytes,
                        ),
                        Kind::IndirectAck => n.handle_indirect_ack(
                            id(p.target.expect("validated target")),
                            p.sequence,
                            &bytes,
                        ),
                        Kind::JoinResponse => n.handle_join_response(
                            p.roster
                                .iter()
                                .map(|r| NodeRecord {
                                    node_id: id(r.peer),
                                    state: member_state(r.state),
                                    incarnation: r.incarnation,
                                })
                                .collect(),
                        ),
                    };
                    (p.to, output)
                }
            };
            let (notices, packets) = actions(at, output)?;
            let views = nodes
                .iter()
                .enumerate()
                .map(|(i, n)| {
                    Ok(View {
                        at: Node(i as u8),
                        incarnation: n.members().self_incarnation(),
                        members: n
                            .members()
                            .all_members()
                            .iter()
                            .map(|r| record(r.node_id, r.state, r.incarnation))
                            .collect::<Result<Vec<_>, crate::Failure>>()?,
                    })
                })
                .collect::<Result<Vec<_>, crate::Failure>>()?;
            for p in &packets {
                frames.insert(
                    FrameRef {
                        source: step.id,
                        to: p.to,
                        kind: p.kind,
                    },
                    p.clone(),
                );
            }
            observation.events.push(Event {
                step: step.id,
                notices,
                packets,
                views,
                authored,
            });
            verify(&expected, observation.events.last().expect("just recorded"))?;
            // A captured, already-checked packet becomes the next input verbatim.
            // In particular equal-priority piggyback order is not predicted:
            // processing that real order may affect later dissemination budgets.
            for p in &observation.events.last().expect("just recorded").packets {
                model.frames.insert(
                    FrameRef {
                        source: step.id,
                        to: p.to,
                        kind: p.kind,
                    },
                    p.clone(),
                );
            }
        }
        Ok(())
    }
    /// Remove a block and its causal descendants; never renumber producer IDs or
    /// rewrite incarnation/sequence values. Revalidate each survivor against the
    /// independent model so references to outputs no longer emitted are removed.
    pub fn reductions(&self) -> Vec<Self> {
        let mut result = Vec::new();
        let mut width = self.steps.len().max(1) / 2;
        if width == 0 {
            width = 1;
        }
        loop {
            for start in (0..self.steps.len()).step_by(width) {
                let mut model = Model::new();
                let mut steps = Vec::new();
                for (i, step) in self.steps.iter().enumerate() {
                    if (start..start + width).contains(&i) {
                        continue;
                    }
                    let mut candidate = model.clone();
                    if candidate.advance(step).is_ok() {
                        model = candidate;
                        steps.push(step.clone());
                    }
                }
                let case = Self { steps };
                if case.steps.len() < self.steps.len() && case.validate().is_ok() {
                    result.push(case);
                }
            }
            if width == 1 {
                break;
            }
            width /= 2;
        }
        result
    }
}

struct Builder {
    case: Case,
    model: Model,
}
impl Builder {
    fn new() -> Self {
        Self {
            case: Case { steps: Vec::new() },
            model: Model::new(),
        }
    }
    fn push(&mut self, op: Op) -> u32 {
        let id = self.case.steps.len() as u32;
        let step = Step { id, op };
        self.model
            .advance(&step)
            .expect("generator emits valid SWIM moves");
        self.case.steps.push(step);
        id
    }
    fn deliver(&mut self, source: u32, to: u8, kind: Kind) -> u32 {
        self.push(Op::Deliver {
            frame: FrameRef {
                source,
                to: Node(to),
                kind,
            },
        })
    }
    fn ping(&mut self, at: u8, from: u8, updates: Vec<u32>) -> u32 {
        self.push(Op::Ping {
            at: Node(at),
            from: Node(from),
            sequence: 77,
            updates,
        })
    }
    fn author(&self, at: Node, peer: Node, state: State) -> Op {
        let n = &self.model.nodes[at.0 as usize];
        let incarnation = if at == peer {
            n.incarnation
        } else {
            n.members[&peer].incarnation
        };
        Op::Author {
            at,
            peer,
            state,
            incarnation,
        }
    }
    fn fail(&mut self, at: u8, peer: u8) -> u32 {
        self.push(Op::SendFailed {
            at: Node(at),
            peer: Node(peer),
        })
    }
    fn tick(&mut self, at: u8, millis: u64) -> u32 {
        self.push(Op::Tick {
            at: Node(at),
            millis,
        })
    }
}

/// Every generated case starts with a composed consumer-visible lifecycle, then
/// varies schedules and inputs using current authored/frame/member/probe state.
pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut rng = (seed ^ 0x9e3779b97f4a7c15).max(1);
    let mut next = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    (0..count)
        .map(|_| {
            let mut b = Builder::new();
            let join = b.push(Op::Join {
                at: Node(0),
                from: Node(1),
            });
            b.deliver(join, 1, Kind::JoinResponse);
            let readmission = b.push(Op::Join {
                at: Node(1),
                from: Node(0),
            });
            b.push(Op::Duplicate {
                frame: FrameRef {
                    source: join,
                    to: Node(1),
                    kind: Kind::JoinResponse,
                },
            });
            b.push(Op::Join {
                at: Node(0),
                from: Node(1),
            });
            b.fail(0, 3); // unknown rejection
            let probe = b.fail(0, 1);
            b.push(Op::Ack {
                at: Node(0),
                from: Node(2),
                sequence: 1,
                updates: vec![],
            });
            b.push(Op::Ack {
                at: Node(0),
                from: Node(1),
                sequence: 99,
                updates: vec![],
            });
            b.push(Op::IndirectAck {
                at: Node(0),
                target: Node(1),
                sequence: 1,
                updates: vec![],
            }); // wrong phase
            let ack = b.deliver(probe, 1, Kind::Ping);
            b.deliver(ack, 0, Kind::Ack);
            b.push(Op::Duplicate {
                frame: FrameRef {
                    source: ack,
                    to: Node(0),
                    kind: Kind::Ack,
                },
            });
            b.tick(0, 6); // valid direct ack prevents suspicion
            b.push(Op::Join {
                at: Node(0),
                from: Node(2),
            });
            let probe = b.fail(0, 1);
            b.push(Op::Lose {
                frame: FrameRef {
                    source: probe,
                    to: Node(1),
                    kind: Kind::Ping,
                },
            });
            let req = b.tick(0, 3);
            let relay = b.deliver(req, 2, Kind::PingReq);
            let ack = b.deliver(relay, 1, Kind::Ping);
            let forward = b.deliver(ack, 2, Kind::Ack);
            b.deliver(forward, 0, Kind::IndirectAck);
            b.tick(0, 3); // indirect success
            b.push(Op::PingReq {
                at: Node(2),
                from: Node(0),
                target: Node(1),
                sequence: 88,
                updates: vec![],
            });
            b.push(Op::Ack {
                at: Node(2),
                from: Node(1),
                sequence: 89,
                updates: vec![],
            });
            b.push(Op::Ack {
                at: Node(2),
                from: Node(3),
                sequence: 88,
                updates: vec![],
            });
            b.push(Op::Ack {
                at: Node(2),
                from: Node(1),
                sequence: 88,
                updates: vec![],
            });
            b.fail(0, 1);
            b.push(Op::Ack {
                at: Node(0),
                from: Node(1),
                sequence: 1,
                updates: vec![],
            }); // stale sequence
            b.push(Op::Ack {
                at: Node(0),
                from: Node(2),
                sequence: 3,
                updates: vec![],
            }); // wrong peer
            b.tick(0, 3);
            b.tick(0, 3); // rejected ACKs must not prevent Suspect
            let accusation = b.push(b.author(Node(0), Node(1), State::Suspect));
            let refute = b.ping(1, 0, vec![accusation]);
            b.deliver(refute, 0, Kind::Ack); // higher incarnation cancels death, not by stale probe ACK
            b.ping(1, 0, vec![accusation]); // stale accusation cannot refute again
            b.tick(0, 10);
            b.fail(0, 1);
            b.tick(0, 3);
            b.tick(0, 3);
            b.tick(0, 10); // real silence -> Dead
            b.fail(0, 1); // dead rejection
            // A delayed join self-report legally re-admits Dead at a LOWER incarnation.
            b.deliver(readmission, 0, Kind::JoinResponse);
            let alive = b.push(b.author(Node(1), Node(1), State::Alive));
            b.ping(0, 1, vec![alive]);
            b.push(Op::Leave { at: Node(1) });
            let leave = b.ping(1, 0, vec![]);
            b.deliver(leave, 0, Kind::Ack);
            b.push(Op::Leave { at: Node(1) });
            for _ in 0..8 {
                b.ping(1, 0, vec![]);
            } // bounded dissemination exhausts
            for _ in 0..64 {
                let at = Node((next() % NODES as u64) as u8);
                let peer = Node((at.0 + 1 + (next() % 3) as u8) % NODES);
                let op = match next() % 11 {
                    0 => Op::Tick {
                        at,
                        millis: [0, 2, 3, 10][(next() % 4) as usize],
                    },
                    1 => Op::Join { at, from: peer },
                    2 => Op::Leave { at },
                    3 => Op::SendFailed { at, peer },
                    4 => {
                        let target = b.model.nodes[at.0 as usize]
                            .members
                            .keys()
                            .next()
                            .copied()
                            .unwrap_or(at);
                        b.author(at, target, State::Suspect)
                    }
                    5 => {
                        let probe = b.model.nodes[at.0 as usize].probe;
                        Op::Ack {
                            at,
                            from: probe.map_or(peer, |p| p.peer),
                            sequence: probe.map_or(77, |p| p.sequence + next() % 2),
                            updates: vec![],
                        }
                    }
                    6 => Op::PingReq {
                        at,
                        from: peer,
                        target: Node(
                            (0..NODES)
                                .find(|n| *n != at.0 && *n != peer.0)
                                .expect("third node"),
                        ),
                        sequence: next() % 8,
                        updates: vec![],
                    },
                    7..=9 => {
                        let eligible: Vec<_> = b
                            .model
                            .frames
                            .keys()
                            .filter(|f| !b.model.lost.contains(f))
                            .copied()
                            .collect();
                        if eligible.is_empty() {
                            Op::Ping {
                                at,
                                from: peer,
                                sequence: next() % 8,
                                updates: vec![],
                            }
                        } else {
                            let frame = eligible[(next() as usize) % eligible.len()];
                            if next() % 4 == 0 {
                                Op::Lose { frame }
                            } else if b.model.delivered.contains(&frame) {
                                Op::Duplicate { frame }
                            } else {
                                Op::Deliver { frame }
                            }
                        }
                    }
                    _ => {
                        let sources: Vec<_> = b.model.sources.keys().copied().collect();
                        let updates = if next() % 2 == 0 {
                            vec![sources[(next() as usize) % sources.len()]]
                        } else {
                            vec![]
                        };
                        Op::Ping {
                            at,
                            from: peer,
                            sequence: next() % 8,
                            updates,
                        }
                    }
                };
                b.push(op);
            }
            b.case
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn negative_observation_preserves_failure_under_reduction() {
        let case = Case {
            steps: vec![
                Step {
                    id: 0,
                    op: Op::Tick {
                        at: Node(0),
                        millis: 1,
                    },
                },
                Step {
                    id: 1,
                    op: Op::Join {
                        at: Node(0),
                        from: Node(1),
                    },
                },
                Step {
                    id: 2,
                    op: Op::Tick {
                        at: Node(2),
                        millis: 0,
                    },
                },
            ],
        };
        // This tests the oracle, not a fault-injected SUT: erase a real admission
        // notice from a copied observation and demand the same invariant after shrink.
        let check = |case: &Case| -> Result<(), crate::Failure> {
            let actual = case.execute()?;
            if let Some(event) = actual.events.iter().find(|e| !e.notices.is_empty()) {
                let mut damaged = event.clone();
                damaged.notices.clear();
                verify(event, &damaged)
            } else {
                Ok(())
            }
        };
        let failure = check(&case).expect_err("missing consumer notice must fail");
        assert_eq!(failure.invariant, "swim.membership_notices");
        let saved = crate::SavedCase {
            schema_version: 1,
            generator_version: 1,
            seed: 0,
            program: crate::Program::Swim(case),
        };
        let minimized = crate::minimize(&saved, &failure, |candidate| {
            let crate::Program::Swim(case) = &candidate.program else {
                panic!("SWIM shrink changed language");
            };
            check(case)
        });
        let crate::Program::Swim(reduced) = minimized.program else {
            panic!("SWIM shrink changed language");
        };
        reduced.validate().unwrap();
        assert_eq!(check(&reduced).unwrap_err().invariant, failure.invariant);
        assert!(matches!(
            reduced.steps.as_slice(),
            [Step {
                id: 1,
                op: Op::Join { .. }
            }]
        ));
    }
}
