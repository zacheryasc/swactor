use std::sync::Arc;

use distribution::membership_actor::{ObservedMembershipTransition, TransportMembershipActor};
use distribution::messages::{JoinRequest, MembershipGossip, MembershipPeer};
use distribution::swim::actor::{SharedPeerDirectory, SwimIn};
use distribution::types::{MemberState, NodeId};
use parking_lot::Mutex;
use swactor::actor::{ActorAddress, ActorInterface};
use swactor::runtime::{Ctx, Runtime, RuntimeConfig, RuntimeParts};
use swactor::std::StdExtension;
use swactor_engine::{Engine, SteppingBackend};

const LOCAL: NodeId = NodeId([1; 32]);
const PEER: NodeId = NodeId([2; 32]);
const OTHER: NodeId = NodeId([3; 32]);

struct WireRecorder(Arc<Mutex<Vec<SwimIn>>>);

impl ActorInterface for WireRecorder {
    type Incoming = SwimIn;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx<'_>, message: SwimIn) {
        self.0.lock().push(message);
    }
}

struct TransitionRecorder(Arc<Mutex<Vec<ObservedMembershipTransition>>>);

impl ActorInterface for TransitionRecorder {
    type Incoming = ObservedMembershipTransition;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx<'_>, message: ObservedMembershipTransition) {
        self.0.lock().push(message);
    }
}

fn peer(node_id: NodeId) -> MembershipPeer {
    MembershipPeer {
        node_id,
        direct_addrs: Vec::new(),
        relay_url: None,
    }
}

fn roster() -> SwimIn {
    SwimIn::MembershipGossip(MembershipGossip {
        from: peer(OTHER),
        peers: vec![peer(PEER)],
        leaving: false,
    })
}

struct MembershipHarness {
    runtime: Runtime,
    _engine: Engine,
    backend: SteppingBackend,
    actor: ActorAddress,
    wire: Arc<Mutex<Vec<SwimIn>>>,
    transitions: Arc<Mutex<Vec<ObservedMembershipTransition>>>,
}

impl MembershipHarness {
    fn new() -> Self {
        let parts = RuntimeParts::new(RuntimeConfig::default())
            .with_extension(Arc::new(StdExtension::new()));
        let runtime = parts.runtime().clone();
        let backend = SteppingBackend::new();
        let engine = Engine::new(parts, backend.clone()).expect("create stepping engine");
        let wire = Arc::new(Mutex::new(Vec::new()));
        let wire_actor = runtime.spawn(WireRecorder(wire.clone())).unwrap();
        let transitions = Arc::new(Mutex::new(Vec::new()));
        let observer = runtime
            .spawn(TransitionRecorder(transitions.clone()))
            .unwrap();
        let directory = SharedPeerDirectory::new();
        directory.bind(PEER, wire_actor, 0);
        let actor = runtime
            .spawn(TransportMembershipActor::new(
                LOCAL,
                Arc::new(directory),
                observer,
            ))
            .unwrap();
        Self {
            runtime,
            _engine: engine,
            backend,
            actor,
            wire,
            transitions,
        }
    }

    fn send(&self, message: SwimIn) {
        self.runtime.send_to(self.actor, message).unwrap();
        // Dispatch membership input, then its synchronous recording sinks.
        self.backend.step();
        self.backend.step();
    }

    fn take_join_request(&self) {
        let mut wire = self.wire.lock();
        assert!(
            matches!(wire.as_slice(), [SwimIn::JoinRequest(request)] if request.from == LOCAL),
            "each concrete discovery must emit exactly one admission request"
        );
        wire.clear();
    }
}

#[test]
fn failed_admission_waits_for_a_later_roster_or_explicit_join() {
    let harness = MembershipHarness::new();
    harness.send(SwimIn::Join { seeds: vec![PEER] });
    harness.take_join_request();

    harness.send(roster());
    assert!(
        harness.wire.lock().is_empty(),
        "pending admission suppresses duplicate rosters"
    );
    harness.send(SwimIn::SendFailed { to: OTHER });
    harness.send(roster());
    assert!(
        harness.wire.lock().is_empty(),
        "another peer's failure must not release admission"
    );

    harness.send(SwimIn::SendFailed { to: PEER });
    assert!(
        harness.wire.lock().is_empty(),
        "failure must not immediately retry"
    );
    assert!(
        harness.transitions.lock().is_empty(),
        "unadmitted peers must not become dead"
    );

    harness.send(roster());
    harness.take_join_request();
    harness.send(roster());
    assert!(
        harness.wire.lock().is_empty(),
        "the new attempt is pending again"
    );

    harness.send(SwimIn::SendFailed { to: PEER });
    assert!(harness.wire.lock().is_empty());
    harness.send(SwimIn::Join { seeds: vec![PEER] });
    harness.take_join_request();
    harness.send(SwimIn::Join { seeds: vec![PEER] });
    assert!(
        harness.wire.lock().is_empty(),
        "duplicate explicit joins remain suppressed"
    );
    assert!(harness.transitions.lock().is_empty());
}

#[test]
fn send_failure_preserves_established_membership() {
    let harness = MembershipHarness::new();
    harness.send(SwimIn::TransportConnected {
        peer: peer(PEER),
        local: peer(LOCAL),
        generation: 1,
    });
    assert!(matches!(
        harness.wire.lock().as_slice(),
        [SwimIn::MembershipGossip(_)]
    ));
    harness.wire.lock().clear();

    harness.send(SwimIn::SendFailed { to: PEER });
    harness.send(roster());
    harness.send(SwimIn::Join { seeds: vec![PEER] });
    assert!(
        harness.wire.lock().is_empty(),
        "an established peer must not be readmitted on send failure"
    );
    let transitions = harness.transitions.lock();
    assert!(matches!(
        transitions.as_slice(),
        [ObservedMembershipTransition {
            peer: PEER,
            from: None,
            to: MemberState::Alive,
            ..
        }]
    ));
    drop(transitions);

    harness.send(SwimIn::JoinRequest(JoinRequest { from: PEER }));
    let wire = harness.wire.lock();
    let [SwimIn::JoinResponse(response)] = wire.as_slice() else {
        panic!("expected only the requested roster response");
    };
    assert_eq!(response.members.len(), 2);
    assert!(
        response
            .members
            .iter()
            .any(|member| { member.node_id == PEER && member.state == MemberState::Alive })
    );
}

#[test]
fn connection_observations_converge_for_every_order_and_duplicate() {
    // All permutations of open/terminal observations across two generations.
    // A terminal can arrive before its open; every message is also duplicated.
    for a in 0..4 {
        for b in 0..4 {
            for c in 0..4 {
                for d in 0..4 {
                    let order = [a, b, c, d];
                    if (0..4).any(|i| order[..i].contains(&order[i])) {
                        continue;
                    }
                    for latest_closed in [false, true] {
                        let harness = MembershipHarness::new();
                        let mut expected = None;
                        for index in order {
                            if index == 3 && !latest_closed {
                                continue;
                            }
                            let generation = 1 + index / 2;
                            let state = if index % 2 == 0 {
                                MemberState::Alive
                            } else {
                                MemberState::Dead
                            };
                            let version = (generation, state);
                            for _ in 0..2 {
                                let before = harness.transitions.lock().len();
                                let message = if state == MemberState::Alive {
                                    SwimIn::TransportConnected {
                                        peer: peer(PEER),
                                        local: peer(LOCAL),
                                        generation,
                                    }
                                } else {
                                    SwimIn::TransportDisconnected {
                                        peer: PEER,
                                        generation,
                                    }
                                };
                                harness.send(message);
                                if expected.is_none_or(|current| version > current) {
                                    expected = Some(version);
                                    let transitions = harness.transitions.lock();
                                    assert_eq!(transitions.len(), before + 1);
                                    let transition = transitions.last().unwrap();
                                    assert_eq!((transition.incarnation, transition.to), version);
                                } else {
                                    assert_eq!(harness.transitions.lock().len(), before);
                                }
                            }
                        }
                        harness.wire.lock().clear();
                        harness.send(SwimIn::JoinRequest(JoinRequest { from: PEER }));
                        let wire = harness.wire.lock();
                        let [SwimIn::JoinResponse(response)] = wire.as_slice() else {
                            panic!("expected current roster");
                        };
                        assert_eq!(
                            response.members.iter().any(|member| member.node_id == PEER),
                            !latest_closed,
                            "order {order:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn unversioned_delayed_leave_cannot_remove_a_reconnected_peer() {
    let harness = MembershipHarness::new();
    harness.send(SwimIn::TransportConnected {
        peer: peer(PEER),
        local: peer(LOCAL),
        generation: 2,
    });
    harness.send(SwimIn::MembershipGossip(MembershipGossip {
        from: peer(PEER),
        peers: Vec::new(),
        leaving: true,
    }));
    harness.send(SwimIn::TransportDisconnected {
        peer: PEER,
        generation: 1,
    });
    assert_eq!(harness.transitions.lock().len(), 1);
    harness.wire.lock().clear();
    harness.send(SwimIn::JoinRequest(JoinRequest { from: PEER }));
    let wire = harness.wire.lock();
    let [SwimIn::JoinResponse(response)] = wire.as_slice() else {
        panic!("expected current roster");
    };
    assert!(response.members.iter().any(|member| member.node_id == PEER));
}
