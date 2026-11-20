use super::*;

struct Random(u64);
impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }
    fn pick(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }
}

struct Builder {
    instructions: Vec<Instruction>,
    model: Model,
}
impl Builder {
    fn new() -> Self {
        Self {
            instructions: Vec::new(),
            model: Model::new(),
        }
    }
    fn push(&mut self, op: Op) -> Id {
        let id = self.instructions.len() as Id;
        let instruction = Instruction { id, op };
        self.model
            .apply(&instruction)
            .expect("generator maintains program dependencies");
        self.instructions.push(instruction);
        id
    }
    fn frame(&self, producer: Id, predicate: impl Fn(&Body) -> bool) -> FrameId {
        *self
            .model
            .frames
            .iter()
            .find(|(id, frame)| id.producer == producer && predicate(&frame.frame.body))
            .expect("seed program produces its referenced frame")
            .0
    }
    fn deliver(&mut self, frame: FrameId) -> Id {
        self.push(Op::DeliverFrame { frame })
    }
    fn membership(&mut self, at: Node, event: Id, order: [Service; 3]) {
        for observer in order {
            self.push(Op::DeliverMembership {
                at,
                observer,
                event,
            });
        }
    }
    fn sync_deliver(&mut self, at: Node, peer: Node, service: Service) -> FrameId {
        let producer = self.push(Op::SyncTo { at, peer, service });
        let frame = self.frame(producer, |_| true);
        self.deliver(frame);
        frame
    }
}

fn claim(actor: Actor, owner: Node, generation: u64) -> Claim {
    Claim {
        actor,
        owner,
        generation,
        tamper: None,
    }
}

fn seed_program(random: &mut Random) -> Builder {
    let mut b = Builder::new();
    let owner = random.pick(NODES) as Node;
    let observer = 1 - owner;
    let a = random.pick(ACTORS) as Actor;
    let c = claim(a, owner, 7);
    let order = if random.pick(2) == 0 {
        [Service::Directory, Service::Registry, Service::Metadata]
    } else {
        [Service::Metadata, Service::Directory, Service::Registry]
    };
    b.push(Op::NewCallback {
        callback: 0,
        kind: CallbackKind::Watch,
    });
    b.push(Op::WatchRoutes {
        at: observer,
        callback: 0,
    });
    b.push(Op::NewCallback {
        callback: 1,
        kind: CallbackKind::Completion,
    });
    b.push(Op::RegisterClaim {
        at: owner,
        claim: c,
    });
    b.push(Op::RegisterName {
        at: owner,
        actor: a,
    });
    let name_frame = b.sync_deliver(owner, observer, Service::Registry);
    b.push(Op::SetRelay {
        at: owner,
        value: Some(random.pick(4) as u8),
    });
    b.push(Op::SetNodeName {
        at: owner,
        value: random.pick(4) as u8,
    });
    b.sync_deliver(owner, observer, Service::Metadata);

    // The offer is real encoded egress. Its receiver has not admitted the host,
    // so it caches the claim without acknowledging or installing a route.
    let offer10 = b.push(Op::EnsureRoute {
        at: owner,
        claim: c,
        peer: observer,
        attempt: 10,
        callback: 1,
    });
    let offered10 = b.frame(offer10, |body| matches!(body, Body::Offer { .. }));
    b.deliver(offered10);
    b.push(Op::ReplayFrame { frame: offered10 });
    b.push(Op::Resolve {
        at: observer,
        actor: a,
    });
    let first_open = b.push(Op::Connect { peer: owner });
    let old_close = b.push(Op::Disconnect {
        connection: first_open,
    });
    let replacement = b.push(Op::Connect { peer: owner });
    let install = b.push(Op::DeliverMembership {
        at: observer,
        observer: Service::Directory,
        event: replacement,
    });
    let ack10 = b.frame(install, |body| {
        matches!(body, Body::Ack { attempt: 10, .. })
    });
    for service in [Service::Registry, Service::Metadata] {
        b.push(Op::DeliverMembership {
            at: observer,
            observer: service,
            event: replacement,
        });
    }
    b.push(Op::Observe { at: observer });

    // Supersession: a held ACK for 10 must not complete 11. Deliberate wrong
    // actor/peer/generation ACKs are legal rejected protocol inputs.
    let offer11 = b.push(Op::EnsureRoute {
        at: owner,
        claim: c,
        peer: observer,
        attempt: 11,
        callback: 1,
    });
    b.deliver(ack10);
    b.push(Op::ReplayFrame { frame: ack10 });
    for (from, actor, generation) in [(owner, a, 7), (observer, 1 - a, 7), (observer, a, 6)] {
        b.push(Op::Ack {
            at: owner,
            from,
            actor,
            generation,
            attempt: 11,
        });
    }
    let offered11 = b.frame(offer11, |body| matches!(body, Body::Offer { .. }));
    let received11 = b.deliver(offered11);
    let ack11 = b.frame(received11, |body| {
        matches!(body, Body::Ack { attempt: 11, .. })
    });
    b.deliver(ack11);
    b.push(Op::ReplayFrame { frame: ack11 });
    b.push(Op::EnsureRoute {
        at: owner,
        claim: c,
        peer: observer,
        attempt: 11,
        callback: 1,
    });
    // Actual route use: the real directory route view must select the owner
    // host for a typed application frame, not merely expose a route count.
    b.push(Op::SendApplication {
        at: observer,
        actor: a,
        payload: (random.next() as u8).max(1),
    });

    // Every stale/forged/losing registration is an executed operation, with
    // independent winner and watcher expectations, not a generator discard.
    for forged in [
        Claim {
            generation: 99,
            tamper: Some(Tamper::Generation { signed: 7 }),
            ..c
        },
        Claim {
            tamper: Some(Tamper::Host { signer: observer }),
            ..c
        },
        claim(a, owner, 6),
    ] {
        b.push(Op::RegisterClaim {
            at: observer,
            claim: forged,
        });
    }
    b.push(Op::EnsureRoute {
        at: owner,
        claim: Claim {
            generation: 99,
            tamper: Some(Tamper::Generation { signed: 7 }),
            ..c
        },
        peer: observer,
        attempt: 12,
        callback: 1,
    });
    b.push(Op::EnsureRoute {
        at: owner,
        claim: claim(a, observer, 7),
        peer: observer,
        attempt: 13,
        callback: 1,
    });

    // Old disconnect cannot evict the replacement or tombstone its name.
    b.membership(observer, old_close, order);
    b.membership(observer, old_close, order);
    b.membership(observer, first_open, order);
    b.push(Op::Resolve {
        at: observer,
        actor: a,
    });
    b.push(Op::Observe { at: observer });
    // Terminal dominates Alive within one generation, even when delayed Alive
    // arrives again. A later connection restores the cached route, not the name.
    let close = b.push(Op::Disconnect {
        connection: replacement,
    });
    b.membership(observer, close, order);
    b.membership(observer, replacement, order);
    b.push(Op::Observe { at: observer });
    let rejoin = b.push(Op::Connect { peer: owner });
    b.membership(observer, rejoin, order);
    b.push(Op::ReplayFrame { frame: name_frame });
    b.push(Op::SendApplication {
        at: observer,
        actor: a,
        payload: 2,
    });
    b.membership(observer, close, order);
    b.push(Op::Observe { at: observer });
    b.push(Op::Resolve {
        at: observer,
        actor: a,
    });

    b.push(Op::SetRelay {
        at: owner,
        value: None,
    });
    let clear = b.sync_deliver(owner, observer, Service::Metadata);
    b.push(Op::ReplayFrame { frame: clear });
    b.push(Op::UnregisterName { at: owner });
    b.sync_deliver(owner, observer, Service::Registry);
    // Equal-generation competing valid claims use bytewise NodeId order.
    b.push(Op::RegisterClaim {
        at: observer,
        claim: claim(1 - a, owner, 0),
    });
    b.push(Op::RegisterClaim {
        at: observer,
        claim: claim(1 - a, observer, 0),
    });
    b.push(Op::RegisterClaim {
        at: observer,
        claim: claim(1 - a, owner, 0),
    });
    b.push(Op::DropCallback { callback: 0 });
    b.push(Op::RegisterClaim {
        at: observer,
        claim: claim(a, owner, 8),
    });
    // A genuine but losing offer is cached/rejected without an ACK. Supersede
    // it with the winning generation, then drop the owner of its held ACK.
    let losing = b.push(Op::EnsureRoute {
        at: owner,
        claim: c,
        peer: observer,
        attempt: 14,
        callback: 1,
    });
    b.deliver(b.frame(losing, |body| matches!(body, Body::Offer { .. })));
    let peer_connection = b.push(Op::Connect { peer: observer });
    b.push(Op::DeliverMembership {
        at: owner,
        observer: Service::Directory,
        event: peer_connection,
    });
    let cancelled = b.push(Op::EnsureRoute {
        at: owner,
        claim: claim(a, owner, 8),
        peer: observer,
        attempt: 17,
        callback: 1,
    });
    let accepted = b.deliver(b.frame(cancelled, |body| matches!(body, Body::Offer { .. })));
    let cancelled_ack = b.frame(accepted, |body| matches!(body, Body::Ack { .. }));
    let peer_closed = b.push(Op::Disconnect {
        connection: peer_connection,
    });
    b.push(Op::DeliverMembership {
        at: owner,
        observer: Service::Directory,
        event: peer_closed,
    });
    b.deliver(cancelled_ack);
    let current = b.push(Op::EnsureRoute {
        at: owner,
        claim: claim(a, owner, 8),
        peer: observer,
        attempt: 15,
        callback: 1,
    });
    let installed = b.deliver(b.frame(current, |body| matches!(body, Body::Offer { .. })));
    let held = b.frame(installed, |body| matches!(body, Body::Ack { .. }));
    b.push(Op::DropCallback { callback: 1 });
    b.deliver(held);
    b.push(Op::EnsureRoute {
        at: owner,
        claim: c,
        peer: observer,
        attempt: 16,
        callback: 1,
    });
    let sync = b.push(Op::SyncTo {
        at: observer,
        peer: owner,
        service: Service::Directory,
    });
    let drop = b.frame(sync, |_| true);
    b.push(Op::DropFrame { frame: drop });
    b.push(Op::StepActors {
        at: observer,
        budget: random.pick(5) as u8,
    });
    b
}

fn extend(b: &mut Builder, random: &mut Random) {
    // New callbacks are reused throughout the generated suffix; old dead
    // callbacks remain selectable to exercise their specified no-op behavior.
    b.push(Op::NewCallback {
        callback: 2,
        kind: CallbackKind::Completion,
    });
    b.push(Op::NewCallback {
        callback: 3,
        kind: CallbackKind::Watch,
    });
    b.push(Op::WatchRoutes {
        at: random.pick(NODES) as Node,
        callback: 3,
    });
    for _ in 0..80 {
        let at = random.pick(NODES) as Node;
        let peer = 1 - at;
        let a = random.pick(ACTORS) as Actor;
        let winner = b.model.nodes[at as usize].claims[a as usize];
        let generation = winner.map_or(0, |c| c.generation);
        let service = [Service::Directory, Service::Registry, Service::Metadata][random.pick(3)];
        let op = match random.pick(20) {
            0 => Op::Connect { peer },
            1 => {
                let available: Vec<_> = b
                    .model
                    .events
                    .iter()
                    .filter(|(id, e)| !e.dead && !b.model.closed.contains(*id))
                    .map(|(id, _)| *id)
                    .collect();
                if available.is_empty() {
                    Op::Connect { peer }
                } else {
                    Op::Disconnect {
                        connection: available[random.pick(available.len())],
                    }
                }
            }
            2 | 3 => {
                let events: Vec<_> = b
                    .model
                    .events
                    .iter()
                    .filter(|(_, e)| e.peer != at)
                    .map(|(id, _)| *id)
                    .collect();
                if events.is_empty() {
                    Op::Connect { peer }
                } else {
                    Op::DeliverMembership {
                        at,
                        observer: service,
                        event: events[random.pick(events.len())],
                    }
                }
            }
            4 | 5 => {
                let change = random.pick(4);
                let generation = match change {
                    0 => generation.saturating_sub(1),
                    1 => generation,
                    _ => generation + 1,
                };
                let owner = random.pick(NODES) as Node;
                let tamper = (change == 3).then_some(Tamper::Generation {
                    signed: generation + 1,
                });
                Op::RegisterClaim {
                    at,
                    claim: Claim {
                        actor: a,
                        owner,
                        generation,
                        tamper,
                    },
                }
            }
            6 => Op::RegisterName { at, actor: a },
            7 => Op::UnregisterName { at },
            8 => Op::SetRelay {
                at,
                value: if random.pick(3) == 0 {
                    None
                } else {
                    Some(random.pick(4) as u8)
                },
            },
            9 => Op::SetNodeName {
                at,
                value: random.pick(4) as u8,
            },
            10 => Op::SyncTo { at, peer, service },
            11..=13 => {
                let frames: Vec<_> = b
                    .model
                    .frames
                    .iter()
                    .filter(|(_, f)| !f.dropped)
                    .map(|(id, f)| (*id, f.delivered))
                    .collect();
                if frames.is_empty() {
                    Op::Observe { at }
                } else {
                    let (frame, delivered) = frames[random.pick(frames.len())];
                    if delivered {
                        Op::ReplayFrame { frame }
                    } else if random.pick(4) == 0 {
                        Op::DropFrame { frame }
                    } else {
                        Op::DeliverFrame { frame }
                    }
                }
            }
            14 => {
                let pending = b.model.nodes[at as usize].attempts.get(&a);
                let prefer_pending = random.pick(3) == 0;
                let (claim, attempt) = if prefer_pending && let Some(p) = pending {
                    (claim(a, at, p.request.generation), p.request.attempt)
                } else {
                    (claim(a, at, generation), 20 + random.pick(16) as u64)
                };
                Op::EnsureRoute {
                    at,
                    claim,
                    peer,
                    attempt,
                    callback: if random.pick(4) == 0 { 1 } else { 2 },
                }
            }
            15 => {
                let pending = b.model.nodes[at as usize].attempts.get(&a);
                let request = pending.map(|p| p.request).unwrap_or(Request {
                    peer,
                    actor: a,
                    generation,
                    attempt: 0,
                });
                Op::Ack {
                    at,
                    from: request.peer,
                    actor: a,
                    generation: request.generation,
                    attempt: request.attempt + (random.pick(2) as u64),
                }
            }
            16 => Op::DropCallback {
                callback: [0, 1, 2, 3][random.pick(4)],
            },
            17 => Op::StepActors {
                at,
                budget: random.pick(5) as u8,
            },
            18 => Op::Resolve { at, actor: a },
            _ => Op::Observe { at },
        };
        b.push(op);
    }
    for at in 0..NODES as Node {
        // Force observable full records, including metadata generations, at the
        // end even if generated scheduling intentionally dropped all broadcasts.
        for service in [Service::Directory, Service::Registry, Service::Metadata] {
            b.push(Op::SyncTo {
                at,
                peer: 1 - at,
                service,
            });
        }
        b.push(Op::Observe { at });
    }
}

pub(super) fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut random = Random(seed);
    (0..count)
        .map(|_| {
            let mut builder = seed_program(&mut random);
            extend(&mut builder, &mut random);
            Case {
                instructions: builder.instructions,
            }
        })
        .collect()
}
