//! Compare production arena ownership to a small interval and FIFO model.
#![cfg(target_os = "linux")]

use std::collections::VecDeque;

use data_plane::arena::{
    ArenaConfig, ArenaEvent, ArenaManager, ArenaRequest, LeaseRequestId, LeaseRing, NodeId,
    QuiescenceProof, RingId, RingLeaseRejection, RingSpec,
};
use data_plane::byte_ring::{self, ByteRingSpec, InstallError};
use proptest::prelude::*;
use proptest::test_runner::RngSeed;

// Multiples of a whole slot are aligned; requests can contend or fragment the arena.
const SLOT: u64 = byte_ring::DATA_OFFSET + 64;
#[derive(Clone, Copy, Debug)]
enum Op {
    Install(u8),
    Queue(u8),
    Release(u8),
    Cancel(u8),
    Shutdown,
}

struct Owner {
    ring: RingId,
    start: u64,
    end: u64,
}
struct Waiter {
    id: LeaseRequestId,
    size: u64,
    cancelled: bool,
}

struct Model {
    ceiling: u64,
    live: Vec<Owner>,
    waiters: VecDeque<Waiter>,
    stopped: bool,
}

impl Model {
    fn free(&self, start: u64, size: u64) -> bool {
        start + size <= self.ceiling
            && self
                .live
                .iter()
                .all(|o| o.end <= start || start + size <= o.start)
    }
    fn fits(&self, size: u64) -> bool {
        self.free(0, size) || self.live.iter().any(|o| self.free(o.end, size))
    }
    fn grant(&mut self, ring: RingId, start: u64, size: u64) {
        assert!(start.is_multiple_of(64) && self.free(start, size));
        assert!(self.live.iter().all(|o| o.ring != ring));
        self.live.push(Owner {
            ring,
            start,
            end: start + size,
        });
    }
    // Consume exactly the FIFO prefix eligible after a release or shutdown.
    fn settle(&mut self, events: &[ArenaEvent]) {
        let mut events = events.iter();
        while let Some(w) = self.waiters.front() {
            if !self.stopped && !w.cancelled && !self.fits(w.size) {
                break;
            }
            let w = self.waiters.pop_front().unwrap();
            let event = events.next().expect("missing waiter disposition");
            if w.cancelled {
                assert_eq!(
                    event,
                    &ArenaEvent::CancelledFreshLeaseReleased { request_id: w.id }
                );
            } else if self.stopped {
                assert_eq!(
                    event,
                    &ArenaEvent::RingLeaseRejected {
                        request_id: w.id,
                        reason: RingLeaseRejection::ArenaShuttingDown
                    }
                );
            } else {
                let ArenaEvent::RingLeased { lease } = event else {
                    panic!("expected grant for {:?}, got {event:?}", w.id)
                };
                assert_eq!(lease.request_id, w.id);
                assert_eq!(lease.layout.end_offset - lease.layout.start_offset, w.size);
                self.grant(lease.ring_id, lease.layout.start_offset, w.size);
            }
        }
        assert_eq!(
            events.next(),
            None,
            "unexpected disposition, possibly an orphan grant"
        );
    }
    fn step(&mut self, arena: &mut ArenaManager, id: LeaseRequestId, op: Op) {
        match op {
            Op::Install(n) | Op::Queue(n) => {
                let size = SLOT * u64::from(n);
                let capacity = size - byte_ring::DATA_OFFSET;
                let rejection = if self.stopped {
                    Some(RingLeaseRejection::ArenaShuttingDown)
                } else if size > self.ceiling {
                    Some(RingLeaseRejection::CannotFitWithinCeiling)
                } else {
                    None
                };
                let ready = self.waiters.is_empty() && self.fits(size);
                if matches!(op, Op::Install(_)) {
                    let result = byte_ring::install(
                        arena,
                        ByteRingSpec {
                            request_id: id.0,
                            generation: id.0,
                            alignment: 64,
                            capacity,
                        },
                    );
                    if let Some(reason) = rejection {
                        assert!(
                            matches!(result, Err(InstallError::LeaseRejected(r)) if r == reason)
                        );
                    } else if ready {
                        let h = result.unwrap();
                        self.grant(RingId(h.lease_id), h.offset, size);
                    } else {
                        assert!(matches!(result, Err(InstallError::LeaseUnavailable)));
                    }
                } else {
                    let events = arena.request(ArenaRequest::LeaseRing(LeaseRing {
                        request_id: id,
                        ring_spec: RingSpec {
                            header_bytes: byte_ring::DATA_OFFSET,
                            data_bytes: capacity,
                            alignment: 64,
                        },
                    }));
                    if let Some(reason) = rejection {
                        assert_eq!(
                            events,
                            [ArenaEvent::RingLeaseRejected {
                                request_id: id,
                                reason
                            }]
                        );
                    } else if ready {
                        let [ArenaEvent::RingLeased { lease }] = events.as_slice() else {
                            panic!("expected immediate grant, got {events:?}")
                        };
                        assert_eq!(lease.request_id, id);
                        assert_eq!(lease.layout.end_offset - lease.layout.start_offset, size);
                        self.grant(lease.ring_id, lease.layout.start_offset, size);
                    } else {
                        assert_eq!(events, [ArenaEvent::RingLeaseQueued { request_id: id }]);
                        self.waiters.push_back(Waiter {
                            id,
                            size,
                            cancelled: false,
                        });
                    }
                }
            }
            Op::Release(which) if !self.live.is_empty() => {
                let owner = self.live.remove(usize::from(which) % self.live.len());
                let events = arena.request(ArenaRequest::ReleaseRing {
                    ring_id: owner.ring,
                    proof: QuiescenceProof::verified(),
                });
                assert_eq!(
                    events.first(),
                    Some(&ArenaEvent::RingReleased {
                        ring_id: owner.ring,
                        start_offset: owner.start,
                        end_offset: owner.end
                    })
                );
                self.settle(&events[1..]);
            }
            Op::Cancel(which) if !self.waiters.is_empty() => {
                let index = usize::from(which) % self.waiters.len();
                let w = &mut self.waiters[index];
                assert!(
                    arena
                        .request(ArenaRequest::CancelLease { request_id: w.id })
                        .is_empty()
                );
                w.cancelled = true;
            }
            Op::Shutdown => {
                self.stopped = true;
                self.settle(&arena.request(ArenaRequest::Shutdown));
            }
            _ => (),
        }
        let sample = arena.sample(id.0);
        assert_eq!(sample.active_leases, self.live.len() as u64);
        assert_eq!(
            sample.pending_leases,
            self.waiters.iter().filter(|w| !w.cancelled).count() as u64
        );
        assert_eq!(
            sample.free_bytes,
            self.ceiling - self.live.iter().map(|o| o.end - o.start).sum::<u64>()
        );
    }
}

fn check(slots: u8, ops: &[Op]) {
    let ceiling = SLOT * u64::from(slots);
    let mut arena = ArenaManager::boot(ArenaConfig {
        node_id: NodeId(10),
        reservation_ceiling: ceiling,
        base_alignment: 64,
    })
    .unwrap();
    let mut model = Model {
        ceiling,
        live: vec![],
        waiters: VecDeque::new(),
        stopped: false,
    };
    for (step, &op) in ops.iter().enumerate() {
        model.step(&mut arena, LeaseRequestId(step as u64 + 1), op);
    }
    // No new requests: every eligible waiter must finish and all space must return.
    while !model.live.is_empty() {
        model.step(&mut arena, LeaseRequestId(0), Op::Release(0));
    }
    assert!(model.waiters.is_empty());
    assert_eq!(arena.sample(0).free_bytes, ceiling);
}

#[test]
fn fuzz_ir_arena_fixed_histories() {
    use Op::*;
    let ops = [Install(1), Queue(1), Release(0)];
    for mut schedule in 0..ops.len().pow(5) {
        let history: [Op; 5] = std::array::from_fn(|_| {
            let op = ops[schedule % ops.len()];
            schedule /= ops.len();
            op
        });
        check(1, &history);
    }
    // A two-slot FIFO head cannot fit the fragmented free space. A smaller
    // waiter must not bypass it; a cancelled waiter must never become an owner.
    check(
        3,
        &[
            Install(1),
            Install(1),
            Install(1),
            Queue(2),
            Queue(1),
            Queue(1),
            Cancel(1),
            Release(0),
            Release(1),
            Install(1),
            Release(0),
        ],
    );
    check(
        2,
        &[
            Install(2),
            Queue(1),
            Queue(2),
            Cancel(0),
            Shutdown,
            Install(1),
            Queue(1),
            Release(0),
        ],
    );
}

fn config() -> ProptestConfig {
    let mut config = ProptestConfig {
        cases: 128,
        ..ProptestConfig::default()
    };
    if let Ok(count) = std::env::var("DATA_PLANE_FUZZ_CASES") {
        config.cases = count
            .parse::<u32>()
            .expect("DATA_PLANE_FUZZ_CASES must be a count")
            .clamp(1, 1024);
    }
    if let Ok(seed) = std::env::var("DATA_PLANE_FUZZ_SEED") {
        config.rng_seed = RngSeed::Fixed(
            seed.parse()
                .expect("DATA_PLANE_FUZZ_SEED must be a decimal u64"),
        );
    }
    config
}

proptest! {
    #![proptest_config(config())]
    #[test]
    fn fuzz_ir_arena_generated_histories(slots in 1..=4u8, ops in prop::collection::vec(prop_oneof![
        6 => (1..=5u8).prop_map(Op::Install), 5 => (1..=5u8).prop_map(Op::Queue),
        5 => any::<u8>().prop_map(Op::Release), 3 => any::<u8>().prop_map(Op::Cancel), 1 => Just(Op::Shutdown),
    ], 1..=64)) { check(slots, &ops); }
}
