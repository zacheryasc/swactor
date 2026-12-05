//! Bounded Create/Offer histories. Setup receipts stay owned but uncompleted;
//! there is no lifecycle transition or release in this checker.

use std::path::Path;
use std::time::Duration;

use swactor_machine::model::{Offer, PlacementError};
use swactor_machine::service::{Created, Reply, ServiceError, SetupWork};
use swactor_machine::store::StoreError;

use super::super::request;
use super::{
    Engine, Fixture, Harness, IMAGE, Ledger, Limits, PAGE, Phase, RuntimeConfig, RuntimeParts,
    SteppingBackend, metadata, private_tempdir, raw, start, token,
};

// The two SMT groups in the isolated fixture (the third, single-CPU group
// is never offered). Their order here is the contract's topology order.
const CPUS: [[u32; 2]; 2] = [[2, 12], [41, u32::MAX]];
const KEYS: [&str; 3] = ["expired", "left", "right"];
const EXPIRED: usize = 0;
const LEFT: usize = 1;
const RIGHT: usize = 2;
const MAX_STEPS: usize = 16;
const EPOCH: i64 = 1;
type Id = [u8; 16];
type Effect = (Id, i64, i64); // instance, owner epoch, operation sequence

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Quota {
    groups: u8,
    ram: i64,
    workspace: i64,
}

const FULL: Quota = Quota {
    groups: 0b11,
    ram: 2 * PAGE,
    workspace: 2 * IMAGE,
};
const EMPTY: Quota = Quota {
    groups: 0,
    ram: 0,
    workspace: 0,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Need {
    cores: i64,
    ram: i64,
    workspace: i64,
}

const ONE: Need = Need {
    cores: 1,
    ram: PAGE,
    workspace: IMAGE,
};
const OTHER: Need = Need {
    ram: 2 * PAGE,
    ..ONE
};

#[derive(Clone, Copy, Debug)]
enum Mutation {
    Create(usize, Need),
    Offer(i64, Quota),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    Created(Id, bool), // instance ID, replay
    Offered(i64),
    Stale(i64),
    TokenConflict,
    NoCores,
    NoRam,
    NoWorkspace,
}

#[derive(Clone, Copy, Debug)]
enum ClientReply {
    Known(Verdict),
    Timeout,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Binding {
    key: usize,
    id: Id,
    need: Need,
    groups: u8,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Snapshot {
    offer: Quota,
    offer_revision: i64,
    state_revision: i64,
    rows: Vec<Binding>,
    held: Vec<(u32, Id)>,
    intents: Vec<Effect>,
    receipts: Vec<Effect>,
}

#[derive(Clone, Default)]
struct Model {
    offer: Quota,
    offer_revision: i64,
    state_revision: i64,
    rows: [Option<Binding>; KEYS.len()],
}

impl Model {
    fn apply(&mut self, mutation: Mutation, new_id: Option<Id>) -> Option<Verdict> {
        let (key, need) = match mutation {
            Mutation::Offer(expected, offer) => {
                if expected != self.offer_revision {
                    return Some(Verdict::Stale(self.offer_revision));
                }
                self.offer = offer;
                self.offer_revision += 1;
                self.state_revision += 1;
                return Some(Verdict::Offered(self.offer_revision));
            }
            Mutation::Create(key, need) => (key, need),
        };
        if let Some(row) = self.rows[key] {
            return Some(if row.need == need {
                Verdict::Created(row.id, true)
            } else {
                Verdict::TokenConflict
            });
        }
        let mut free = self.offer;
        for row in self.rows.iter().flatten() {
            free.groups &= !row.groups;
            free.ram -= row.need.ram;
            free.workspace -= row.need.workspace;
        }
        let mut chosen = 0_u8;
        for group in 0..CPUS.len() {
            if i64::from(chosen.count_ones()) == need.cores {
                break;
            }
            chosen |= free.groups & (1 << group);
        }
        if i64::from(chosen.count_ones()) < need.cores {
            return Some(Verdict::NoCores);
        }
        if free.ram < need.ram {
            return Some(Verdict::NoRam);
        }
        if free.workspace < need.workspace {
            return Some(Verdict::NoWorkspace);
        }
        let id = new_id?;
        if self.rows.iter().flatten().any(|row| row.id == id) {
            return None;
        }
        self.rows[key] = Some(Binding {
            key,
            id,
            need,
            groups: chosen,
        });
        self.state_revision += 1;
        Some(Verdict::Created(id, false))
    }

    fn matches(&self, actual: &Snapshot) -> bool {
        let rows: Vec<_> = self.rows.iter().flatten().copied().collect();
        let mut held = Vec::new();
        let mut setup = Vec::new();
        for row in &rows {
            for (group, cpus) in CPUS.iter().enumerate() {
                if row.groups & (1 << group) != 0 {
                    held.extend(cpus.iter().map(|&cpu| (cpu, row.id)));
                }
            }
            setup.push((row.id, EPOCH, 1));
        }
        held.sort_unstable();
        setup.sort_unstable();
        self.offer == actual.offer
            && self.offer_revision == actual.offer_revision
            && self.state_revision == actual.state_revision
            && rows == actual.rows
            && held == actual.held
            && setup == actual.intents
            && setup == actual.receipts
    }
}

#[derive(Debug)]
enum Action {
    Mutate(Mutation),
    Observe(Snapshot),
}

#[derive(Debug)]
struct Step {
    invoke: usize,
    settled_at: Option<usize>,
    reply: Option<(usize, ClientReply)>,
    action: Action,
}

impl Step {
    fn end(&self) -> Option<usize> {
        match self.reply {
            Some((at, ClientReply::Known(_))) => {
                Some(self.settled_at.map_or(at, |cut| at.min(cut)))
            }
            // A timeout is a client event, not a decision or a quiescent cut.
            Some((_, ClientReply::Timeout)) | None => self.settled_at,
        }
    }

    fn verdict(&self) -> Option<Verdict> {
        match self.reply {
            Some((_, ClientReply::Known(verdict))) => Some(verdict),
            Some((_, ClientReply::Timeout)) | None => None,
        }
    }
}

#[derive(Debug, Default)]
struct History {
    time: usize,
    steps: Vec<Step>,
}

impl History {
    fn tick(&mut self) -> usize {
        self.time += 1;
        self.time
    }

    fn invoke(&mut self, mutation: Mutation) -> usize {
        let invoke = self.tick();
        let call = self.steps.len();
        self.steps.push(Step {
            invoke,
            settled_at: None,
            reply: None,
            action: Action::Mutate(mutation),
        });
        call
    }

    fn returned(&mut self, call: usize, result: ClientReply) {
        let at = self.tick();
        let step = &mut self.steps[call];
        assert!(matches!(step.action, Action::Mutate(_)));
        assert!(step.reply.replace((at, result)).is_none());
    }

    fn quiescent(&mut self, snapshot: Snapshot) {
        // A drained decision lane can settle older calls even when their
        // replies are unknown. An ordinary snapshot constrains state but
        // cannot establish that a still-outstanding call will not commit.
        let cut = self.tick();
        for step in &mut self.steps {
            step.settled_at.get_or_insert(cut);
        }
        self.observe(snapshot);
    }

    fn observe(&mut self, snapshot: Snapshot) {
        let at = self.tick();
        self.steps.push(Step {
            invoke: at,
            settled_at: Some(at),
            reply: None,
            action: Action::Observe(snapshot),
        });
    }

    fn check(&self) -> bool {
        assert!(self.steps.len() <= MAX_STEPS);
        let Some(Step {
            action: Action::Observe(final_state),
            ..
        }) = self.steps.last()
        else {
            panic!("histories must end at a durable observation");
        };
        // No row is deleted in these scenarios, so every possible committed
        // ID must be in the final observation, even if its reply was lost.
        let ids: Vec<_> = final_state.rows.iter().map(|row| row.id).collect();
        if ids.len() > CPUS.len() {
            return false;
        }
        let mut predecessors = [0_u16; MAX_STEPS];
        for (index, next) in self.steps.iter().enumerate() {
            let mut in_flight = 0;
            for (prior_index, prior) in self.steps.iter().enumerate() {
                let end = prior
                    .end()
                    .expect("histories must settle outstanding calls at a quiescent barrier");
                if end < next.invoke {
                    predecessors[index] |= 1 << prior_index;
                } else if prior.invoke <= next.invoke && matches!(prior.action, Action::Mutate(_)) {
                    in_flight += 1;
                }
            }
            assert!(in_flight <= 2, "this checker only covers two-way overlaps");
        }
        self.search(&predecessors, &ids, Model::default(), 0)
    }

    fn search(&self, predecessors: &[u16; MAX_STEPS], ids: &[Id], model: Model, done: u16) -> bool {
        if done.count_ones() as usize == self.steps.len() {
            return true;
        }
        for (index, step) in self.steps.iter().enumerate() {
            let bit = 1 << index;
            if done & bit != 0 || predecessors[index] & !done != 0 {
                continue;
            }
            let next = |state| self.search(predecessors, ids, state, done | bit);
            match &step.action {
                Action::Observe(snapshot) => {
                    if model.matches(snapshot) && next(model.clone()) {
                        return true;
                    }
                }
                Action::Mutate(mutation) => {
                    let result = step.verdict();
                    // Acknowledged mutations cannot be omitted. An unknown may
                    // have had no effect, or may have committed under these same
                    // ordering, accounting, and identity constraints.
                    if result.is_none() && next(model.clone()) {
                        return true;
                    }
                    let apply = |id| {
                        let mut changed = model.clone();
                        changed.apply(*mutation, id).is_some_and(|verdict| {
                            result.map_or_else(
                                || {
                                    matches!(
                                        verdict,
                                        Verdict::Created(_, false) | Verdict::Offered(_)
                                    )
                                },
                                |known| known == verdict,
                            ) && next(changed)
                        })
                    };
                    let accepted = match (*mutation, result) {
                        (Mutation::Create(..), Some(Verdict::Created(id, false))) => {
                            apply(Some(id))
                        }
                        (Mutation::Create(..), None) => ids.iter().any(|&id| apply(Some(id))),
                        _ => apply(None),
                    };
                    if accepted {
                        return true;
                    }
                }
            }
        }
        false
    }
}

fn recorded_groups(data: &[u8]) -> u8 {
    // Both fixture groups have two siblings. Match their complete durable v2
    // identities, not just the independently observed held-CPU index.
    let mut chunks = data.chunks_exact(32);
    let mut mask = 0;
    for chunk in &mut chunks {
        let identity = (
            u64::from_le_bytes(chunk[..8].try_into().unwrap()),
            u64::from_le_bytes(chunk[8..16].try_into().unwrap()),
            u32::from_le_bytes(chunk[16..20].try_into().unwrap()),
            u32::from_le_bytes(chunk[20..24].try_into().unwrap()),
            [
                u32::from_le_bytes(chunk[24..28].try_into().unwrap()),
                u32::from_le_bytes(chunk[28..32].try_into().unwrap()),
            ],
        );
        let bit = match identity {
            (u64::MAX, u64::MAX, 0, 2, [2, 12]) => 0b01,
            (5, 3, 5, 2, [41, u32::MAX]) => 0b10,
            other => panic!("unexpected persisted core group: {other:?}"),
        };
        assert!(bit > mask, "duplicate or unsorted core group");
        mask |= bit;
    }
    assert!(chunks.remainder().is_empty(), "torn core group");
    mask
}

fn observe(
    history: &mut History,
    actor: &mut Harness,
    directory: &Path,
    work: &mut Vec<SetupWork>,
) {
    actor.step();
    while let Ok(receipt) = actor.work.setup.try_recv() {
        assert_eq!(receipt.intent().instance_id, receipt.instance().id);
        work.push(receipt);
    }
    let mut receipts: Vec<_> = work
        .iter()
        .map(|receipt| {
            let intent = receipt.intent();
            (intent.instance_id.0, intent.owner_epoch, intent.sequence)
        })
        .collect();
    receipts.sort_unstable();
    assert!(actor.work.cleanup.try_recv().is_err());

    let db = raw(directory);
    let rev = metadata(&db);
    assert_eq!(rev.owner_epoch, EPOCH);
    let offer = db
        .query_row(
            "SELECT cores, ram_bytes, workspace_bytes FROM offer",
            [],
            |row| {
                Ok(Quota {
                    groups: recorded_groups(&row.get::<_, Vec<u8>>(0)?),
                    ram: row.get(1)?,
                    workspace: row.get(2)?,
                })
            },
        )
        .unwrap();
    let rows = db
        .prepare(
            "SELECT token, id, core_count, ram_bytes, workspace_bytes, cores, phase, rootfs_id
             FROM instances ORDER BY token",
        )
        .unwrap()
        .query_map([], |row| {
            let key: String = row.get(0)?;
            assert_eq!(row.get::<_, String>(6)?, "pending");
            assert_eq!(row.get::<_, String>(7)?, "test");
            Ok(Binding {
                key: KEYS
                    .iter()
                    .position(|&k| k == key.as_str())
                    .expect("unexpected accepted token"),
                id: row.get(1)?,
                need: Need {
                    cores: row.get(2)?,
                    ram: row.get(3)?,
                    workspace: row.get(4)?,
                },
                groups: recorded_groups(&row.get::<_, Vec<u8>>(5)?),
            })
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let held = db
        .prepare("SELECT cpu, instance_id FROM held_cpus ORDER BY cpu")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let intents = db
        .prepare(
            "SELECT instance_id, owner_epoch, sequence, kind, settled
             FROM native_operations ORDER BY instance_id, owner_epoch, sequence",
        )
        .unwrap()
        .query_map([], |row| {
            assert_eq!(row.get::<_, String>(3)?, "setup");
            assert_eq!(row.get::<_, i64>(4)?, 0);
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    history.quiescent(Snapshot {
        offer,
        offer_revision: rev.offer_revision,
        state_revision: rev.state_revision,
        rows,
        held,
        intents,
        receipts,
    });
}

fn submit_create(
    history: &mut History,
    actor: &Harness,
    key: usize,
    need: Need,
) -> (usize, Reply<Created>) {
    let call = history.invoke(Mutation::Create(key, need));
    let reply = actor
        .service
        .create(
            actor.budget(),
            token(KEYS[key]),
            request("test", need.cores, need.ram, need.workspace),
        )
        .unwrap();
    (call, reply)
}

fn submit_offer(
    history: &mut History,
    actor: &Harness,
    revision: i64,
    quota: Quota,
    offer: Offer,
) -> (usize, Reply<i64>) {
    let call = history.invoke(Mutation::Offer(revision, quota));
    let reply = actor
        .service
        .put_offer(actor.budget(), revision, offer)
        .unwrap();
    (call, reply)
}

fn returned<T>(
    history: &mut History,
    actor: &Harness,
    (call, reply): (usize, Reply<T>),
    success: impl FnOnce(T) -> Verdict,
) -> Option<Verdict> {
    let result = match actor.reply(reply) {
        Ok(value) => Some(success(value)),
        Err(ServiceError::Deadline) => None,
        Err(ServiceError::Store(StoreError::OfferConflict { current })) => {
            Some(Verdict::Stale(current))
        }
        Err(ServiceError::Store(StoreError::TokenConflict)) => Some(Verdict::TokenConflict),
        Err(ServiceError::Store(StoreError::Placement(error))) => Some(match error {
            PlacementError::InsufficientCores => Verdict::NoCores,
            PlacementError::InsufficientRam => Verdict::NoRam,
            PlacementError::InsufficientWorkspace => Verdict::NoWorkspace,
            other => panic!("unexpected placement result: {other:?}"),
        }),
        Err(error) => panic!("unexpected service result: {error:?}"),
    };
    history.returned(
        call,
        result.map_or(ClientReply::Timeout, ClientReply::Known),
    );
    result
}

fn created(reply: Created) -> Verdict {
    assert_eq!(reply.phase, Phase::Pending);
    Verdict::Created(reply.instance_id.0, reply.replay)
}

#[test]
fn m04_m06_ordered_service_histories() {
    for quota in [
        FULL,
        Quota {
            groups: 0b01,
            ..FULL
        },
        Quota { ram: PAGE, ..FULL },
        Quota {
            workspace: IMAGE,
            ..FULL
        },
    ] {
        for [first, second] in [[LEFT, RIGHT], [RIGHT, LEFT]] {
            let directory = private_tempdir();
            let ledger = Ledger::install(directory.path()).unwrap();
            let fixture = Fixture::new();
            let selected = if quota.groups == 0b11 {
                vec![fixture.cores[2].clone(), fixture.cores[0].clone()]
            } else {
                vec![fixture.cores[0].clone()]
            };
            let offer = fixture.offer(&selected, quota.ram, quota.workspace);
            let clock = SteppingBackend::new();
            let engine =
                Engine::new(RuntimeParts::new(RuntimeConfig::default()), clock.clone()).unwrap();
            let tasks = engine.task_spawner();
            let mut actor = start(engine, clock, &tasks, ledger, fixture, Limits::default());
            let mut history = History::default();
            let mut work = Vec::new();

            let submitted = submit_offer(&mut history, &actor, 0, quota, offer.clone());
            returned(&mut history, &actor, submitted, Verdict::Offered).unwrap();

            // The client cannot distinguish the two deadline outcomes. In this
            // cut time expires after enqueue and before the decision owner runs.
            let expired = submit_create(&mut history, &actor, EXPIRED, ONE);
            actor.clock.advance_time(Duration::from_secs(1));
            assert_eq!(returned(&mut history, &actor, expired, created), None);
            observe(&mut history, &mut actor, directory.path(), &mut work);
            assert!(work.is_empty(), "the expired request dispatched setup");

            // Neither request has answered when its contender is invoked.
            // Discard the first receiver; the checker only gets the other reply.
            let (_, lost) = submit_create(&mut history, &actor, first, ONE);
            let contender = submit_create(&mut history, &actor, second, ONE);
            drop(lost);
            returned(&mut history, &actor, contender, created).unwrap();
            observe(&mut history, &mut actor, directory.path(), &mut work);
            if quota == FULL {
                assert_eq!(
                    work.len(),
                    2,
                    "exact fit must exercise a committed lost Create"
                );
            }

            // Race a withdrawal with a fresh Create in both submission orders.
            // When bytes are exhausted, the rejection distinguishes the old
            // offer from the withdrawn offer even though neither admits more.
            let fresh = if first == LEFT {
                let (_, lost) = submit_offer(&mut history, &actor, 1, EMPTY, Offer::empty());
                let fresh = submit_create(&mut history, &actor, EXPIRED, ONE);
                drop(lost);
                fresh
            } else {
                let fresh = submit_create(&mut history, &actor, EXPIRED, ONE);
                let (_, lost) = submit_offer(&mut history, &actor, 1, EMPTY, Offer::empty());
                drop(lost);
                fresh
            };
            returned(&mut history, &actor, fresh, created).unwrap();
            let contender = submit_offer(&mut history, &actor, 1, quota, offer);
            assert_eq!(
                returned(&mut history, &actor, contender, Verdict::Offered),
                Some(Verdict::Stale(2)),
                "lost withdrawal must have committed"
            );
            observe(&mut history, &mut actor, directory.path(), &mut work);

            let replay = submit_create(&mut history, &actor, first, ONE);
            let conflict = submit_create(&mut history, &actor, first, OTHER);
            returned(&mut history, &actor, replay, created).unwrap();
            returned(&mut history, &actor, conflict, created).unwrap();
            observe(&mut history, &mut actor, directory.path(), &mut work);
            assert!(
                history.check(),
                "nonlinearizable quota={quota:?} order={first}/{second}: {history:#?}"
            );
            actor.shutdown();
            drop(work);
        }
    }
}

const A: Id = [1; 16];
const B: Id = [2; 16];

fn offered() -> History {
    let mut history = History::default();
    let put = history.invoke(Mutation::Offer(0, FULL));
    history.returned(put, ClientReply::Known(Verdict::Offered(1)));
    history
}

fn one() -> Snapshot {
    Snapshot {
        offer: FULL,
        offer_revision: 1,
        state_revision: 2,
        rows: vec![Binding {
            key: LEFT,
            id: A,
            need: ONE,
            groups: 0b01,
        }],
        held: vec![(2, A), (12, A)],
        intents: vec![(A, EPOCH, 1)],
        receipts: vec![(A, EPOCH, 1)],
    }
}

#[test]
fn ordered_checker_calibration() {
    // Same outcomes/snapshot: B owning the first group is possible only
    // when B was invoked before A's acknowledgment.
    for overlap in [false, true] {
        let mut history = offered();
        let a = history.invoke(Mutation::Create(LEFT, ONE));
        if !overlap {
            history.returned(a, ClientReply::Known(Verdict::Created(A, false)));
        }
        let b = history.invoke(Mutation::Create(RIGHT, ONE));
        history.returned(b, ClientReply::Known(Verdict::Created(B, false)));
        if overlap {
            history.returned(a, ClientReply::Known(Verdict::Created(A, false)));
        }
        history.quiescent(Snapshot {
            state_revision: 3,
            rows: vec![
                Binding {
                    key: LEFT,
                    id: A,
                    need: ONE,
                    groups: 0b10,
                },
                Binding {
                    key: RIGHT,
                    id: B,
                    need: ONE,
                    groups: 0b01,
                },
            ],
            held: vec![(2, B), (12, B), (41, A), (u32::MAX, A)],
            intents: vec![(A, EPOCH, 1), (B, EPOCH, 1)],
            receipts: vec![(A, EPOCH, 1), (B, EPOCH, 1)],
            ..one()
        });
        assert_eq!(history.check(), overlap, "real-time ordering: {history:#?}");
    }

    let absent = Snapshot {
        offer: FULL,
        offer_revision: 1,
        state_revision: 1,
        ..Snapshot::default()
    };
    let mut duplicate = one();
    duplicate.receipts.push((A, EPOCH, 1));
    let mut extra = absent.clone();
    extra.receipts.push((A, EPOCH, 1));
    let mut torn = one();
    torn.held.pop();
    let mut resized = one();
    resized.rows[0].need.ram += PAGE;
    for (case, reply, snapshot, legal) in [
        ("lost, committed", None, one(), true),
        ("lost, not committed", None, absent.clone(), true),
        (
            "acknowledged, missing",
            Some(Verdict::Created(A, false)),
            absent.clone(),
            false,
        ),
        ("double dispatch", None, duplicate, false),
        ("effect without durable intent", None, extra, false),
        ("torn sibling hold", None, torn, false),
        ("changed byte charge", None, resized, false),
    ] {
        let mut history = offered();
        let call = history.invoke(Mutation::Create(LEFT, ONE));
        if let Some(verdict) = reply {
            history.returned(call, ClientReply::Known(verdict));
        }
        history.quiescent(snapshot);
        assert_eq!(history.check(), legal, "{case}: {history:#?}");
    }

    // The Create can commit only after capacity is offered, after the
    // client timeout and an earlier authoritative observation of absence.
    // That observation bounds it only if it also settles outstanding work.
    for reply in [
        None,
        Some(ClientReply::Timeout),
        Some(ClientReply::Known(Verdict::NoCores)),
    ] {
        for early_quiescence in [false, true] {
            for committed in [false, true] {
                let mut history = History::default();
                let call = history.invoke(Mutation::Create(LEFT, ONE));
                if let Some(reply) = reply {
                    history.returned(call, reply);
                }
                if early_quiescence {
                    history.quiescent(Snapshot::default());
                } else {
                    history.observe(Snapshot::default());
                }
                let offer = history.invoke(Mutation::Offer(0, FULL));
                history.returned(offer, ClientReply::Known(Verdict::Offered(1)));
                history.quiescent(if committed { one() } else { absent.clone() });
                let unresolved = !matches!(reply, Some(ClientReply::Known(_)));
                let legal = !committed || (!early_quiescence && unresolved);
                assert_eq!(
                    history.check(),
                    legal,
                    "late commit: reply={reply:?} early_quiescence={early_quiescence} \
                     committed={committed}: {history:#?}"
                );
            }
        }
    }

    // A lost Create cannot be explained by assigning a different identity
    // to its replay after a durable observation.
    for replayed in [A, B] {
        let mut history = offered();
        history.invoke(Mutation::Create(LEFT, ONE));
        history.quiescent(one());
        let replay = history.invoke(Mutation::Create(LEFT, ONE));
        history.returned(replay, ClientReply::Known(Verdict::Created(replayed, true)));
        history.quiescent(one());
        assert_eq!(
            history.check(),
            replayed == A,
            "immutable identity: {history:#?}"
        );
    }

    // An unresolved Offer has the same two branches; a subsequent real CAS
    // result must match the durable revision reached by the selected branch.
    for committed in [false, true] {
        for consistent_reply in [false, true] {
            let mut history = offered();
            let withdrawn = Snapshot {
                offer: EMPTY,
                offer_revision: 2,
                state_revision: 2,
                ..Snapshot::default()
            };
            history.invoke(Mutation::Offer(1, EMPTY));
            history.quiescent(if committed {
                withdrawn.clone()
            } else {
                absent.clone()
            });
            let cas = history.invoke(Mutation::Offer(1, FULL));
            let verdict = if committed == consistent_reply {
                Verdict::Stale(2)
            } else {
                Verdict::Offered(2)
            };
            history.returned(cas, ClientReply::Known(verdict));
            history.quiescent(Snapshot {
                offer: if committed { EMPTY } else { FULL },
                ..withdrawn
            });
            assert_eq!(
                history.check(),
                consistent_reply,
                "unresolved Offer: {history:#?}"
            );
        }
    }
}
