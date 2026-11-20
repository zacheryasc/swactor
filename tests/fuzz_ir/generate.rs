//! Stable interaction corpus and bounded state-aware generation for the core IR.

use super::case::{
    ActorKind, Case, ChildKind, Instruction, Interaction, Language, Op, ReplaceMode,
};

pub(crate) fn stable_cases() -> Vec<Case> {
    vec![
        runtime_basic(),
        runtime_watch(),
        runtime_parent(),
        inbox_admin(),
        multiworker(),
        extensions(),
    ]
}

pub(crate) fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut cases = Vec::with_capacity(count * 3);
    for index in 0..count {
        let base = seed
            .wrapping_add((index as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15))
            .wrapping_add(1);
        cases.push(runtime_random(base ^ 0x0072_756e));
        cases.push(inbox_admin_random(base ^ 0x0a11_d501));
        cases.push(multiworker_random(base ^ 0x3a17_ab1e));
    }
    cases
}

fn case(language: Language, workers: u8, budget: usize, ops: Vec<Op>) -> Case {
    case_with(language, workers, budget, Vec::new(), ops)
}

fn case_with(
    language: Language,
    workers: u8,
    budget: usize,
    interactions: Vec<Interaction>,
    ops: Vec<Op>,
) -> Case {
    Case {
        language,
        worker_count: workers,
        message_budget: budget,
        interactions,
        instructions: ops
            .into_iter()
            .enumerate()
            .map(|(id, op)| Instruction { id: id as u32, op })
            .collect(),
    }
}

fn tick() -> Op {
    Op::Tick {
        worker: None,
        times: 1,
    }
}

fn runtime_basic() -> Case {
    case_with(
        Language::Runtime,
        1,
        256,
        vec![
            Interaction::SendBeforeStart,
            Interaction::SendStopRace,
            Interaction::PanicSibling,
        ],
        vec![
            Op::CreateInbox { inbox: 0 },
            Op::Spawn {
                actor: 0,
                kind: ActorKind::Echo,
            },
            Op::Spawn {
                actor: 1,
                kind: ActorKind::Panic,
            },
            Op::SendEcho {
                actor: 0,
                token: 1,
                reply: 0,
            },
            Op::TriggerPanic { actor: 1 },
            Op::SendEcho {
                actor: 0,
                token: 2,
                reply: 0,
            },
            tick(),
            Op::DrainInbox { inbox: 0 },
            Op::ObserveLifecycle { actor: 0 },
            Op::ObserveConcurrency,
            Op::CreateInbox { inbox: 1 },
            Op::Spawn {
                actor: 2,
                kind: ActorKind::Echo,
            },
            tick(),
            Op::RaceSendStop {
                actor: 2,
                token: 3,
                reply: 1,
            },
            tick(),
            Op::DrainInbox { inbox: 1 },
            Op::ObserveLifecycle { actor: 2 },
        ],
    )
}

fn runtime_watch() -> Case {
    case_with(
        Language::Runtime,
        1,
        256,
        vec![Interaction::WatchExitAndWatcherDestruction],
        vec![
            Op::CreateInbox { inbox: 0 },
            Op::CreateInbox { inbox: 1 },
            Op::CreateInbox { inbox: 2 },
            Op::Spawn {
                actor: 0,
                kind: ActorKind::WatchProbe { inbox: 0 },
            },
            Op::Spawn {
                actor: 1,
                kind: ActorKind::Lifecycle,
            },
            tick(),
            Op::Watch {
                watcher: 0,
                target: 1,
            },
            tick(),
            Op::SendProbe {
                actor: 1,
                token: 1,
                reply: 1,
            },
            tick(),
            Op::DrainInbox { inbox: 1 },
            Op::RuntimeStop { actor: 1 },
            tick(),
            tick(),
            Op::DrainInbox { inbox: 0 },
            Op::ObserveLifecycle { actor: 1 },
            Op::Spawn {
                actor: 2,
                kind: ActorKind::Lifecycle,
            },
            Op::Spawn {
                actor: 3,
                kind: ActorKind::WatchProbe { inbox: 2 },
            },
            tick(),
            Op::Watch {
                watcher: 3,
                target: 2,
            },
            tick(),
            Op::RuntimeStop { actor: 3 },
            tick(),
            Op::RuntimeStop { actor: 2 },
            tick(),
            tick(),
            Op::DrainInbox { inbox: 2 },
        ],
    )
}

fn runtime_parent() -> Case {
    case_with(
        Language::Runtime,
        1,
        256,
        vec![Interaction::ChildSpawnAndParentDecision],
        vec![
            Op::CreateInbox { inbox: 0 },
            Op::Spawn {
                actor: 0,
                kind: ActorKind::ParentChild,
            },
            tick(),
            Op::SpawnChild {
                parent: 0,
                token: 1,
                child: ChildKind::Echo,
                reply: 0,
            },
            tick(),
            Op::DrainInbox { inbox: 0 },
            tick(),
            Op::SendChild {
                parent: 0,
                token: 2,
                reply: 0,
            },
            tick(),
            Op::DrainInbox { inbox: 0 },
            Op::RuntimeStop { actor: 0 },
            tick(),
            tick(),
            Op::SendChild {
                parent: 0,
                token: 3,
                reply: 0,
            },
            tick(),
            Op::DrainInbox { inbox: 0 },
            Op::ObserveLifecycle { actor: 0 },
        ],
    )
}

fn inbox_admin() -> Case {
    let mut ops = vec![
        Op::CreateInbox { inbox: 0 },
        Op::Spawn {
            actor: 0,
            kind: ActorKind::Echo,
        },
        tick(),
        Op::AskBegin {
            ask: 0,
            actor: 0,
            token: 1,
        },
        Op::AskPoll { ask: 0 },
        Op::AskDrop { ask: 0 },
        tick(),
        Op::AskBegin {
            ask: 1,
            actor: 0,
            token: 2,
        },
        Op::AskPoll { ask: 1 },
        tick(),
        Op::AskPoll { ask: 1 },
        Op::DrainInbox { inbox: 0 },
        Op::Spawn {
            actor: 1,
            kind: ActorKind::Counter,
        },
        tick(),
        Op::Spawn {
            actor: 2,
            kind: ActorKind::Counter,
        },
        tick(),
        Op::SendAdd {
            actor: 2,
            token: 10,
            delta: 7,
            reply: 0,
        },
        tick(),
        Op::DrainInbox { inbox: 0 },
        Op::AdminSuspend { actor: 1 },
        Op::SendAdd {
            actor: 1,
            token: 11,
            delta: 3,
            reply: 0,
        },
        tick(),
        Op::GetStateCounter { actor: 1 },
        Op::AdminResume { actor: 1 },
        tick(),
        Op::GetStateCounter { actor: 1 },
        Op::DrainInbox { inbox: 0 },
        Op::Spawn {
            actor: 3,
            kind: ActorKind::Counter,
        },
        tick(),
        Op::SendAdd {
            actor: 3,
            token: 20,
            delta: 1,
            reply: 0,
        },
        Op::SendAdd {
            actor: 3,
            token: 21,
            delta: 1,
            reply: 0,
        },
        Op::SendAdd {
            actor: 3,
            token: 22,
            delta: 1,
            reply: 0,
        },
        Op::SendAdd {
            actor: 3,
            token: 23,
            delta: 1,
            reply: 0,
        },
        tick(),
        Op::GetStateCounter { actor: 3 },
        Op::GetStateCounter { actor: 3 },
        Op::DrainInbox { inbox: 0 },
        Op::ReplaceFrom {
            target: 1,
            source: 2,
            mode: ReplaceMode::WrongAddress,
        },
        Op::GetStateCounter { actor: 1 },
        Op::SendAdd {
            actor: 1,
            token: 30,
            delta: 5,
            reply: 0,
        },
        tick(),
        Op::GetStateCounter { actor: 1 },
        Op::DrainInbox { inbox: 0 },
        Op::AdminSuspend { actor: 1 },
        Op::SendAdd {
            actor: 1,
            token: 31,
            delta: 2,
            reply: 0,
        },
        Op::ReplaceFrom {
            target: 1,
            source: 3,
            mode: ReplaceMode::Valid,
        },
        Op::AdminResume { actor: 1 },
        tick(),
        Op::GetStateCounter { actor: 1 },
        Op::DrainInbox { inbox: 0 },
        Op::AdminStop { actor: 3 },
        Op::ObserveLifecycle { actor: 3 },
        Op::Spawn {
            actor: 4,
            kind: ActorKind::Lifecycle,
        },
        tick(),
        Op::ReplaceFrom {
            target: 4,
            source: 2,
            mode: ReplaceMode::WrongType,
        },
        Op::Inspect { actor: 4 },
        Op::Inspect { actor: 1 },
        Op::ListActors,
    ];
    ops.shrink_to_fit();
    case_with(
        Language::InboxAdmin,
        1,
        2,
        vec![
            Interaction::AskCancelLateReply,
            Interaction::SuspendAccumulateResume,
            Interaction::ReplaceWithQueuedMessages,
        ],
        ops,
    )
}

fn multiworker() -> Case {
    case_with(
        Language::MultiWorker,
        2,
        256,
        vec![Interaction::CrossWorkerDelayedProgress],
        vec![
            Op::CreateInbox { inbox: 0 },
            Op::Spawn {
                actor: 0,
                kind: ActorKind::Echo,
            },
            Op::Spawn {
                actor: 1,
                kind: ActorKind::Echo,
            },
            tick(),
            Op::SendForward {
                actor: 0,
                target: 1,
                token: 1,
                reply: 0,
            },
            Op::Tick {
                worker: Some(0),
                times: 1,
            },
            Op::DrainInbox { inbox: 0 },
            Op::Tick {
                worker: Some(0),
                times: 1,
            },
            Op::DrainInbox { inbox: 0 },
            Op::Tick {
                worker: Some(1),
                times: 1,
            },
            Op::DrainInbox { inbox: 0 },
            Op::Spawn {
                actor: 2,
                kind: ActorKind::Counter,
            },
            tick(),
            Op::SendAdd {
                actor: 2,
                token: 2,
                delta: 5,
                reply: 0,
            },
            Op::Tick {
                worker: Some(1),
                times: 1,
            },
            Op::DrainInbox { inbox: 0 },
            Op::Tick {
                worker: Some(0),
                times: 1,
            },
            Op::DrainInbox { inbox: 0 },
            Op::ObserveConcurrency,
            Op::SendEcho {
                actor: 1,
                token: 3,
                reply: 0,
            },
            Op::Tick {
                worker: Some(0),
                times: 1,
            },
            Op::DrainInbox { inbox: 0 },
            Op::Tick {
                worker: Some(1),
                times: 1,
            },
            Op::DrainInbox { inbox: 0 },
            Op::ObserveLifecycle { actor: 0 },
        ],
    )
}

fn extensions() -> Case {
    case_with(
        Language::Runtime,
        1,
        256,
        vec![Interaction::RepeatedExtensionRegistration],
        vec![
            Op::CreateInbox { inbox: 0 },
            Op::Spawn {
                actor: 0,
                kind: ActorKind::Echo,
            },
            tick(),
            Op::NameRegister {
                name: "alpha".to_owned(),
                actor: 0,
            },
            Op::NameRegister {
                name: "alpha".to_owned(),
                actor: 0,
            },
            Op::NameLookup {
                name: "alpha".to_owned(),
            },
            Op::NameUnregister {
                name: "alpha".to_owned(),
            },
            Op::NameLookup {
                name: "alpha".to_owned(),
            },
            Op::GroupJoin {
                group: "g".to_owned(),
                actor: 0,
            },
            Op::GroupJoin {
                group: "g".to_owned(),
                actor: 0,
            },
            Op::GroupPublish {
                group: "g".to_owned(),
                token: 1,
                reply: 0,
            },
            tick(),
            Op::DrainInbox { inbox: 0 },
            Op::GroupLeave {
                group: "g".to_owned(),
                actor: 0,
            },
            Op::GroupLeave {
                group: "g".to_owned(),
                actor: 0,
            },
            Op::GroupPublish {
                group: "g".to_owned(),
                token: 2,
                reply: 0,
            },
            tick(),
            Op::DrainInbox { inbox: 0 },
            Op::ObserveLifecycle { actor: 0 },
            Op::ObserveConcurrency,
        ],
    )
}

fn runtime_random(seed: u64) -> Case {
    let mut rng = Rng(seed | 1);
    let mut ops = vec![Op::CreateInbox { inbox: 0 }];
    let actors = 2 + rng.below(3) as u8;
    let mut kinds = Vec::new();
    for actor in 0..actors {
        let kind = match rng.below(4) {
            0 => ActorKind::Echo,
            1 => ActorKind::Counter,
            2 => ActorKind::Lifecycle,
            _ => ActorKind::Panic,
        };
        kinds.push(kind.clone());
        ops.push(Op::Spawn { actor, kind });
    }
    ops.push(tick());
    for _ in 0..14 {
        let actor = rng.below(u64::from(actors)) as u8;
        let op = match rng.below(9) {
            0 => Op::SendEcho {
                actor,
                token: rng.next(),
                reply: 0,
            },
            1 => Op::SendAdd {
                actor,
                token: rng.next(),
                delta: rng.below(8),
                reply: 0,
            },
            2 => Op::SendProbe {
                actor,
                token: rng.next(),
                reply: 0,
            },
            3 if matches!(kinds[usize::from(actor)], ActorKind::Panic) => {
                Op::TriggerPanic { actor }
            }
            4 => Op::RuntimeStop { actor },
            5 => tick(),
            6 => Op::DrainInbox { inbox: 0 },
            7 => Op::SendForward {
                actor,
                target: rng.below(u64::from(actors)) as u8,
                token: rng.next(),
                reply: 0,
            },
            _ => Op::ObserveLifecycle { actor },
        };
        ops.push(op);
    }
    ops.push(Op::ObserveConcurrency);
    case(Language::Runtime, 1, 2 + rng.below(5) as usize, ops)
}

fn inbox_admin_random(seed: u64) -> Case {
    let mut rng = Rng(seed | 1);
    let mut ops = vec![
        Op::CreateInbox { inbox: 0 },
        Op::Spawn {
            actor: 0,
            kind: ActorKind::Echo,
        },
        Op::Spawn {
            actor: 1,
            kind: ActorKind::Counter,
        },
        Op::Spawn {
            actor: 2,
            kind: ActorKind::Counter,
        },
        Op::Spawn {
            actor: 3,
            kind: ActorKind::Lifecycle,
        },
        tick(),
    ];
    let mut asks = Vec::new();
    let mut next_ask = 0u8;
    for _ in 0..16 {
        let op = match rng.below(12) {
            0 => {
                let ask = next_ask;
                next_ask += 1;
                asks.push(ask);
                Op::AskBegin {
                    ask,
                    actor: 0,
                    token: rng.next(),
                }
            }
            1 if !asks.is_empty() => Op::AskPoll {
                ask: asks[rng.below(asks.len() as u64) as usize],
            },
            2 if !asks.is_empty() => Op::AskDrop {
                ask: asks[rng.below(asks.len() as u64) as usize],
            },
            3 => Op::SendAdd {
                actor: 1 + rng.below(2) as u8,
                token: rng.next(),
                delta: rng.below(6),
                reply: 0,
            },
            4 => Op::AdminSuspend { actor: 1 },
            5 => Op::AdminResume { actor: 1 },
            6 => Op::GetStateCounter {
                actor: 1 + rng.below(2) as u8,
            },
            7 => Op::ReplaceFrom {
                target: 1,
                source: 2,
                mode: if rng.below(2) == 0 {
                    ReplaceMode::Valid
                } else {
                    ReplaceMode::WrongAddress
                },
            },
            8 => Op::ReplaceFrom {
                target: 3,
                source: 1,
                mode: ReplaceMode::WrongType,
            },
            9 => tick(),
            10 => Op::DrainInbox { inbox: 0 },
            _ => Op::ObserveLifecycle {
                actor: 1 + rng.below(3) as u8,
            },
        };
        ops.push(op);
    }
    ops.push(Op::ObserveConcurrency);
    case(Language::InboxAdmin, 1, 2 + rng.below(5) as usize, ops)
}

fn multiworker_random(seed: u64) -> Case {
    let mut rng = Rng(seed | 1);
    let workers = 2 + rng.below(3) as u8;
    let mut ops = vec![
        Op::CreateInbox { inbox: 0 },
        Op::Spawn {
            actor: 0,
            kind: ActorKind::Echo,
        },
        Op::Spawn {
            actor: 1,
            kind: ActorKind::Echo,
        },
        Op::Spawn {
            actor: 2,
            kind: ActorKind::Echo,
        },
        tick(),
    ];
    for _ in 0..14 {
        let actor = rng.below(3) as u8;
        let op = match rng.below(6) {
            0 => Op::SendEcho {
                actor,
                token: rng.next(),
                reply: 0,
            },
            1 => Op::SendForward {
                actor,
                target: rng.below(3) as u8,
                token: rng.next(),
                reply: 0,
            },
            2 => Op::Tick {
                worker: Some(rng.below(u64::from(workers)) as u8),
                times: 1,
            },
            3 => tick(),
            4 => Op::DrainInbox { inbox: 0 },
            _ => Op::ObserveLifecycle { actor },
        };
        ops.push(op);
    }
    ops.push(tick());
    ops.push(Op::DrainInbox { inbox: 0 });
    ops.push(Op::ObserveConcurrency);
    case(Language::MultiWorker, workers, 256, ops)
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut value = self.0;
        value ^= value << 13;
        value ^= value >> 7;
        value ^= value << 17;
        self.0 = value;
        value
    }

    fn below(&mut self, bound: u64) -> u64 {
        if bound == 0 { 0 } else { self.next() % bound }
    }
}
