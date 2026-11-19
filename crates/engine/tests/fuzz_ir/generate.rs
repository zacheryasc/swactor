//! Stable engine scenarios and bounded stepped generation.

use super::case::{Case, Instruction, Language, Op};

pub(crate) fn stable_cases() -> Vec<Case> {
    vec![
        stepped_time(),
        stepped_drop(),
        ownership(),
        native_progress(),
        discard(),
    ]
}

pub(crate) fn generate(seed: u64, count: usize) -> Vec<Case> {
    (0..count)
        .map(|index| {
            let seed = seed
                .wrapping_add((index as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15))
                .wrapping_add(1);
            stepped_random(seed)
        })
        .collect()
}

fn case(language: Language, worker_threads: u8, ops: Vec<Op>) -> Case {
    Case {
        language,
        worker_threads,
        instructions: ops
            .into_iter()
            .enumerate()
            .map(|(id, op)| Instruction { id: id as u32, op })
            .collect(),
    }
}

fn step(times: u8) -> Op {
    Op::Step { times }
}

fn stepped_time() -> Case {
    case(
        Language::Stepped,
        1,
        vec![
            Op::ObserveCapabilities,
            Op::RequireAll,
            Op::SpawnCountTask {
                task: 0,
                gate: None,
                yields: 0,
            },
            step(1),
            Op::ObserveCounter { counter: 0 },
            Op::ObserveOwnership,
            Op::ObserveNow,
            Op::AdvanceTime { millis: 100 },
            Op::ObserveNow,
            Op::StartTimer {
                task: 1,
                delay_ms: 50,
            },
            step(1),
            Op::ObserveCounter { counter: 1 },
            Op::AdvanceTime { millis: 40 },
            step(1),
            Op::AdvanceTime { millis: 10 },
            step(1),
            Op::ObserveCounter { counter: 1 },
            Op::ObserveOwnership,
            Op::StartInterval {
                task: 2,
                period_ms: 30,
                limit: 2,
            },
            step(1),
            Op::AdvanceTime { millis: 30 },
            step(1),
            Op::AdvanceTime { millis: 30 },
            step(1),
            Op::ObserveCounter { counter: 2 },
            Op::StartTimeout {
                task: 3,
                delay_ms: 100,
                gate: 0,
            },
            step(1),
            Op::AdvanceTime { millis: 100 },
            step(1),
            Op::ObserveCounter { counter: 3 },
            Op::StartTimeout {
                task: 4,
                delay_ms: 200,
                gate: 1,
            },
            step(1),
            Op::ReleaseGate { gate: 1 },
            step(1),
            Op::ObserveCounter { counter: 4 },
            Op::SpawnActor { actor: 0 },
            step(1),
            Op::ScheduleOnce {
                timer: 0,
                actor: 0,
                delay_ms: 50,
            },
            step(1),
            Op::AdvanceTime { millis: 50 },
            step(1),
            step(1),
            Op::ObserveActor { actor: 0 },
            Op::ScheduleEvery {
                timer: 1,
                actor: 0,
                period_ms: 40,
            },
            step(1),
            Op::AdvanceTime { millis: 40 },
            step(1),
            step(1),
            Op::ObserveActor { actor: 0 },
            Op::CancelActorTimer { timer: 1 },
            step(1),
            Op::AdvanceTime { millis: 40 },
            step(1),
            step(1),
            Op::ObserveActor { actor: 0 },
            Op::ObserveOwnership,
        ],
    )
}

fn stepped_drop() -> Case {
    case(
        Language::Stepped,
        1,
        vec![
            Op::ObserveCapabilities,
            Op::SpawnActor { actor: 0 },
            step(1),
            Op::ScheduleOnce {
                timer: 0,
                actor: 0,
                delay_ms: 100,
            },
            step(1),
            Op::ObserveOwnership,
            Op::DropEngine,
            Op::ObserveOwnership,
            Op::ObserveCapabilities,
            Op::RequireAll,
            Op::TimerAfterDrop { delay_ms: 50 },
            Op::SubmitOwnedAfterDrop { value: 7 },
            Op::SpawnThreadAfterDrop,
            Op::ScheduleAfterDrop,
            Op::ObserveCapabilities,
        ],
    )
}

fn ownership() -> Case {
    case(
        Language::Ownership,
        1,
        vec![
            Op::SubmitJoinable {
                handle: 0,
                gate: 0,
                value: 11,
                panic: false,
            },
            Op::ObserveOwnership,
            Op::PollJoinable { handle: 0 },
            Op::ReleaseGate { gate: 0 },
            Op::WaitOwnership {
                tasks: 0,
                actor_timers: 0,
                blocking: 0,
                timeout_ms: 1000,
            },
            Op::Join { handle: 0 },
            Op::ObserveOwnership,
            Op::SubmitJoinable {
                handle: 1,
                gate: 1,
                value: 0,
                panic: true,
            },
            Op::ReleaseGate { gate: 1 },
            Op::WaitOwnership {
                tasks: 0,
                actor_timers: 0,
                blocking: 0,
                timeout_ms: 1000,
            },
            Op::Join { handle: 1 },
            Op::SubmitOwned {
                work: 0,
                gate: 2,
                value: 5,
            },
            Op::ObserveOwnership,
            Op::ReleaseGate { gate: 2 },
            Op::WaitOwnership {
                tasks: 0,
                actor_timers: 0,
                blocking: 0,
                timeout_ms: 1000,
            },
            Op::SpawnOwnedThread {
                thread: 0,
                gate: 3,
                value: 13,
                panic: false,
            },
            Op::PollOwnedThread { thread: 0 },
            Op::ObserveOwnership,
            Op::ReleaseGate { gate: 3 },
            Op::WaitOwnership {
                tasks: 0,
                actor_timers: 0,
                blocking: 0,
                timeout_ms: 1000,
            },
            Op::JoinThread { thread: 0 },
            Op::ObserveOwnership,
            Op::CompletionComplete {
                completion: 0,
                value: 21,
            },
            Op::CompletionComplete {
                completion: 0,
                value: 22,
            },
            Op::CompletionWaitDeadline {
                completion: 0,
                millis: 5,
            },
            Op::CompletionWaitDeadline {
                completion: 1,
                millis: 5,
            },
            Op::CompletionComplete {
                completion: 1,
                value: 33,
            },
            Op::CompletionWait { completion: 1 },
            Op::DropEngine,
            Op::SubmitOwnedAfterDrop { value: 9 },
            Op::SpawnThreadAfterDrop,
            Op::ObserveOwnership,
        ],
    )
}

fn native_progress() -> Case {
    case(
        Language::Native,
        2,
        vec![
            Op::ObserveCapabilities,
            Op::RequireAll,
            Op::SpawnActor { actor: 0 },
            Op::SendActorProbe { actor: 0 },
            Op::SpawnTicker {
                ticker: 0,
                limit: 200,
            },
            Op::StartBlockingWork {
                handle: 0,
                gate: 0,
                value: 41,
            },
            Op::StartOwnedIo {
                thread: 0,
                gate: 1,
                value: 42,
            },
            Op::WaitActor {
                actor: 0,
                minimum: 1,
                timeout_ms: 5000,
            },
            Op::WaitTicker {
                ticker: 0,
                minimum: 1,
                timeout_ms: 5000,
            },
            Op::ObserveActor { actor: 0 },
            Op::ObserveOwnership,
            Op::ReleaseGate { gate: 1 },
            Op::JoinThread { thread: 0 },
            Op::ReleaseGate { gate: 0 },
            Op::Join { handle: 0 },
            Op::ObserveOwnership,
            Op::StartBlockingWork {
                handle: 1,
                gate: 2,
                value: 43,
            },
            Op::DropEngineElapsed,
            Op::ReleaseGate { gate: 2 },
            Op::Join { handle: 1 },
        ],
    )
}

fn discard() -> Case {
    case(
        Language::Discard,
        1,
        vec![
            Op::ObserveCapabilities,
            Op::RequireAll,
            Op::SubmitDiscarded { handle: 0 },
            Op::Join { handle: 0 },
            Op::ObserveOwnership,
        ],
    )
}

fn stepped_random(seed: u64) -> Case {
    let mut rng = Rng(seed | 1);
    let mut ops = Vec::new();
    let tasks = 1 + rng.below(3) as u8;
    for task in 0..tasks {
        let op = match rng.below(3) {
            0 => Op::SpawnCountTask {
                task,
                gate: if rng.below(2) == 0 { Some(task) } else { None },
                yields: rng.below(3) as u8,
            },
            1 => Op::StartTimer {
                task,
                delay_ms: 10 + rng.below(80),
            },
            _ => Op::StartInterval {
                task,
                period_ms: 10 + rng.below(40),
                limit: 1 + rng.below(3) as u8,
            },
        };
        ops.push(op);
    }
    for _ in 0..16 {
        let op = match rng.below(7) {
            0 => Op::AdvanceTime {
                millis: rng.below(50),
            },
            1 | 2 => step(1),
            3 => Op::ReleaseGate {
                gate: rng.below(u64::from(tasks)) as u8,
            },
            4 => Op::ObserveCounter {
                counter: rng.below(u64::from(tasks)) as u8,
            },
            5 => Op::ObserveOwnership,
            _ => Op::ObserveNow,
        };
        ops.push(op);
    }
    ops.push(step(2));
    ops.push(Op::ObserveOwnership);
    case(Language::Stepped, 1, ops)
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
