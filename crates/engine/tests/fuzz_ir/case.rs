//! Typed program vocabulary for the `swactor-engine` component IR.

use serde::{Deserialize, Serialize};

pub(crate) const MAX_INSTRUCTIONS: usize = 256;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Case {
    pub(crate) language: Language,
    pub(crate) worker_threads: u8,
    pub(crate) instructions: Vec<Instruction>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Language {
    Stepped,
    Ownership,
    Native,
    Discard,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Instruction {
    pub(crate) id: u32,
    pub(crate) op: Op,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub(crate) enum Op {
    SpawnCountTask {
        task: u8,
        gate: Option<u8>,
        yields: u8,
    },
    StartTimer {
        task: u8,
        delay_ms: u64,
    },
    StartTimeout {
        task: u8,
        delay_ms: u64,
        gate: u8,
    },
    StartInterval {
        task: u8,
        period_ms: u64,
        limit: u8,
    },
    SpawnActor {
        actor: u8,
    },
    ScheduleOnce {
        timer: u8,
        actor: u8,
        delay_ms: u64,
    },
    ScheduleEvery {
        timer: u8,
        actor: u8,
        period_ms: u64,
    },
    CancelActorTimer {
        timer: u8,
    },
    ReleaseGate {
        gate: u8,
    },
    Step {
        times: u8,
    },
    AdvanceTime {
        millis: u64,
    },
    ObserveCounter {
        counter: u8,
    },
    ObserveActor {
        actor: u8,
    },
    ObserveNow,
    ObserveOwnership,
    ObserveCapabilities,
    RequireAll,
    DropEngine,
    TimerAfterDrop {
        delay_ms: u64,
    },
    SubmitOwnedAfterDrop {
        value: u32,
    },
    SpawnThreadAfterDrop,
    ScheduleAfterDrop,
    SubmitJoinable {
        handle: u8,
        gate: u8,
        value: u32,
        panic: bool,
    },
    SubmitOwned {
        work: u8,
        gate: u8,
        value: u32,
    },
    SpawnOwnedThread {
        thread: u8,
        gate: u8,
        value: u32,
        panic: bool,
    },
    PollJoinable {
        handle: u8,
    },
    PollOwnedThread {
        thread: u8,
    },
    WaitOwnership {
        tasks: u64,
        actor_timers: u64,
        blocking: u64,
        timeout_ms: u64,
    },
    Join {
        handle: u8,
    },
    JoinThread {
        thread: u8,
    },
    CompletionComplete {
        completion: u8,
        value: u32,
    },
    CompletionWaitDeadline {
        completion: u8,
        millis: u64,
    },
    CompletionWait {
        completion: u8,
    },
    SpawnTicker {
        ticker: u8,
        limit: u32,
    },
    SendActorProbe {
        actor: u8,
    },
    WaitActor {
        actor: u8,
        minimum: u64,
        timeout_ms: u64,
    },
    WaitTicker {
        ticker: u8,
        minimum: u32,
        timeout_ms: u64,
    },
    StartBlockingWork {
        handle: u8,
        gate: u8,
        value: u32,
    },
    StartOwnedIo {
        thread: u8,
        gate: u8,
        value: u32,
    },
    DropEngineElapsed,
    SubmitDiscarded {
        handle: u8,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum JoinOutcome {
    Value(u32),
    Panicked,
    Discarded,
    Unfinished,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub(crate) enum Outcome {
    Capabilities {
        tasks: bool,
        timers: bool,
        blocking: bool,
        io: bool,
    },
    RequireResult {
        ok: bool,
    },
    Counter {
        counter: u8,
        value: u64,
    },
    Actor {
        actor: u8,
        handled: u64,
        violations: u64,
    },
    Now {
        millis: u64,
    },
    Ownership {
        tasks: u64,
        actor_timers: u64,
        blocking: u64,
    },
    Applied,
    GateReleased,
    Ticked {
        times: u8,
    },
    Dropped,
    PostDropTimer {
        pending: bool,
    },
    PostDropOwned {
        returned: Option<u32>,
    },
    PostDropThread {
        rejected: bool,
    },
    CompletionComplete {
        accepted: bool,
    },
    CompletionDeadline {
        value: Option<u32>,
    },
    CompletionValue {
        value: u32,
    },
    WorkRejected {
        returned: u32,
    },
    Finished {
        finished: bool,
    },
    Joined {
        outcome: JoinOutcome,
    },
    WaitOwnershipResult {
        met: bool,
    },
    WaitActorResult {
        met: bool,
    },
    WaitTickerResult {
        met: bool,
    },
    DropElapsed {
        millis: u64,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Observation {
    pub(crate) steps: Vec<ObservedStep>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ObservedStep {
    pub(crate) id: u32,
    pub(crate) outcome: Outcome,
}

impl Case {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.instructions.len() > MAX_INSTRUCTIONS {
            return Err(format!(
                "instruction count {} exceeds {MAX_INSTRUCTIONS}",
                self.instructions.len()
            ));
        }
        if self.worker_threads == 0 || self.worker_threads > 4 {
            return Err(format!(
                "worker thread count {} is outside 1..=4",
                self.worker_threads
            ));
        }
        let stepped = matches!(self.language, Language::Stepped);
        let ownership = matches!(self.language, Language::Ownership);
        let native = matches!(self.language, Language::Native);
        let discard = matches!(self.language, Language::Discard);
        let mut ids = std::collections::BTreeSet::new();
        let mut tasks = std::collections::BTreeSet::new();
        let mut timers = std::collections::BTreeSet::new();
        let mut actors = std::collections::BTreeSet::new();
        let mut handles = std::collections::BTreeSet::new();
        let mut threads = std::collections::BTreeSet::new();
        let mut completions = std::collections::BTreeMap::new();
        let mut dropped = false;

        for instruction in &self.instructions {
            if !ids.insert(instruction.id) {
                return Err(format!("duplicate instruction id {}", instruction.id));
            }
            let is_stepped_op = matches!(
                instruction.op,
                Op::SpawnCountTask { .. }
                    | Op::StartTimer { .. }
                    | Op::StartTimeout { .. }
                    | Op::StartInterval { .. }
                    | Op::SpawnActor { .. }
                    | Op::ScheduleOnce { .. }
                    | Op::ScheduleEvery { .. }
                    | Op::CancelActorTimer { .. }
                    | Op::ReleaseGate { .. }
                    | Op::Step { .. }
                    | Op::AdvanceTime { .. }
                    | Op::ObserveCounter { .. }
                    | Op::ObserveActor { .. }
                    | Op::ObserveNow
                    | Op::ObserveOwnership
                    | Op::ObserveCapabilities
                    | Op::RequireAll
                    | Op::DropEngine
                    | Op::TimerAfterDrop { .. }
                    | Op::SubmitOwnedAfterDrop { .. }
                    | Op::SpawnThreadAfterDrop
                    | Op::ScheduleAfterDrop
            );
            let is_ownership_op = matches!(
                instruction.op,
                Op::SubmitJoinable { .. }
                    | Op::SubmitOwned { .. }
                    | Op::SpawnOwnedThread { .. }
                    | Op::PollJoinable { .. }
                    | Op::PollOwnedThread { .. }
                    | Op::WaitOwnership { .. }
                    | Op::Join { .. }
                    | Op::JoinThread { .. }
                    | Op::CompletionComplete { .. }
                    | Op::CompletionWaitDeadline { .. }
                    | Op::CompletionWait { .. }
                    | Op::ReleaseGate { .. }
                    | Op::ObserveOwnership
                    | Op::ObserveCapabilities
                    | Op::RequireAll
                    | Op::DropEngine
                    | Op::SubmitOwnedAfterDrop { .. }
                    | Op::SpawnThreadAfterDrop
            );
            let is_native_op = matches!(
                instruction.op,
                Op::SpawnActor { .. }
                    | Op::SpawnTicker { .. }
                    | Op::SendActorProbe { .. }
                    | Op::WaitActor { .. }
                    | Op::WaitTicker { .. }
                    | Op::ObserveActor { .. }
                    | Op::StartBlockingWork { .. }
                    | Op::StartOwnedIo { .. }
                    | Op::ReleaseGate { .. }
                    | Op::PollJoinable { .. }
                    | Op::PollOwnedThread { .. }
                    | Op::Join { .. }
                    | Op::JoinThread { .. }
                    | Op::ObserveOwnership
                    | Op::ObserveCapabilities
                    | Op::RequireAll
                    | Op::DropEngineElapsed
                    | Op::DropEngine
            );
            let admitted = match self.language {
                Language::Stepped => is_stepped_op,
                Language::Ownership => is_ownership_op,
                Language::Native => is_native_op,
                Language::Discard => matches!(
                    instruction.op,
                    Op::SubmitDiscarded { .. }
                        | Op::Join { .. }
                        | Op::ObserveOwnership
                        | Op::ObserveCapabilities
                        | Op::RequireAll
                ),
            };
            if !admitted {
                return Err(format!(
                    "instruction {} is not admitted by {:?}",
                    instruction.id, self.language
                ));
            }
            if dropped
                && !matches!(
                    instruction.op,
                    Op::ObserveOwnership
                        | Op::ObserveCapabilities
                        | Op::RequireAll
                        | Op::TimerAfterDrop { .. }
                        | Op::SubmitOwnedAfterDrop { .. }
                        | Op::SpawnThreadAfterDrop
                        | Op::ScheduleAfterDrop
                        | Op::ReleaseGate { .. }
                        | Op::Join { .. }
                        | Op::JoinThread { .. }
                )
            {
                return Err(format!(
                    "instruction {} runs after the engine was dropped",
                    instruction.id
                ));
            }
            match &instruction.op {
                Op::SpawnCountTask { task, .. } => {
                    if !tasks.insert(*task) {
                        return Err(format!("duplicate task counter {task}"));
                    }
                }
                Op::StartTimer { task, .. }
                | Op::StartTimeout { task, .. }
                | Op::StartInterval { task, .. } => {
                    if !tasks.insert(*task) {
                        return Err(format!("duplicate task counter {task}"));
                    }
                    if let Op::StartInterval { limit: 0, .. } = instruction.op {
                        return Err(format!(
                            "instruction {} starts a zero-limit interval",
                            instruction.id
                        ));
                    }
                    let delay = match &instruction.op {
                        Op::StartTimer { delay_ms, .. } | Op::StartTimeout { delay_ms, .. } => {
                            *delay_ms
                        }
                        Op::StartInterval { period_ms, .. } => *period_ms,
                        _ => 0,
                    };
                    if delay > 60_000 {
                        return Err(format!(
                            "instruction {} exceeds the 60s virtual/native delay bound",
                            instruction.id
                        ));
                    }
                }
                Op::SpawnActor { actor } => {
                    if !actors.insert(*actor) {
                        return Err(format!("duplicate actor {actor}"));
                    }
                }
                Op::ScheduleOnce { timer, actor, .. } | Op::ScheduleEvery { timer, actor, .. } => {
                    if !timers.insert(*timer) {
                        return Err(format!("duplicate actor timer {timer}"));
                    }
                    if !actors.contains(actor) {
                        return Err(format!(
                            "instruction {} schedules for an unspawned actor {actor}",
                            instruction.id
                        ));
                    }
                    let delay = match &instruction.op {
                        Op::ScheduleOnce { delay_ms, .. } => *delay_ms,
                        Op::ScheduleEvery { period_ms, .. } => *period_ms,
                        _ => 0,
                    };
                    if delay > 60_000 {
                        return Err(format!(
                            "instruction {} exceeds the 60s virtual/native delay bound",
                            instruction.id
                        ));
                    }
                }
                Op::CancelActorTimer { timer } => {
                    if !timers.contains(timer) {
                        return Err(format!(
                            "instruction {} cancels an unknown actor timer {timer}",
                            instruction.id
                        ));
                    }
                }
                Op::ScheduleAfterDrop => {
                    dropped = true;
                }
                Op::DropEngine | Op::DropEngineElapsed => {
                    dropped = true;
                }
                Op::SubmitJoinable { handle, .. } | Op::SubmitDiscarded { handle } => {
                    if !handles.insert(*handle) {
                        return Err(format!("duplicate joinable handle {handle}"));
                    }
                }
                Op::StartBlockingWork { handle, .. } => {
                    if !handles.insert(*handle) {
                        return Err(format!("duplicate joinable handle {handle}"));
                    }
                }
                Op::SpawnOwnedThread { thread, .. } | Op::StartOwnedIo { thread, .. } => {
                    if !threads.insert(*thread) {
                        return Err(format!("duplicate owned thread {thread}"));
                    }
                }
                Op::PollJoinable { handle } | Op::Join { handle } => {
                    if !handles.contains(handle) {
                        return Err(format!(
                            "instruction {} uses unknown joinable handle {handle}",
                            instruction.id
                        ));
                    }
                }
                Op::PollOwnedThread { thread } | Op::JoinThread { thread } => {
                    if !threads.contains(thread) {
                        return Err(format!(
                            "instruction {} uses unknown owned thread {thread}",
                            instruction.id
                        ));
                    }
                }
                Op::CompletionComplete { completion, .. } => {
                    completions.insert(*completion, 1);
                }
                Op::CompletionWaitDeadline { completion, millis } => {
                    if *millis > 1_000 {
                        return Err(format!(
                            "instruction {} exceeds the 1s completion bound",
                            instruction.id
                        ));
                    }
                    completions.entry(*completion).or_insert(0);
                }
                Op::CompletionWait { completion } => {
                    if completions.get(completion) != Some(&1) {
                        return Err(format!(
                            "instruction {} waits for an incomplete completion {completion}",
                            instruction.id
                        ));
                    }
                    completions.insert(*completion, 2);
                }
                Op::Step { times } => {
                    if *times == 0 || *times > 32 {
                        return Err(format!(
                            "instruction {} has invalid step count {times}",
                            instruction.id
                        ));
                    }
                }
                Op::AdvanceTime { millis } | Op::TimerAfterDrop { delay_ms: millis } => {
                    if *millis > 60_000 {
                        return Err(format!(
                            "instruction {} exceeds the 60s virtual/native delay bound",
                            instruction.id
                        ));
                    }
                }
                Op::WaitActor { timeout_ms, .. }
                | Op::WaitTicker { timeout_ms, .. }
                | Op::WaitOwnership { timeout_ms, .. } => {
                    if *timeout_ms > 30_000 {
                        return Err(format!(
                            "instruction {} exceeds the 30s observation bound",
                            instruction.id
                        ));
                    }
                }
                Op::SpawnTicker { limit, .. } => {
                    if *limit > 10_000 {
                        return Err(format!(
                            "instruction {} exceeds the ticker step bound",
                            instruction.id
                        ));
                    }
                }
                _ => {}
            }
        }
        if self.language == Language::Native && self.worker_threads < 2 {
            return Err("native progress lane requires at least two worker threads".to_owned());
        }
        let _ = (stepped, ownership, native, discard);
        Ok(())
    }
}
