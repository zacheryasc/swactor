//! Independent reference model for the engine component IR.

use std::collections::{BTreeMap, BTreeSet};

use crate::Failure;

use super::case::{Case, Instruction, JoinOutcome, Language, Observation, Outcome};

pub(crate) const REQUIRED_INVARIANTS: &[&str] = &[
    "engine.capabilities",
    "engine.clock",
    "engine.timer",
    "engine.interval",
    "engine.actor-timer",
    "engine.nonreentrancy",
    "engine.progress-independence",
    "engine.weak-lifetime",
    "engine.join-result",
    "engine.owned-io",
    "engine.shutdown-boundary",
    "engine.completion",
];

#[derive(Clone, Debug, Default, serde::Serialize)]
pub(crate) struct Coverage {
    pub(crate) completed: BTreeSet<String>,
    pub(crate) failed: BTreeSet<String>,
}

impl Coverage {
    fn mark(&mut self, invariant: &str) {
        self.completed.insert(invariant.to_owned());
    }

    pub(crate) fn merge(&mut self, other: &Self) {
        self.completed.extend(other.completed.iter().cloned());
        self.failed.extend(other.failed.iter().cloned());
    }
}

pub(crate) fn replay(case: &Case, observation: &Observation) -> Result<Coverage, Failure> {
    if observation.steps.len() != case.instructions.len() {
        return Err(harness(format!(
            "observation has {} steps for {} instructions",
            observation.steps.len(),
            case.instructions.len()
        )));
    }
    match case.language {
        Language::Stepped => replay_stepped(case, observation),
        Language::Ownership => replay_ownership(case, observation),
        Language::Native => replay_native(case, observation),
        Language::Discard => replay_discard(case, observation),
    }
}

// ─── Stepped ────────────────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug)]
enum TaskKind {
    Count {
        gate: Option<u8>,
        yields: u8,
        counter: u8,
    },
    Timer {
        deadline: u64,
        counter: u8,
    },
    Timeout {
        deadline: u64,
        gate: u8,
        counter: u8,
    },
    Interval {
        period: u64,
        limit: u8,
        ticks: u8,
        next: Option<u64>,
        counter: u8,
    },
}

struct TaskModel {
    kind: TaskKind,
}

#[derive(Clone, Copy, Debug)]
enum TimerKind {
    Once { deadline: u64 },
    Every { next: Option<u64>, period: u64 },
}

struct TimerModel {
    kind: TimerKind,
    cancelled: bool,
}

#[derive(Default)]
struct ActorModel {
    handled: u64,
}

struct SteppedModel {
    now: u64,
    dropped: bool,
    tasks: BTreeMap<u8, TaskModel>,
    timers: BTreeMap<u8, TimerModel>,
    actors: BTreeMap<u8, ActorModel>,
    counters: BTreeMap<u8, u64>,
    interval_counters: BTreeSet<u8>,
    gates: BTreeSet<u8>,
    pending_actor_messages: u64,
    blocking: u64,
    coverage: Coverage,
}

fn replay_stepped(case: &Case, observation: &Observation) -> Result<Coverage, Failure> {
    let mut model = SteppedModel {
        now: 0,
        dropped: false,
        tasks: BTreeMap::new(),
        timers: BTreeMap::new(),
        actors: BTreeMap::new(),
        counters: BTreeMap::new(),
        interval_counters: BTreeSet::new(),
        gates: BTreeSet::new(),
        pending_actor_messages: 0,
        blocking: 0,
        coverage: Coverage::default(),
    };
    for (instruction, step) in case.instructions.iter().zip(&observation.steps) {
        model
            .check(instruction, &step.outcome)
            .map_err(|failure| failure.with_operation(format!("instruction {}", instruction.id)))?;
    }
    Ok(model.coverage)
}

impl SteppedModel {
    fn check(&mut self, instruction: &Instruction, actual: &Outcome) -> Result<(), Failure> {
        use super::case::Op::*;
        match &instruction.op {
            SpawnCountTask { task, gate, yields } => {
                if self.tasks.contains_key(task) {
                    return Err(harness(format!("duplicate task counter {task}")));
                }
                self.tasks.insert(
                    *task,
                    TaskModel {
                        kind: TaskKind::Count {
                            gate: *gate,
                            yields: *yields,
                            counter: *task,
                        },
                    },
                );
                self.expect_plain(actual)?;
            }
            StartTimer { task, delay_ms } => {
                self.tasks.insert(
                    *task,
                    TaskModel {
                        kind: TaskKind::Timer {
                            deadline: self.now.saturating_add(*delay_ms),
                            counter: *task,
                        },
                    },
                );
                self.expect_plain(actual)?;
            }
            StartTimeout {
                task,
                delay_ms,
                gate,
            } => {
                self.tasks.insert(
                    *task,
                    TaskModel {
                        kind: TaskKind::Timeout {
                            deadline: self.now.saturating_add(*delay_ms),
                            gate: *gate,
                            counter: *task,
                        },
                    },
                );
                self.expect_plain(actual)?;
            }
            StartInterval {
                task,
                period_ms,
                limit,
            } => {
                self.tasks.insert(
                    *task,
                    TaskModel {
                        kind: TaskKind::Interval {
                            period: *period_ms,
                            limit: *limit,
                            ticks: 0,
                            next: None,
                            counter: *task,
                        },
                    },
                );
                self.expect_plain(actual)?;
            }
            SpawnActor { actor } => {
                self.actors.entry(*actor).or_default();
                self.expect_plain(actual)?;
            }
            ScheduleOnce {
                timer,
                actor,
                delay_ms,
            } => {
                if !self.actors.contains_key(actor) {
                    return Err(harness(format!("actor {actor} was not spawned")));
                }
                self.timers.insert(
                    *timer,
                    TimerModel {
                        kind: TimerKind::Once {
                            deadline: self.now.saturating_add(*delay_ms),
                        },
                        cancelled: false,
                    },
                );
                self.expect_plain(actual)?;
            }
            ScheduleEvery {
                timer,
                actor,
                period_ms,
            } => {
                if !self.actors.contains_key(actor) {
                    return Err(harness(format!("actor {actor} was not spawned")));
                }
                self.timers.insert(
                    *timer,
                    TimerModel {
                        kind: TimerKind::Every {
                            next: None,
                            period: *period_ms,
                        },
                        cancelled: false,
                    },
                );
                self.expect_plain(actual)?;
            }
            CancelActorTimer { timer } => {
                if let Some(timer) = self.timers.get_mut(timer) {
                    timer.cancelled = true;
                }
                self.expect_plain(actual)?;
            }
            ReleaseGate { gate } => {
                self.gates.insert(*gate);
                expect_eq(
                    actual,
                    &Outcome::GateReleased,
                    "engine.progress-independence",
                    "gate release",
                )?;
            }
            Step { times } => {
                if self.dropped {
                    return Err(harness("step after engine drop".to_owned()));
                }
                for _ in 0..*times {
                    self.step();
                }
                expect_eq(
                    actual,
                    &Outcome::Ticked { times: *times },
                    "engine.nonreentrancy",
                    "stepping",
                )?;
            }
            AdvanceTime { millis } => {
                self.now = self.now.saturating_add(*millis);
                self.expect_plain(actual)?;
            }
            ObserveCounter { counter } => {
                let value = self.counters.get(counter).copied().unwrap_or(0);
                expect_eq(
                    actual,
                    &Outcome::Counter {
                        counter: *counter,
                        value,
                    },
                    "engine.timer",
                    "counter observation",
                )?;
                if self.interval_counters.contains(counter) {
                    self.coverage.mark("engine.interval");
                } else if value > 0 {
                    self.coverage.mark("engine.timer");
                }
            }
            ObserveActor { actor } => {
                let handled = self
                    .actors
                    .get(actor)
                    .map(|actor| actor.handled)
                    .unwrap_or(0);
                match actual {
                    Outcome::Actor {
                        actor: observed_actor,
                        handled: observed_handled,
                        violations,
                    } if observed_actor == actor
                        && *observed_handled == handled
                        && *violations == 0 =>
                    {
                        self.coverage.mark("engine.nonreentrancy");
                        if handled > 0 {
                            self.coverage.mark("engine.actor-timer");
                        }
                    }
                    Outcome::Actor {
                        actor: observed_actor,
                        violations,
                        ..
                    } if observed_actor == actor && *violations > 0 => {
                        return Err(product(
                            "engine.nonreentrancy",
                            "actor handlers overlapped",
                            format!("actor={actor} violations={violations}"),
                        ));
                    }
                    _ => {
                        return Err(mismatch(
                            "engine.nonreentrancy",
                            "actor observation did not match the independent count",
                            actual,
                        ));
                    }
                }
            }
            ObserveNow => {
                expect_eq(
                    actual,
                    &Outcome::Now { millis: self.now },
                    "engine.clock",
                    "virtual clock",
                )?;
                self.coverage.mark("engine.clock");
            }
            ObserveOwnership => {
                let tasks = self.tasks.len() as u64;
                let actor_timers = self.timers.len() as u64;
                expect_eq(
                    actual,
                    &Outcome::Ownership {
                        tasks,
                        actor_timers,
                        blocking: self.blocking,
                    },
                    "engine.weak-lifetime",
                    "ownership snapshot",
                )?;
                if self.dropped {
                    self.coverage.mark("engine.weak-lifetime");
                }
            }
            ObserveCapabilities => {
                let expected = if self.dropped {
                    Outcome::Capabilities {
                        tasks: false,
                        timers: false,
                        blocking: false,
                        io: false,
                    }
                } else {
                    Outcome::Capabilities {
                        tasks: true,
                        timers: true,
                        blocking: true,
                        io: false,
                    }
                };
                expect_eq(actual, &expected, "engine.capabilities", "capabilities")?;
                self.coverage.mark("engine.capabilities");
            }
            RequireAll => {
                let expected = Outcome::RequireResult { ok: false };
                expect_eq(
                    actual,
                    &expected,
                    "engine.capabilities",
                    "capability binding",
                )?;
                self.coverage.mark("engine.capabilities");
            }
            DropEngine => {
                self.dropped = true;
                self.tasks.clear();
                self.timers.clear();
                self.blocking = 0;
                expect_eq(
                    actual,
                    &Outcome::Dropped,
                    "engine.weak-lifetime",
                    "engine drop",
                )?;
            }
            TimerAfterDrop { .. } => {
                expect_eq(
                    actual,
                    &Outcome::PostDropTimer { pending: true },
                    "engine.weak-lifetime",
                    "post-drop timer",
                )?;
                self.coverage.mark("engine.weak-lifetime");
            }
            SubmitOwnedAfterDrop { value } => {
                expect_eq(
                    actual,
                    &Outcome::PostDropOwned {
                        returned: Some(*value),
                    },
                    "engine.weak-lifetime",
                    "post-drop blocking submission",
                )?;
                self.coverage.mark("engine.weak-lifetime");
            }
            SpawnThreadAfterDrop => {
                expect_eq(
                    actual,
                    &Outcome::PostDropThread { rejected: true },
                    "engine.weak-lifetime",
                    "post-drop owned thread",
                )?;
                self.coverage.mark("engine.weak-lifetime");
            }
            ScheduleAfterDrop => {
                self.expect_plain(actual)?;
                self.coverage.mark("engine.weak-lifetime");
            }
            _ => self.expect_plain(actual)?,
        }
        Ok(())
    }

    fn step(&mut self) {
        if self.pending_actor_messages > 0 {
            if let Some(actor) = self.actors.keys().next().copied() {
                if let Some(state) = self.actors.get_mut(&actor) {
                    state.handled += self.pending_actor_messages;
                }
            }
            self.pending_actor_messages = 0;
        }
        let keys: Vec<u8> = self.tasks.keys().copied().collect();
        for key in keys {
            let Some(task) = self.tasks.get(&key) else {
                continue;
            };
            let mut kind = task.kind;
            let mut finished = false;
            match &mut kind {
                TaskKind::Count {
                    gate,
                    yields,
                    counter,
                } => {
                    let open = gate.is_none_or(|gate| self.gates.contains(&gate));
                    if *yields > 0 {
                        *yields -= 1;
                    } else if open {
                        self.counters
                            .entry(*counter)
                            .and_modify(|value| *value += 1)
                            .or_insert(1);
                        finished = true;
                    }
                }
                TaskKind::Timer { deadline, counter } => {
                    if self.now >= *deadline {
                        self.counters
                            .entry(*counter)
                            .and_modify(|value| *value += 1)
                            .or_insert(1);
                        finished = true;
                    }
                }
                TaskKind::Timeout {
                    deadline,
                    gate,
                    counter,
                } => {
                    let open = self.gates.contains(gate);
                    if self.now >= *deadline {
                        self.counters.insert(*counter, 2);
                        finished = true;
                    } else if open {
                        self.counters.insert(*counter, 1);
                        finished = true;
                    }
                }
                TaskKind::Interval {
                    period,
                    limit,
                    ticks,
                    next,
                    counter,
                } => {
                    let next_deadline = next.unwrap_or_else(|| {
                        let deadline = self.now.saturating_add(*period);
                        *next = Some(deadline);
                        deadline
                    });
                    if self.now >= next_deadline {
                        *ticks += 1;
                        self.counters.insert(*counter, u64::from(*ticks));
                        self.interval_counters.insert(*counter);
                        if *ticks >= *limit {
                            finished = true;
                        } else {
                            *next = Some(self.now.saturating_add(*period));
                        }
                    }
                }
            }
            if let Some(task) = self.tasks.get_mut(&key) {
                task.kind = kind;
            }
            if finished {
                self.tasks.remove(&key);
            }
        }
        let cancelled: Vec<u8> = self
            .timers
            .iter()
            .filter_map(|(key, timer)| timer.cancelled.then_some(*key))
            .collect();
        for key in cancelled {
            self.timers.remove(&key);
        }
        let timer_keys: Vec<u8> = self.timers.keys().copied().collect();
        for key in timer_keys {
            let Some(timer) = self.timers.get(&key) else {
                continue;
            };
            let mut kind = timer.kind;
            let mut finished = false;
            match &mut kind {
                TimerKind::Once { deadline } => {
                    if self.now >= *deadline {
                        self.pending_actor_messages += 1;
                        finished = true;
                    }
                }
                TimerKind::Every { next, period } => {
                    let next_deadline = next.unwrap_or_else(|| {
                        let deadline = self.now.saturating_add(*period);
                        *next = Some(deadline);
                        deadline
                    });
                    if self.now >= next_deadline {
                        self.pending_actor_messages += 1;
                        *next = Some(self.now.saturating_add(*period));
                    }
                }
            }
            if let Some(timer) = self.timers.get_mut(&key) {
                timer.kind = kind;
            }
            if finished {
                self.timers.remove(&key);
            }
        }
    }

    fn expect_plain(&self, actual: &Outcome) -> Result<(), Failure> {
        expect_eq(actual, &Outcome::Applied, "engine.clock", "plain operation")
    }
}

// ─── Ownership ──────────────────────────────────────────────────────────────

struct JoinableModel {
    panic: bool,
}

struct ThreadModel {
    panic: bool,
}

struct CompletionModel {
    value: Option<u32>,
    consumed: bool,
}

struct OwnershipModel {
    dropped: bool,
    gates: BTreeSet<u8>,
    joinables: BTreeMap<u8, JoinableModel>,
    threads: BTreeMap<u8, ThreadModel>,
    completions: BTreeMap<u8, CompletionModel>,
    blocking: u64,
    coverage: Coverage,
}

fn replay_ownership(case: &Case, observation: &Observation) -> Result<Coverage, Failure> {
    let mut model = OwnershipModel {
        dropped: false,
        gates: BTreeSet::new(),
        joinables: BTreeMap::new(),
        threads: BTreeMap::new(),
        completions: BTreeMap::new(),
        blocking: 0,
        coverage: Coverage::default(),
    };
    for (instruction, step) in case.instructions.iter().zip(&observation.steps) {
        model
            .check(instruction, &step.outcome)
            .map_err(|failure| failure.with_operation(format!("instruction {}", instruction.id)))?;
    }
    Ok(model.coverage)
}

impl OwnershipModel {
    fn check(&mut self, instruction: &Instruction, actual: &Outcome) -> Result<(), Failure> {
        use super::case::Op::*;
        match &instruction.op {
            SubmitJoinable { handle, panic, .. } => {
                self.joinables
                    .insert(*handle, JoinableModel { panic: *panic });
                self.blocking += 1;
                expect_eq(
                    actual,
                    &Outcome::Applied,
                    "engine.join-result",
                    "joinable submit",
                )?;
            }
            SubmitOwned { .. } => {
                self.blocking += 1;
                match actual {
                    Outcome::Applied => {}
                    Outcome::WorkRejected { returned } => {
                        return Err(mismatch(
                            "engine.join-result",
                            "owned blocking work was rejected while the engine was live",
                            &format!("returned {returned}"),
                        ));
                    }
                    _ => {
                        return Err(mismatch(
                            "engine.join-result",
                            "owned blocking submit did not produce a result",
                            actual,
                        ));
                    }
                }
            }
            SpawnOwnedThread { thread, panic, .. } => {
                self.threads.insert(*thread, ThreadModel { panic: *panic });
                self.blocking += 1;
                expect_eq(
                    actual,
                    &Outcome::Applied,
                    "engine.owned-io",
                    "owned thread spawn",
                )?;
            }
            ReleaseGate { gate } => {
                self.gates.insert(*gate);
                expect_eq(
                    actual,
                    &Outcome::GateReleased,
                    "engine.progress-independence",
                    "gate",
                )?;
            }
            PollJoinable { handle } => {
                if !self.joinables.contains_key(handle) {
                    return Err(harness(format!("unknown joinable {handle}")));
                }
                if !matches!(actual, Outcome::Finished { .. }) {
                    return Err(mismatch(
                        "engine.join-result",
                        "joinable poll did not report a finished state",
                        actual,
                    ));
                }
            }
            PollOwnedThread { thread } => {
                if !self.threads.contains_key(thread) {
                    return Err(harness(format!("unknown owned thread {thread}")));
                }
                if !matches!(actual, Outcome::Finished { .. }) {
                    return Err(mismatch(
                        "engine.owned-io",
                        "owned-thread poll did not report a finished state",
                        actual,
                    ));
                }
            }
            WaitOwnership {
                tasks,
                actor_timers,
                blocking,
                ..
            } => {
                if *tasks != 0 || *actor_timers != 0 {
                    return Err(harness(
                        "ownership wait expected paused task counts".to_owned(),
                    ));
                }
                if !matches!(actual, Outcome::WaitOwnershipResult { met: true }) {
                    return Err(mismatch(
                        "engine.join-result",
                        "blocking ownership did not settle at the expected count",
                        &format!("expected {blocking}, observed {actual:?}"),
                    ));
                }
                self.blocking = *blocking;
            }
            Join { handle } => {
                let Some(joinable) = self.joinables.remove(handle) else {
                    return Err(harness(format!("unknown joinable {handle}")));
                };
                let expected = if joinable.panic {
                    JoinOutcome::Panicked
                } else {
                    JoinOutcome::Value(0)
                };
                match actual {
                    Outcome::Joined { outcome } => {
                        let matches = match (expected, outcome) {
                            (JoinOutcome::Panicked, JoinOutcome::Panicked) => true,
                            (JoinOutcome::Value(_), JoinOutcome::Value(_)) => true,
                            _ => false,
                        };
                        if !matches {
                            return Err(product(
                                "engine.join-result",
                                "joinable blocking work returned the wrong terminal result",
                                format!("expected {expected:?}, observed {outcome:?}"),
                            ));
                        }
                    }
                    _ => {
                        return Err(mismatch(
                            "engine.join-result",
                            "joinable work was not joined",
                            actual,
                        ));
                    }
                }
                self.blocking = self.blocking.saturating_sub(1);
                self.coverage.mark("engine.join-result");
            }
            JoinThread { thread } => {
                let Some(owned) = self.threads.remove(thread) else {
                    return Err(harness(format!("unknown owned thread {thread}")));
                };
                match actual {
                    Outcome::Joined { outcome }
                        if owned.panic && *outcome == JoinOutcome::Panicked => {}
                    Outcome::Joined { outcome }
                        if !owned.panic && matches!(outcome, JoinOutcome::Value(_)) => {}
                    _ => {
                        return Err(product(
                            "engine.owned-io",
                            "owned I/O thread did not join its terminal result",
                            format!("panic={} observed {actual:?}", owned.panic),
                        ));
                    }
                }
                self.blocking = self.blocking.saturating_sub(1);
                self.coverage.mark("engine.owned-io");
            }
            ObserveOwnership => {
                let expected = Outcome::Ownership {
                    tasks: 0,
                    actor_timers: 0,
                    blocking: self.blocking,
                };
                expect_eq(
                    actual,
                    &expected,
                    "engine.join-result",
                    "ownership snapshot",
                )?;
            }
            ObserveCapabilities => {
                let expected = if self.dropped {
                    Outcome::Capabilities {
                        tasks: false,
                        timers: false,
                        blocking: false,
                        io: false,
                    }
                } else {
                    Outcome::Capabilities {
                        tasks: true,
                        timers: true,
                        blocking: true,
                        io: false,
                    }
                };
                expect_eq(actual, &expected, "engine.capabilities", "capabilities")?;
                self.coverage.mark("engine.capabilities");
            }
            RequireAll => {
                expect_eq(
                    actual,
                    &Outcome::RequireResult { ok: false },
                    "engine.capabilities",
                    "capability binding",
                )?;
                self.coverage.mark("engine.capabilities");
            }
            DropEngine => {
                self.dropped = true;
                self.blocking = 0;
                expect_eq(
                    actual,
                    &Outcome::Dropped,
                    "engine.weak-lifetime",
                    "engine drop",
                )?;
            }
            SubmitOwnedAfterDrop { value } => {
                expect_eq(
                    actual,
                    &Outcome::PostDropOwned {
                        returned: Some(*value),
                    },
                    "engine.weak-lifetime",
                    "post-drop owned work",
                )?;
                self.coverage.mark("engine.weak-lifetime");
            }
            SpawnThreadAfterDrop => {
                expect_eq(
                    actual,
                    &Outcome::PostDropThread { rejected: true },
                    "engine.weak-lifetime",
                    "post-drop owned thread",
                )?;
                self.coverage.mark("engine.weak-lifetime");
            }
            CompletionComplete { completion, value } => {
                let state = self
                    .completions
                    .entry(*completion)
                    .or_insert(CompletionModel {
                        value: None,
                        consumed: false,
                    });
                let accepted = !state.consumed && state.value.is_none();
                if accepted {
                    state.value = Some(*value);
                }
                expect_eq(
                    actual,
                    &Outcome::CompletionComplete { accepted },
                    "engine.completion",
                    "completion publish",
                )?;
                self.coverage.mark("engine.completion");
            }
            CompletionWaitDeadline { completion, .. } => {
                let state = self
                    .completions
                    .entry(*completion)
                    .or_insert(CompletionModel {
                        value: None,
                        consumed: false,
                    });
                let expected = if state.consumed {
                    None
                } else {
                    state.value.take()
                };
                if expected.is_some() {
                    state.consumed = true;
                }
                expect_eq(
                    actual,
                    &Outcome::CompletionDeadline { value: expected },
                    "engine.completion",
                    "completion deadline",
                )?;
                self.coverage.mark("engine.completion");
            }
            CompletionWait { completion } => {
                let state = self
                    .completions
                    .entry(*completion)
                    .or_insert(CompletionModel {
                        value: None,
                        consumed: false,
                    });
                let expected = state.value.take();
                state.consumed = true;
                expect_eq(
                    actual,
                    &Outcome::CompletionValue {
                        value: expected.unwrap_or(0),
                    },
                    "engine.completion",
                    "completion wait",
                )?;
                self.coverage.mark("engine.completion");
            }
            _ => {
                return Err(harness(format!(
                    "ownership lane received unsupported operation {instruction:?}"
                )));
            }
        }
        Ok(())
    }
}

// ─── Native ─────────────────────────────────────────────────────────────────

struct NativeModel {
    blocking: u64,
    gates: BTreeSet<u8>,
    actor_progress: bool,
    ticker_progress: bool,
    coverage: Coverage,
}

fn replay_native(case: &Case, observation: &Observation) -> Result<Coverage, Failure> {
    let mut model = NativeModel {
        blocking: 0,
        gates: BTreeSet::new(),
        actor_progress: false,
        ticker_progress: false,
        coverage: Coverage::default(),
    };
    for (instruction, step) in case.instructions.iter().zip(&observation.steps) {
        model
            .check(instruction, &step.outcome)
            .map_err(|failure| failure.with_operation(format!("instruction {}", instruction.id)))?;
    }
    Ok(model.coverage)
}

impl NativeModel {
    fn check(&mut self, instruction: &Instruction, actual: &Outcome) -> Result<(), Failure> {
        use super::case::Op::*;
        match &instruction.op {
            SpawnActor { .. } | SpawnTicker { .. } | SendActorProbe { .. } => {
                expect_eq(
                    actual,
                    &Outcome::Applied,
                    "engine.progress-independence",
                    "setup",
                )?;
            }
            StartBlockingWork { .. } | StartOwnedIo { .. } => {
                self.blocking += 1;
                expect_eq(
                    actual,
                    &Outcome::Applied,
                    "engine.progress-independence",
                    "work start",
                )?;
            }
            ReleaseGate { gate } => {
                self.gates.insert(*gate);
                expect_eq(
                    actual,
                    &Outcome::GateReleased,
                    "engine.progress-independence",
                    "gate",
                )?;
            }
            WaitActor { .. } => {
                expect_eq(
                    actual,
                    &Outcome::WaitActorResult { met: true },
                    "engine.progress-independence",
                    "actor progress while blocking work is stalled",
                )?;
                self.actor_progress = true;
                self.mark_progress();
            }
            WaitTicker { .. } => {
                expect_eq(
                    actual,
                    &Outcome::WaitTickerResult { met: true },
                    "engine.progress-independence",
                    "supporting-task progress while blocking work is stalled",
                )?;
                self.ticker_progress = true;
                self.mark_progress();
            }
            ObserveActor { actor } => match actual {
                Outcome::Actor {
                    actor: observed,
                    handled,
                    violations,
                } if observed == actor && *violations == 0 && *handled >= 1 => {
                    self.coverage.mark("engine.nonreentrancy");
                }
                _ => {
                    return Err(product(
                        "engine.nonreentrancy",
                        "native actor progress or serialization was not observed",
                        format!("{actual:?}"),
                    ));
                }
            },
            PollJoinable { .. } | PollOwnedThread { .. } => {
                expect_finished(actual)?;
            }
            Join { handle } => {
                match actual {
                    Outcome::Joined {
                        outcome: JoinOutcome::Value(_),
                    } => {}
                    _ => {
                        return Err(product(
                            "engine.join-result",
                            "native joinable work did not return its value",
                            format!("handle={handle} observed {actual:?}"),
                        ));
                    }
                }
                self.blocking = self.blocking.saturating_sub(1);
                self.coverage.mark("engine.join-result");
            }
            JoinThread { thread } => {
                match actual {
                    Outcome::Joined {
                        outcome: JoinOutcome::Value(_),
                    } => {}
                    _ => {
                        return Err(product(
                            "engine.owned-io",
                            "native owned I/O thread did not join its value",
                            format!("thread={thread} observed {actual:?}"),
                        ));
                    }
                }
                self.blocking = self.blocking.saturating_sub(1);
                self.coverage.mark("engine.owned-io");
            }
            ObserveOwnership => match actual {
                Outcome::Ownership { blocking, .. } if *blocking == self.blocking => {}
                Outcome::Ownership { blocking, .. } => {
                    return Err(product(
                        "engine.owned-io",
                        "native blocking ownership count diverged",
                        format!("expected {}, observed {blocking}", self.blocking),
                    ));
                }
                _ => {
                    return Err(mismatch(
                        "engine.owned-io",
                        "native ownership snapshot was malformed",
                        actual,
                    ));
                }
            },
            ObserveCapabilities => {
                expect_eq(
                    actual,
                    &Outcome::Capabilities {
                        tasks: true,
                        timers: true,
                        blocking: true,
                        io: true,
                    },
                    "engine.capabilities",
                    "native capabilities",
                )?;
                self.coverage.mark("engine.capabilities");
            }
            RequireAll => {
                expect_eq(
                    actual,
                    &Outcome::RequireResult { ok: true },
                    "engine.capabilities",
                    "native capability binding",
                )?;
                self.coverage.mark("engine.capabilities");
            }
            DropEngineElapsed => match actual {
                Outcome::DropElapsed { millis } if *millis < 1_000 => {
                    self.coverage.mark("engine.shutdown-boundary");
                }
                Outcome::DropElapsed { millis } => {
                    return Err(product(
                        "engine.shutdown-boundary",
                        "engine drop waited for running blocking I/O",
                        format!("drop took {millis}ms"),
                    ));
                }
                _ => {
                    return Err(mismatch(
                        "engine.shutdown-boundary",
                        "engine drop did not report elapsed time",
                        actual,
                    ));
                }
            },
            _ => {
                return Err(harness(format!(
                    "native lane received unsupported operation {instruction:?}"
                )));
            }
        }
        Ok(())
    }

    fn mark_progress(&mut self) {
        if self.actor_progress && self.ticker_progress && self.blocking >= 2 {
            self.coverage.mark("engine.progress-independence");
        }
    }
}

// ─── Discard ────────────────────────────────────────────────────────────────

fn replay_discard(_case: &Case, observation: &Observation) -> Result<Coverage, Failure> {
    let mut coverage = Coverage::default();
    for step in &observation.steps {
        match &step.outcome {
            Outcome::Applied => {}
            Outcome::Joined {
                outcome: JoinOutcome::Discarded,
            } => {
                coverage.mark("engine.join-result");
            }
            Outcome::Ownership { blocking, .. } if *blocking == 0 => {}
            Outcome::Ownership { blocking, .. } => {
                return Err(product(
                    "engine.join-result",
                    "discarded blocking work retained ownership",
                    format!("blocking={blocking}"),
                ));
            }
            Outcome::Capabilities {
                tasks,
                timers,
                blocking,
                io,
            } if *tasks && *timers && *blocking && !*io => {
                coverage.mark("engine.capabilities");
            }
            Outcome::RequireResult { ok: false } => {
                coverage.mark("engine.capabilities");
            }
            _ => {
                return Err(mismatch(
                    "engine.join-result",
                    "discarding substrate observation was malformed",
                    &format!("{step:?}"),
                ));
            }
        }
    }
    Ok(coverage)
}

// ─── Shared ─────────────────────────────────────────────────────────────────

fn expect_finished(actual: &Outcome) -> Result<(), Failure> {
    match actual {
        Outcome::Finished { .. } => Ok(()),
        _ => Err(mismatch(
            "engine.join-result",
            "work poll did not report a finished state",
            actual,
        )),
    }
}

fn expect_eq(
    actual: &Outcome,
    expected: &Outcome,
    invariant: &str,
    detail: &str,
) -> Result<(), Failure> {
    if actual == expected {
        Ok(())
    } else {
        Err(mismatch(
            invariant,
            detail,
            &format!("expected {expected:?}, observed {actual:?}"),
        ))
    }
}

fn mismatch(invariant: &str, detail: &str, evidence: impl std::fmt::Debug) -> Failure {
    Failure::product(
        "swactor-engine",
        "portable",
        invariant,
        detail,
        format!("{evidence:?}"),
    )
}

fn product(invariant: &str, detail: &str, evidence: String) -> Failure {
    Failure::product("swactor-engine", "portable", invariant, detail, evidence)
}

fn harness(detail: String) -> Failure {
    Failure::harness("swactor-engine", "portable", "engine.observation", detail)
}
