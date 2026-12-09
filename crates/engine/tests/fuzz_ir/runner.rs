//! Real-component executor for the engine component IR.
//!
//! Execution uses the production `Engine`, production time/ownership APIs, a
//! real Tokio substrate for the native lane, and a deterministic discarding
//! substrate only for the documented queued-work cancellation seam.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use swactor::actor::{ActorInterface, Ctx};
use swactor::runtime::{ExternalSender, Runtime, RuntimeConfig, RuntimeParts};
use swactor_engine::{
    ActorCompletion, ActorTimer, BlockingWorkHandle, BoxTask, BoxTimer, BoxWork, Capabilities,
    Engine, EngineHandle, EngineInstant, ExecutionBackend, OwnedIoThread, SteppingBackend,
    TaskSpawner, TokioBackend, TokioConfig,
};

use super::case::{Case, Instruction, JoinOutcome, Observation, ObservedStep, Op, Outcome};

// ─── Fixture primitives ─────────────────────────────────────────────────────

struct Gate {
    open: AtomicBool,
    mutex: Mutex<()>,
    condvar: Condvar,
}

impl Gate {
    fn new() -> Self {
        Self {
            open: AtomicBool::new(false),
            mutex: Mutex::new(()),
            condvar: Condvar::new(),
        }
    }

    fn release(&self) {
        // Publish the predicate under the mutex the waiter holds while it
        // checks: `Condvar::wait` atomically unlocks and blocks, so a store and
        // notification outside the lock can be missed between the waiter's
        // check and its registration, stranding the blocking thread forever.
        let _guard = self
            .mutex
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.open.store(true, Ordering::SeqCst);
        self.condvar.notify_all();
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::SeqCst)
    }

    fn wait_blocking(&self) {
        let mut guard = self
            .mutex
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while !self.is_open() {
            guard = self
                .condvar
                .wait(guard)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }
}

async fn wait_gate(gate: Arc<Gate>) {
    std::future::poll_fn(move |_cx| {
        if gate.is_open() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}

async fn timeout_gate(handle: EngineHandle, delay: Duration, gate: Arc<Gate>) -> Result<(), ()> {
    let timer = handle.timer(delay);
    let mut timer = Box::pin(timer);
    let mut gate = Box::pin(wait_gate(gate));
    std::future::poll_fn(move |cx| {
        if timer.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(()));
        }
        if gate.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Ok(()));
        }
        Poll::Pending
    })
    .await
}

async fn yield_once() {
    let mut yielded = false;
    std::future::poll_fn(move |cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

struct NoopWake;
impl Wake for NoopWake {
    fn wake(self: Arc<Self>) {}
}

fn poll_pending(future: &mut Pin<Box<dyn Future<Output = ()> + Send>>) -> bool {
    let waker: Waker = Waker::from(Arc::new(NoopWake));
    let mut context = Context::from_waker(&waker);
    future.as_mut().poll(&mut context).is_pending()
}

#[derive(Clone)]
pub(crate) struct Probe;

struct ProbeActor {
    handled: Arc<AtomicU64>,
    entered: Arc<AtomicBool>,
    violations: Arc<AtomicU64>,
}

impl ActorInterface for ProbeActor {
    type Incoming = Probe;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx, _msg: Probe) {
        if self.entered.swap(true, Ordering::SeqCst) {
            self.violations.fetch_add(1, Ordering::SeqCst);
        }
        self.handled.fetch_add(1, Ordering::SeqCst);
        self.entered.store(false, Ordering::SeqCst);
    }
}

fn wait_until(condition: impl Fn() -> bool, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if condition() {
            return true;
        }
        if Instant::now() >= deadline {
            return condition();
        }
        std::thread::yield_now();
    }
}

fn join_handle<T: Send + 'static + Into<u32>>(
    handle: BlockingWorkHandle<T>,
    timeout: Duration,
) -> JoinOutcome {
    if !wait_until(|| handle.is_finished(), timeout) {
        return JoinOutcome::Unfinished;
    }
    match handle.join() {
        Ok(value) => JoinOutcome::Value(value.into()),
        Err(_) => JoinOutcome::Panicked,
    }
}

fn join_thread<T: Send + 'static + Into<u32>>(
    thread: OwnedIoThread<T>,
    timeout: Duration,
) -> JoinOutcome {
    if !wait_until(|| thread.is_finished(), timeout) {
        return JoinOutcome::Unfinished;
    }
    match thread.join() {
        Ok(value) => JoinOutcome::Value(value.into()),
        Err(_) => JoinOutcome::Panicked,
    }
}

// ─── Discarding substrate for queued-work cancellation ─────────────────────

struct DiscardingBackend;

impl ExecutionBackend for DiscardingBackend {
    fn spawn(&self, _task: BoxTask) {}
    fn spawn_blocking(&self, _work: BoxWork) {}
    fn timer(&self, _delay: Duration) -> BoxTimer {
        Box::pin(std::future::pending())
    }
    fn now(&self) -> EngineInstant {
        EngineInstant::now()
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            tasks: true,
            timers: true,
            blocking: true,
            io: false,
        }
    }
}

// ─── Stepped executor ───────────────────────────────────────────────────────

type ActorCounters = (Arc<AtomicU64>, Arc<AtomicBool>, Arc<AtomicU64>);

struct SteppedExecutor {
    engine: Option<Engine>,
    backend: Option<SteppingBackend>,
    handle: EngineHandle,
    tasks: TaskSpawner,
    blocking: swactor_engine::BlockingWorkSender,
    runtime: Runtime,
    sender: ExternalSender,
    start: Instant,
    dropped: bool,
    counters: BTreeMap<u8, Arc<AtomicU64>>,
    gates: BTreeMap<u8, Arc<Gate>>,
    actors: BTreeMap<u8, ActorCounters>,
    actor_addresses: BTreeMap<u8, swactor::actor::ActorAddress>,
    timers: BTreeMap<u8, ActorTimer>,
    steps: Vec<ObservedStep>,
}

impl SteppedExecutor {
    fn new(case: &Case, mint: &dyn Fn(&Engine) -> TaskSpawner) -> Self {
        let _ = case;
        let parts = RuntimeParts::new(RuntimeConfig::default());
        let runtime = parts.runtime().clone();
        let backend = SteppingBackend::new();
        let engine = Engine::new(parts, backend.clone()).expect("stepping engine");
        let handle = engine.handle();
        let tasks = mint(&engine);
        let blocking = handle.blocking_work_sender();
        let sender = runtime.create_sender();
        let start = handle.now().to_instant();
        Self {
            engine: Some(engine),
            backend: Some(backend),
            handle,
            tasks,
            blocking,
            runtime,
            sender,
            start,
            dropped: false,
            counters: BTreeMap::new(),
            gates: BTreeMap::new(),
            actors: BTreeMap::new(),
            actor_addresses: BTreeMap::new(),
            timers: BTreeMap::new(),
            steps: Vec::new(),
        }
    }

    fn run(mut self, case: &Case) -> Observation {
        for instruction in &case.instructions {
            let outcome = self.execute(instruction);
            self.steps.push(ObservedStep {
                id: instruction.id,
                outcome,
            });
        }
        Observation { steps: self.steps }
    }

    fn counter(&mut self, id: u8) -> Arc<AtomicU64> {
        Arc::clone(
            self.counters
                .entry(id)
                .or_insert_with(|| Arc::new(AtomicU64::new(0))),
        )
    }

    fn gate(&mut self, id: u8) -> Arc<Gate> {
        Arc::clone(
            self.gates
                .entry(id)
                .or_insert_with(|| Arc::new(Gate::new())),
        )
    }

    fn execute(&mut self, instruction: &Instruction) -> Outcome {
        match &instruction.op {
            Op::SpawnCountTask { task, gate, yields } => {
                let counter = self.counter(*task);
                let gate = gate.map(|gate| self.gate(gate));
                let yields = *yields;
                self.tasks.spawn(async move {
                    for _ in 0..yields {
                        yield_once().await;
                    }
                    if let Some(gate) = gate {
                        wait_gate(gate).await;
                    }
                    counter.fetch_add(1, Ordering::SeqCst);
                });
                Outcome::Applied
            }
            Op::StartTimer { task, delay_ms } => {
                let counter = self.counter(*task);
                let handle = self.handle.clone();
                let delay = Duration::from_millis(*delay_ms);
                self.tasks.spawn(async move {
                    handle.timer(delay).await;
                    counter.fetch_add(1, Ordering::SeqCst);
                });
                Outcome::Applied
            }
            Op::StartTimeout {
                task,
                delay_ms,
                gate,
            } => {
                let counter = self.counter(*task);
                let handle = self.handle.clone();
                let delay = Duration::from_millis(*delay_ms);
                let gate = self.gate(*gate);
                self.tasks.spawn(async move {
                    let result = timeout_gate(handle, delay, gate).await;
                    counter.fetch_add(if result.is_ok() { 1 } else { 2 }, Ordering::SeqCst);
                });
                Outcome::Applied
            }
            Op::StartInterval {
                task,
                period_ms,
                limit,
            } => {
                let counter = self.counter(*task);
                let handle = self.handle.clone();
                let period = Duration::from_millis(*period_ms);
                let limit = *limit;
                self.tasks.spawn(async move {
                    let mut interval = Box::pin(handle.interval(period));
                    for _ in 0..limit {
                        interval.as_mut().await;
                        counter.fetch_add(1, Ordering::SeqCst);
                    }
                });
                Outcome::Applied
            }
            Op::SpawnActor { actor } => {
                let handled = Arc::new(AtomicU64::new(0));
                let entered = Arc::new(AtomicBool::new(false));
                let violations = Arc::new(AtomicU64::new(0));
                let address = self
                    .runtime
                    .spawn(ProbeActor {
                        handled: Arc::clone(&handled),
                        entered: Arc::clone(&entered),
                        violations: Arc::clone(&violations),
                    })
                    .expect("spawn probe actor");
                self.actor_addresses.insert(*actor, address);
                self.actors.insert(*actor, (handled, entered, violations));
                Outcome::Applied
            }
            Op::ScheduleOnce {
                timer,
                actor,
                delay_ms,
            } => {
                let Some(address) = self.actor_addresses.get(actor).copied() else {
                    return Outcome::Applied;
                };
                let scheduled = self.handle.send_after(
                    Duration::from_millis(*delay_ms),
                    self.sender.clone(),
                    address,
                    Probe,
                );
                self.timers.insert(*timer, scheduled);
                Outcome::Applied
            }
            Op::ScheduleEvery {
                timer,
                actor,
                period_ms,
            } => {
                let Some(address) = self.actor_addresses.get(actor).copied() else {
                    return Outcome::Applied;
                };
                let scheduled = self.handle.send_every(
                    Duration::from_millis(*period_ms),
                    self.sender.clone(),
                    address,
                    Probe,
                );
                self.timers.insert(*timer, scheduled);
                Outcome::Applied
            }
            Op::CancelActorTimer { timer } => {
                if let Some(timer) = self.timers.get(timer) {
                    timer.cancel();
                }
                Outcome::Applied
            }
            Op::ReleaseGate { gate } => {
                self.gate(*gate).release();
                Outcome::GateReleased
            }
            Op::Step { times } => {
                if let Some(backend) = self.backend.as_ref() {
                    for _ in 0..*times {
                        backend.step();
                    }
                }
                Outcome::Ticked { times: *times }
            }
            Op::AdvanceTime { millis } => {
                if let Some(backend) = self.backend.as_ref() {
                    backend.advance_time(Duration::from_millis(*millis));
                }
                Outcome::Applied
            }
            Op::ObserveCounter { counter } => Outcome::Counter {
                counter: *counter,
                value: self
                    .counters
                    .get(counter)
                    .map(|counter| counter.load(Ordering::SeqCst))
                    .unwrap_or(0),
            },
            Op::ObserveActor { actor } => {
                let Some((handled, _, violations)) = self.actors.get(actor) else {
                    return Outcome::Actor {
                        actor: *actor,
                        handled: 0,
                        violations: 0,
                    };
                };
                Outcome::Actor {
                    actor: *actor,
                    handled: handled.load(Ordering::SeqCst),
                    violations: violations.load(Ordering::SeqCst),
                }
            }
            Op::ObserveNow => {
                let now = self.handle.now().to_instant();
                Outcome::Now {
                    millis: now.duration_since(self.start).as_millis() as u64,
                }
            }
            Op::ObserveOwnership => {
                let snapshot = self.handle.ownership_snapshot();
                Outcome::Ownership {
                    tasks: snapshot.tasks,
                    actor_timers: snapshot.actor_timers,
                    blocking: snapshot.blocking,
                }
            }
            Op::ObserveCapabilities => capabilities(self.handle.capabilities()),
            Op::RequireAll => Outcome::RequireResult {
                ok: self.handle.require(Capabilities::ALL).is_ok(),
            },
            Op::DropEngine => {
                drop(self.engine.take());
                drop(self.backend.take());
                self.dropped = true;
                Outcome::Dropped
            }
            Op::TimerAfterDrop { delay_ms } => {
                let timer = self.handle.timer(Duration::from_millis(*delay_ms));
                let mut timer: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(timer);
                Outcome::PostDropTimer {
                    pending: poll_pending(&mut timer),
                }
            }
            Op::SubmitOwnedAfterDrop { value } => {
                let value = *value;
                Outcome::PostDropOwned {
                    returned: self.blocking.submit_owned(value, |_value| {}).err(),
                }
            }
            Op::SpawnThreadAfterDrop => Outcome::PostDropThread {
                rejected: self
                    .blocking
                    .spawn_owned_thread("post-drop", || 0_u32)
                    .is_err(),
            },
            Op::ScheduleAfterDrop => {
                let timer = self.handle.send_after(
                    Duration::from_millis(10),
                    self.sender.clone(),
                    swactor::actor::ActorAddress([0x5a; 32]),
                    Probe,
                );
                timer.cancel();
                Outcome::Applied
            }
            _ => Outcome::Applied,
        }
    }
}

fn capabilities(capabilities: Capabilities) -> Outcome {
    Outcome::Capabilities {
        tasks: capabilities.tasks,
        timers: capabilities.timers,
        blocking: capabilities.blocking,
        io: capabilities.io,
    }
}

// ─── Ownership executor ─────────────────────────────────────────────────────

struct OwnershipExecutor {
    engine: Option<Engine>,
    backend: Option<SteppingBackend>,
    handle: EngineHandle,
    blocking: swactor_engine::BlockingWorkSender,
    gates: BTreeMap<u8, Arc<Gate>>,
    joinables: BTreeMap<u8, BlockingWorkHandle<u32>>,
    threads: BTreeMap<u8, OwnedIoThread<u32>>,
    completions: BTreeMap<u8, ActorCompletion<u32>>,
    work_counters: BTreeMap<u8, Arc<AtomicU64>>,
    steps: Vec<ObservedStep>,
}

impl OwnershipExecutor {
    fn new() -> Self {
        let parts = RuntimeParts::new(RuntimeConfig::default());
        let backend = SteppingBackend::new();
        let engine = Engine::new(parts, backend.clone()).expect("stepping engine");
        let handle = engine.handle();
        let blocking = handle.blocking_work_sender();
        Self {
            engine: Some(engine),
            backend: Some(backend),
            handle,
            blocking,
            gates: BTreeMap::new(),
            joinables: BTreeMap::new(),
            threads: BTreeMap::new(),
            completions: BTreeMap::new(),
            work_counters: BTreeMap::new(),
            steps: Vec::new(),
        }
    }

    fn run(mut self, case: &Case) -> Observation {
        for instruction in &case.instructions {
            let outcome = self.execute(instruction);
            self.steps.push(ObservedStep {
                id: instruction.id,
                outcome,
            });
        }
        Observation { steps: self.steps }
    }

    fn gate(&mut self, id: u8) -> Arc<Gate> {
        Arc::clone(
            self.gates
                .entry(id)
                .or_insert_with(|| Arc::new(Gate::new())),
        )
    }

    fn execute(&mut self, instruction: &Instruction) -> Outcome {
        match &instruction.op {
            Op::SubmitJoinable {
                handle,
                gate,
                value,
                panic,
            } => {
                let gate = self.gate(*gate);
                let value = *value;
                let panic = *panic;
                match self.blocking.submit_joinable(move || {
                    gate.wait_blocking();
                    if panic {
                        panic!("intentional engine fuzz panic");
                    }
                    value
                }) {
                    Ok(work) => {
                        self.joinables.insert(*handle, work);
                        Outcome::Applied
                    }
                    Err(_) => Outcome::Joined {
                        outcome: JoinOutcome::Discarded,
                    },
                }
            }
            Op::SubmitOwned { work, gate, value } => {
                let gate = self.gate(*gate);
                let value = *value;
                let counter = Arc::clone(
                    self.work_counters
                        .entry(*work)
                        .or_insert_with(|| Arc::new(AtomicU64::new(0))),
                );
                match self.blocking.submit_owned(value, move |value| {
                    gate.wait_blocking();
                    counter.fetch_add(u64::from(value), Ordering::SeqCst);
                }) {
                    Ok(()) => Outcome::Applied,
                    Err(returned) => Outcome::WorkRejected { returned },
                }
            }
            Op::SpawnOwnedThread {
                thread,
                gate,
                value,
                panic,
            } => {
                let gate = self.gate(*gate);
                let value = *value;
                let panic = *panic;
                match self.blocking.spawn_owned_thread("fuzz-owned", move || {
                    gate.wait_blocking();
                    if panic {
                        panic!("intentional engine fuzz panic");
                    }
                    value
                }) {
                    Ok(owned) => {
                        self.threads.insert(*thread, owned);
                        Outcome::Applied
                    }
                    Err(_) => Outcome::Joined {
                        outcome: JoinOutcome::Discarded,
                    },
                }
            }
            Op::PollJoinable { handle } => Outcome::Finished {
                finished: self
                    .joinables
                    .get(handle)
                    .is_some_and(BlockingWorkHandle::is_finished),
            },
            Op::PollOwnedThread { thread } => Outcome::Finished {
                finished: self
                    .threads
                    .get(thread)
                    .is_some_and(OwnedIoThread::is_finished),
            },
            Op::ReleaseGate { gate } => {
                self.gate(*gate).release();
                Outcome::GateReleased
            }
            Op::WaitOwnership {
                tasks,
                actor_timers,
                blocking,
                timeout_ms,
            } => {
                let expected = (*tasks, *actor_timers, *blocking);
                let handle = self.handle.clone();
                let met = wait_until(
                    || {
                        let snapshot = handle.ownership_snapshot();
                        (snapshot.tasks, snapshot.actor_timers, snapshot.blocking) == expected
                    },
                    Duration::from_millis(*timeout_ms),
                );
                Outcome::WaitOwnershipResult { met }
            }
            Op::Join { handle } => {
                let Some(work) = self.joinables.remove(handle) else {
                    return Outcome::Joined {
                        outcome: JoinOutcome::Unfinished,
                    };
                };
                Outcome::Joined {
                    outcome: join_handle(work, Duration::from_secs(2)),
                }
            }
            Op::JoinThread { thread } => {
                let Some(thread) = self.threads.remove(thread) else {
                    return Outcome::Joined {
                        outcome: JoinOutcome::Unfinished,
                    };
                };
                Outcome::Joined {
                    outcome: join_thread(thread, Duration::from_secs(2)),
                }
            }
            Op::ObserveOwnership => {
                let snapshot = self.handle.ownership_snapshot();
                Outcome::Ownership {
                    tasks: snapshot.tasks,
                    actor_timers: snapshot.actor_timers,
                    blocking: snapshot.blocking,
                }
            }
            Op::ObserveCapabilities => capabilities(self.handle.capabilities()),
            Op::RequireAll => Outcome::RequireResult {
                ok: self.handle.require(Capabilities::ALL).is_ok(),
            },
            Op::CompletionComplete { completion, value } => {
                let completion = self.completions.entry(*completion).or_default();
                Outcome::CompletionComplete {
                    accepted: completion.complete(*value).is_ok(),
                }
            }
            Op::CompletionWaitDeadline { completion, millis } => {
                let completion = self.completions.entry(*completion).or_default();
                Outcome::CompletionDeadline {
                    value: completion.wait_deadline(Duration::from_millis(*millis)),
                }
            }
            Op::CompletionWait { completion } => {
                let Some(completion) = self.completions.get(completion) else {
                    return Outcome::CompletionValue { value: 0 };
                };
                Outcome::CompletionValue {
                    value: completion.wait(),
                }
            }
            Op::DropEngine => {
                drop(self.engine.take());
                drop(self.backend.take());
                Outcome::Dropped
            }
            Op::SubmitOwnedAfterDrop { value } => Outcome::PostDropOwned {
                returned: self.blocking.submit_owned(*value, |_value| {}).err(),
            },
            Op::SpawnThreadAfterDrop => Outcome::PostDropThread {
                rejected: self
                    .blocking
                    .spawn_owned_thread("post-drop", || 0_u32)
                    .is_err(),
            },
            _ => Outcome::Applied,
        }
    }
}

// ─── Native executor ────────────────────────────────────────────────────────

struct NativeExecutor {
    engine: Option<Engine>,
    handle: EngineHandle,
    tasks: TaskSpawner,
    blocking: swactor_engine::BlockingWorkSender,
    runtime: Runtime,
    sender: ExternalSender,
    gates: BTreeMap<u8, Arc<Gate>>,
    actors: BTreeMap<u8, (Arc<AtomicU64>, Arc<AtomicU64>)>,
    actor_addresses: BTreeMap<u8, swactor::actor::ActorAddress>,
    tickers: BTreeMap<u8, Arc<AtomicU64>>,
    joinables: BTreeMap<u8, BlockingWorkHandle<u32>>,
    threads: BTreeMap<u8, OwnedIoThread<u32>>,
    steps: Vec<ObservedStep>,
}

impl NativeExecutor {
    fn new(case: &Case, mint: &dyn Fn(&Engine) -> TaskSpawner) -> Self {
        let parts = RuntimeParts::new(RuntimeConfig::default());
        let runtime = parts.runtime().clone();
        let backend = TokioBackend::new(TokioConfig {
            worker_threads: usize::from(case.worker_threads),
            core_idle_poll: Duration::from_micros(500),
            ..TokioConfig::default()
        })
        .expect("tokio backend");
        let engine = Engine::new(parts, backend).expect("native engine");
        let handle = engine.handle();
        let tasks = mint(&engine);
        let blocking = handle.blocking_work_sender();
        let sender = runtime.create_sender();
        Self {
            engine: Some(engine),
            handle,
            tasks,
            blocking,
            runtime,
            sender,
            gates: BTreeMap::new(),
            actors: BTreeMap::new(),
            actor_addresses: BTreeMap::new(),
            tickers: BTreeMap::new(),
            joinables: BTreeMap::new(),
            threads: BTreeMap::new(),
            steps: Vec::new(),
        }
    }

    fn run(mut self, case: &Case) -> Observation {
        for instruction in &case.instructions {
            let outcome = self.execute(instruction);
            self.steps.push(ObservedStep {
                id: instruction.id,
                outcome,
            });
        }
        Observation { steps: self.steps }
    }

    fn gate(&mut self, id: u8) -> Arc<Gate> {
        Arc::clone(
            self.gates
                .entry(id)
                .or_insert_with(|| Arc::new(Gate::new())),
        )
    }

    fn execute(&mut self, instruction: &Instruction) -> Outcome {
        match &instruction.op {
            Op::SpawnActor { actor } => {
                let handled = Arc::new(AtomicU64::new(0));
                let violations = Arc::new(AtomicU64::new(0));
                let entered = Arc::new(AtomicBool::new(false));
                let address = self
                    .runtime
                    .spawn(ProbeActor {
                        handled: Arc::clone(&handled),
                        entered,
                        violations: Arc::clone(&violations),
                    })
                    .expect("spawn probe actor");
                self.actor_addresses.insert(*actor, address);
                self.actors.insert(*actor, (handled, violations));
                Outcome::Applied
            }
            Op::SpawnTicker { ticker, limit } => {
                let counter = Arc::new(AtomicU64::new(0));
                let counter_for_task = Arc::clone(&counter);
                let limit = *limit;
                self.tasks.spawn(async move {
                    for _ in 0..limit {
                        yield_once().await;
                        counter_for_task.fetch_add(1, Ordering::SeqCst);
                    }
                });
                self.tickers.insert(*ticker, counter);
                Outcome::Applied
            }
            Op::SendActorProbe { actor } => {
                let Some(address) = self.actor_addresses.get(actor).copied() else {
                    return Outcome::Applied;
                };
                let _ = self.sender.send_to(address, Probe);
                Outcome::Applied
            }
            Op::WaitActor {
                actor,
                minimum,
                timeout_ms,
            } => {
                let handled = self
                    .actors
                    .get(actor)
                    .map(|(handled, _)| Arc::clone(handled));
                let met = handled.is_some_and(|handled| {
                    wait_until(
                        || handled.load(Ordering::SeqCst) >= *minimum,
                        Duration::from_millis(*timeout_ms),
                    )
                });
                Outcome::WaitActorResult { met }
            }
            Op::WaitTicker {
                ticker,
                minimum,
                timeout_ms,
            } => {
                let counter = self.tickers.get(ticker).cloned();
                let met = counter.is_some_and(|counter| {
                    wait_until(
                        || counter.load(Ordering::SeqCst) >= u64::from(*minimum),
                        Duration::from_millis(*timeout_ms),
                    )
                });
                Outcome::WaitTickerResult { met }
            }
            Op::ObserveActor { actor } => {
                let Some((handled, violations)) = self.actors.get(actor) else {
                    return Outcome::Actor {
                        actor: *actor,
                        handled: 0,
                        violations: 0,
                    };
                };
                Outcome::Actor {
                    actor: *actor,
                    handled: handled.load(Ordering::SeqCst),
                    violations: violations.load(Ordering::SeqCst),
                }
            }
            Op::StartBlockingWork {
                handle,
                gate,
                value,
            } => {
                let gate = self.gate(*gate);
                let value = *value;
                match self.blocking.submit_joinable(move || {
                    gate.wait_blocking();
                    value
                }) {
                    Ok(work) => {
                        self.joinables.insert(*handle, work);
                        Outcome::Applied
                    }
                    Err(_) => Outcome::Joined {
                        outcome: JoinOutcome::Discarded,
                    },
                }
            }
            Op::StartOwnedIo {
                thread,
                gate,
                value,
            } => {
                let gate = self.gate(*gate);
                let value = *value;
                match self.blocking.spawn_owned_thread("native-owned", move || {
                    gate.wait_blocking();
                    value
                }) {
                    Ok(owned) => {
                        self.threads.insert(*thread, owned);
                        Outcome::Applied
                    }
                    Err(_) => Outcome::Joined {
                        outcome: JoinOutcome::Discarded,
                    },
                }
            }
            Op::ReleaseGate { gate } => {
                self.gate(*gate).release();
                Outcome::GateReleased
            }
            Op::PollJoinable { handle } => Outcome::Finished {
                finished: self
                    .joinables
                    .get(handle)
                    .is_some_and(BlockingWorkHandle::is_finished),
            },
            Op::PollOwnedThread { thread } => Outcome::Finished {
                finished: self
                    .threads
                    .get(thread)
                    .is_some_and(OwnedIoThread::is_finished),
            },
            Op::WaitOwnership {
                tasks,
                actor_timers,
                blocking,
                timeout_ms,
            } => {
                let expected = (*tasks, *actor_timers, *blocking);
                let handle = self.handle.clone();
                let met = wait_until(
                    || {
                        let snapshot = handle.ownership_snapshot();
                        (snapshot.tasks, snapshot.actor_timers, snapshot.blocking) == expected
                    },
                    Duration::from_millis(*timeout_ms),
                );
                Outcome::WaitOwnershipResult { met }
            }
            Op::Join { handle } => {
                let Some(work) = self.joinables.remove(handle) else {
                    return Outcome::Joined {
                        outcome: JoinOutcome::Unfinished,
                    };
                };
                Outcome::Joined {
                    outcome: join_handle(work, Duration::from_secs(5)),
                }
            }
            Op::JoinThread { thread } => {
                let Some(thread) = self.threads.remove(thread) else {
                    return Outcome::Joined {
                        outcome: JoinOutcome::Unfinished,
                    };
                };
                Outcome::Joined {
                    outcome: join_thread(thread, Duration::from_secs(5)),
                }
            }
            Op::ObserveOwnership => {
                let snapshot = self.handle.ownership_snapshot();
                Outcome::Ownership {
                    tasks: snapshot.tasks,
                    actor_timers: snapshot.actor_timers,
                    blocking: snapshot.blocking,
                }
            }
            Op::ObserveCapabilities => capabilities(self.handle.capabilities()),
            Op::RequireAll => Outcome::RequireResult {
                ok: self.handle.require(Capabilities::ALL).is_ok(),
            },
            Op::DropEngineElapsed => {
                let started = Instant::now();
                drop(self.engine.take());
                Outcome::DropElapsed {
                    millis: started.elapsed().as_millis() as u64,
                }
            }
            Op::DropEngine => {
                drop(self.engine.take());
                Outcome::Dropped
            }
            _ => Outcome::Applied,
        }
    }
}

// ─── Discard executor ───────────────────────────────────────────────────────

struct DiscardExecutor {
    _engine: Engine,
    handle: EngineHandle,
    joinables: BTreeMap<u8, BlockingWorkHandle<u32>>,
    steps: Vec<ObservedStep>,
}

impl DiscardExecutor {
    fn new() -> Self {
        let parts = RuntimeParts::new(RuntimeConfig::default());
        let engine = Engine::new(parts, DiscardingBackend).expect("discarding engine");
        let handle = engine.handle();
        Self {
            _engine: engine,
            handle,
            joinables: BTreeMap::new(),
            steps: Vec::new(),
        }
    }

    fn run(mut self, case: &Case) -> Observation {
        for instruction in &case.instructions {
            let outcome = self.execute(instruction);
            self.steps.push(ObservedStep {
                id: instruction.id,
                outcome,
            });
        }
        Observation { steps: self.steps }
    }

    fn execute(&mut self, instruction: &Instruction) -> Outcome {
        match &instruction.op {
            Op::SubmitDiscarded { handle } => {
                let work = self.handle.blocking_work_sender().submit_joinable(|| 7_u32);
                match work {
                    Ok(work) => {
                        self.joinables.insert(*handle, work);
                        Outcome::Applied
                    }
                    Err(_) => Outcome::Joined {
                        outcome: JoinOutcome::Discarded,
                    },
                }
            }
            Op::Join { handle } => {
                let Some(work) = self.joinables.remove(handle) else {
                    return Outcome::Joined {
                        outcome: JoinOutcome::Unfinished,
                    };
                };
                Outcome::Joined {
                    outcome: match work.join() {
                        Ok(value) => JoinOutcome::Value(value),
                        Err(_) => JoinOutcome::Discarded,
                    },
                }
            }
            Op::ObserveOwnership => {
                let snapshot = self.handle.ownership_snapshot();
                Outcome::Ownership {
                    tasks: snapshot.tasks,
                    actor_timers: snapshot.actor_timers,
                    blocking: snapshot.blocking,
                }
            }
            Op::ObserveCapabilities => capabilities(self.handle.capabilities()),
            Op::RequireAll => Outcome::RequireResult {
                ok: self.handle.require(Capabilities::ALL).is_ok(),
            },
            _ => Outcome::Applied,
        }
    }
}

pub(crate) fn execute(
    case: &Case,
    mint: &dyn Fn(&Engine) -> TaskSpawner,
) -> Result<Observation, crate::Failure> {
    match case.language {
        super::case::Language::Stepped => Ok(SteppedExecutor::new(case, mint).run(case)),
        super::case::Language::Ownership => Ok(OwnershipExecutor::new().run(case)),
        super::case::Language::Native => Ok(NativeExecutor::new(case, mint).run(case)),
        super::case::Language::Discard => Ok(DiscardExecutor::new().run(case)),
    }
}
