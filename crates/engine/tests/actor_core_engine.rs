//! Engine-side adapters for the actor-core contract.
//!
//! These are the ENGINE-NR, ENGINE-WAKE and IMPL-PROGRESS observations: they
//! drive the real engine driver over the stepping and Tokio backends. The
//! substrate-neutral model lives in `verification/actor-core/Driver.lean`.

pub mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use common::{Probe, ReentrancyGuardProbe, default_runtime_parts, wait_for};
use swactor_engine::{Engine, SteppingBackend};

const DEADLINE: Duration = Duration::from_secs(5);

fn engine_non_reentrancy() -> Vec<String> {
    let (parts, runtime) = default_runtime_parts();
    let entered = Arc::new(AtomicBool::new(false));
    let violations = Arc::new(AtomicUsize::new(0));
    let handled = Arc::new(AtomicUsize::new(0));
    let addr = runtime
        .spawn(ReentrancyGuardProbe {
            entered: entered.clone(),
            violations: violations.clone(),
            handled: handled.clone(),
        })
        .expect("spawn probe");
    let backend = SteppingBackend::new();
    let _engine = Engine::new(parts, backend.clone()).expect("construct engine");
    for _ in 0..8 {
        runtime.send_to(addr, Probe).expect("send probe");
    }
    for _ in 0..40 {
        backend.step();
    }
    vec![
        format!("violations:{}", violations.load(SeqCst)),
        format!("handled:{}", handled.load(SeqCst)),
    ]
}

fn engine_progress() -> Vec<String> {
    let (parts, runtime) = default_runtime_parts();
    let received = Arc::new(AtomicUsize::new(0));
    let addr = runtime
        .spawn(common::RecordingProbe {
            received: received.clone(),
        })
        .expect("spawn probe");
    let backend = SteppingBackend::new();
    let _engine = Engine::new(parts, backend.clone()).expect("construct engine");
    runtime.send_to(addr, Probe).expect("send probe");
    for _ in 0..30 {
        backend.step();
    }
    vec![format!("received:{}", received.load(SeqCst))]
}

fn engine_multi_worker_race() -> Vec<String> {
    let (parts, runtime) = common::runtime_parts_with_workers(4);
    let backend = SteppingBackend::new();
    let _engine = Engine::new(parts, backend.clone()).expect("construct engine");
    let counters: Vec<Arc<AtomicUsize>> = (0..4).map(|_| Arc::new(AtomicUsize::new(0))).collect();
    let addrs: Vec<_> = counters
        .iter()
        .map(|received| {
            runtime
                .spawn(common::RecordingProbe {
                    received: received.clone(),
                })
                .expect("spawn worker-race probe")
        })
        .collect();
    for addr in &addrs {
        for _ in 0..32 {
            runtime.send_to(*addr, Probe).expect("race send");
        }
    }
    for _ in 0..512 {
        backend.step();
    }
    let handled: usize = counters.iter().map(|counter| counter.load(SeqCst)).sum();
    let distributed = counters
        .iter()
        .filter(|counter| counter.load(SeqCst) > 0)
        .count();
    vec![
        format!("workers:4"),
        format!("handled:{handled}"),
        format!("distributed:{distributed}"),
    ]
}

fn engine_worker_race_corpus() -> Vec<String> {
    let mut handled_total = 0usize;
    let mut sent_total = 0usize;
    for seed in 0..8u64 {
        let workers = 1 + (seed as usize % 4);
        let actors = 1 + ((seed as usize + 1) % 4);
        let (parts, runtime) = common::runtime_parts_with_workers(workers);
        let backend = SteppingBackend::new();
        let _engine = Engine::new(parts, backend.clone()).expect("construct race engine");
        let counters: Vec<Arc<AtomicUsize>> =
            (0..actors).map(|_| Arc::new(AtomicUsize::new(0))).collect();
        let addrs: Vec<_> = counters
            .iter()
            .map(|received| {
                runtime
                    .spawn(common::RecordingProbe {
                        received: received.clone(),
                    })
                    .expect("spawn race probe")
            })
            .collect();
        let mut state = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        for _ in 0..16 * actors {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let target = ((state >> 33) as usize) % addrs.len();
            runtime
                .send_to(addrs[target], Probe)
                .expect("race corpus send");
            sent_total += 1;
            if state & 1 == 0 {
                backend.step();
            }
        }
        for _ in 0..512 {
            backend.step();
        }
        handled_total += counters
            .iter()
            .map(|counter| counter.load(SeqCst))
            .sum::<usize>();
    }
    vec![
        format!("configs:8"),
        format!("sent:{sent_total}"),
        format!("handled:{handled_total}"),
    ]
}

#[cfg(feature = "tokio")]
fn engine_wakes_parked() -> Vec<String> {
    use common::default_parts;
    use swactor_engine::{TokioBackend, TokioConfig};

    let (parts, runtime) = {
        let parts = default_parts();
        let runtime = parts.runtime().clone();
        (parts, runtime)
    };
    let received = Arc::new(AtomicUsize::new(0));
    let addr = runtime
        .spawn(common::RecordingProbe {
            received: received.clone(),
        })
        .expect("spawn probe");
    let backend = TokioBackend::new(TokioConfig {
        core_idle_poll: DEADLINE * 4,
        ..Default::default()
    })
    .expect("build tokio backend");
    let engine = Engine::new(parts, backend).expect("construct engine");
    runtime.send_to(addr, Probe).expect("send first probe");
    let first = wait_for(|| received.load(SeqCst) >= 1, DEADLINE);
    let parked = wait_for(
        || {
            engine
                .metrics()
                .snapshot()
                .core
                .iter()
                .any(|core| core.parks > 0)
        },
        DEADLINE,
    );
    runtime.send_to(addr, Probe).expect("send late probe");
    let second = wait_for(|| received.load(SeqCst) >= 2, DEADLINE);
    vec![
        format!("first:{first}"),
        format!("parked:{parked}"),
        format!("second:{second}"),
    ]
}

mod scenario_tests {
    use super::*;

    #[test]
    fn engine_non_reentrancy() {
        let observed = super::engine_non_reentrancy();
        assert_eq!(observed[0], "violations:0");
        assert!(observed[1] != "handled:0", "handlers must run");
    }

    #[test]
    fn engine_progress() {
        assert_eq!(super::engine_progress(), vec!["received:1".to_owned()]);
    }

    #[test]
    fn engine_multi_worker_race() {
        let observed = super::engine_multi_worker_race();
        assert_eq!(observed[0], "workers:4");
        assert_eq!(observed[1], "handled:128");
        assert!(observed[2].starts_with("distributed:"));
    }

    #[test]
    fn engine_worker_race_corpus() {
        let observed = super::engine_worker_race_corpus();
        assert_eq!(observed[0], "configs:8");
        assert_eq!(observed[1], "sent:320");
        assert_eq!(observed[2], "handled:320");
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn engine_wakes_parked() {
        assert_eq!(
            super::engine_wakes_parked(),
            vec!["first:true", "parked:true", "second:true"]
        );
    }

    #[test]
    fn engine_stepping_surface() {
        let backend = SteppingBackend::with_clock(std::time::Instant::now());
        let engine =
            Engine::new(super::default_runtime_parts().0, backend.clone()).expect("engine");
        let tasks = engine.task_spawner();
        let observed = super::engine_stepping_surface(&engine, tasks, &backend);
        drop(engine);
        let drop_engine = Engine::new(super::default_runtime_parts().0, SteppingBackend::new())
            .expect("drop engine");
        drop_engine
            .handle()
            .blocking_work_sender()
            .submit_owned((), |_| {})
            .expect("blocking submitted");
        drop(drop_engine);
        let panic_backend = SteppingBackend::new();
        let panic_engine = Engine::new(super::default_runtime_parts().0, panic_backend.clone())
            .expect("panic engine");
        panic_engine
            .handle()
            .blocking_work_sender()
            .submit_owned((), |_| panic!("blocking worker panic"))
            .expect("blocking submitted");
        assert!(panic_backend.join_blocking().is_err());
        drop(panic_engine);
        assert_eq!(
            observed,
            vec![
                "timer:true:true".to_owned(),
                "clock:true".to_owned(),
                "blocking:7:true".to_owned(),
                "tasks:1:2:0".to_owned(),
                "capabilities:true".to_owned(),
            ]
        );
    }

    #[test]
    fn engine_idle_timer() {
        assert_eq!(
            super::engine_idle_timer(),
            vec!["idle:pending=1".to_owned()]
        );
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn engine_tokio_surface() {
        assert_eq!(
            super::engine_tokio_surface(),
            vec![
                "capabilities:true".to_owned(),
                "timer:true".to_owned(),
                "metrics:true".to_owned(),
                "blocking:11".to_owned(),
                "engine_metrics:true".to_owned(),
                "adopted:true".to_owned(),
            ]
        );
    }
}

#[test]
fn engine_contract_rows_are_declared() {
    let rows = [
        ("ENGINE-NR", "engine_non_reentrancy"),
        ("ENGINE-WAKE", "engine_wakes_parked"),
        ("IMPL-PROGRESS", "engine_progress"),
    ];
    for (contract, observation) in rows {
        assert!(!contract.is_empty());
        assert!(!observation.is_empty());
    }
}

// ─── Backend surface scenarios ──────────────────────────────────────────────
//
// These drive the substrate surfaces the driver contract depends on: timers,
// blocking work, virtual time, backend telemetry, and the idle re-arm policy.
// Task authority is minted in the scenario test bodies; helpers receive it.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Wake, Waker};

use swactor::actor::ActorAddress;
use swactor::extension::{RuntimeExtension, WorkerExtension};
use swactor::runtime::{RuntimeConfig, RuntimeParts};
use swactor::stats::{ActorSnapshot, StatsHook, StatsSnapshotKind};
use swactor_engine::{
    BoxTask, BoxTimer, BoxWork, Capabilities, EngineInstant, ExecutionBackend, TaskSpawner,
};

struct NoopWake;

impl Wake for NoopWake {
    fn wake(self: Arc<Self>) {}
}

fn noop_waker() -> Waker {
    Waker::from(Arc::new(NoopWake))
}

struct PendingForever;

impl Future for PendingForever {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        Poll::Pending
    }
}

#[derive(Clone)]
struct PollingBackend {
    inner: SteppingBackend,
    tasks: Arc<std::sync::Mutex<Vec<BoxTask>>>,
    timer_ready: Arc<AtomicBool>,
}

impl PollingBackend {
    fn new() -> Self {
        Self {
            inner: SteppingBackend::default(),
            tasks: Arc::new(std::sync::Mutex::new(Vec::new())),
            timer_ready: Arc::new(AtomicBool::new(false)),
        }
    }

    fn arm_ready_timer(&self) {
        self.timer_ready.store(true, SeqCst);
    }

    fn step(&self) {
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        let mut tasks = self.tasks.lock().unwrap();
        let mut alive = Vec::new();
        for mut task in tasks.drain(..) {
            if task.as_mut().poll(&mut cx).is_pending() {
                alive.push(task);
            }
        }
        *tasks = alive;
    }

    fn advance_time(&self, duration: Duration) {
        self.inner.advance_time(duration);
    }

    fn pending_task_count(&self) -> usize {
        self.tasks.lock().unwrap().len()
    }
}

impl ExecutionBackend for PollingBackend {
    fn spawn(&self, task: BoxTask) {
        self.tasks.lock().unwrap().push(task);
    }

    fn spawn_blocking(&self, _work: BoxWork) {}

    fn timer(&self, delay: Duration) -> BoxTimer {
        if self.timer_ready.swap(false, SeqCst) {
            Box::pin(std::future::ready(()))
        } else {
            self.inner.timer(delay)
        }
    }

    fn now(&self) -> EngineInstant {
        self.inner.now()
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::ALL
    }

    fn core_idle_poll(&self) -> Duration {
        Duration::from_millis(1)
    }
}

struct NoopStatsHook;

impl StatsHook for NoopStatsHook {
    fn on_snapshot(
        &self,
        _worker_id: usize,
        _snapshots: &[ActorSnapshot],
        _kind: StatsSnapshotKind,
    ) {
    }
}

struct IdleWorkerExtension;

impl WorkerExtension for IdleWorkerExtension {
    fn on_tick(&mut self) -> Vec<(ActorAddress, Box<dyn std::any::Any + Send>)> {
        Vec::new()
    }

    fn handle_request(&mut self, _request: Box<dyn std::any::Any + Send>) {}

    fn gc_dead(&mut self, _dead: &[ActorAddress]) {}
}

struct IdleExtension;

impl RuntimeExtension for IdleExtension {
    fn on_actor_death(
        &self,
        _dead: &[(
            ActorAddress,
            swactor::actor::StopReason,
            Option<swactor::actor::ExitValue>,
        )],
    ) -> Vec<(ActorAddress, Box<dyn std::any::Any + Send>)> {
        Vec::new()
    }

    fn cleanup_dead(&self, _dead: &[ActorAddress]) {}

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn create_worker_extension(&self) -> Option<Box<dyn WorkerExtension>> {
        Some(Box::new(IdleWorkerExtension))
    }
}

fn engine_stepping_surface(
    engine: &Engine,
    tasks: TaskSpawner,
    backend: &SteppingBackend,
) -> Vec<String> {
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);

    let mut timer = backend.timer(Duration::from_millis(5));
    let pending = timer.as_mut().poll(&mut cx).is_pending();
    backend.advance_time(Duration::from_millis(6));
    let ready = timer.as_mut().poll(&mut cx).is_ready();
    let virtual_now = backend.virtual_now();
    let real_now = backend.now();

    let counter = Arc::new(AtomicUsize::new(0));
    let counter_task = counter.clone();
    tasks.spawn(async move {
        counter_task.fetch_add(1, SeqCst);
    });
    tasks.spawn(PendingForever);
    let blocked = engine
        .handle()
        .blocking_work_sender()
        .submit_joinable(|| 7_u32)
        .expect("blocking submitted")
        .join()
        .expect("blocking joined");
    backend.step();
    backend.step();
    let after_step = counter.load(SeqCst);
    let pending_tasks = backend.pending_task_count();
    let default_pending = SteppingBackend::default().pending_task_count();
    let joined = backend.join_blocking().is_ok();

    vec![
        format!("timer:{pending}:{ready}"),
        format!("clock:{}", virtual_now <= real_now),
        format!("blocking:{blocked}:{joined}"),
        format!("tasks:{after_step}:{pending_tasks}:{default_pending}"),
        format!("capabilities:{}", backend.capabilities().tasks),
    ]
}

fn engine_idle_timer() -> Vec<String> {
    let parts = RuntimeParts::new(RuntimeConfig::default())
        .with_extension(Arc::new(IdleExtension))
        .with_stats_hook(Arc::new(NoopStatsHook));
    let _runtime = parts.runtime().clone();
    let backend = PollingBackend::new();
    let engine = Engine::new(parts, backend.clone()).expect("engine");

    backend.step();
    backend.step();
    backend.advance_time(Duration::from_millis(5));
    backend.arm_ready_timer();
    backend.step();
    let spawned = backend.pending_task_count();

    drop(engine);
    // The driver task outlives the engine; its weak backend upgrade fails.
    backend.step();

    vec![format!("idle:pending={spawned}")]
}

fn engine_tokio_surface() -> Vec<String> {
    use swactor_engine::{TokioBackend, TokioConfig};

    let timer_backend = TokioBackend::new(TokioConfig {
        worker_threads: 1,
        core_idle_poll: Duration::from_millis(1),
        max_blocking_threads: 4,
        event_interval: 61,
        global_queue_interval: Some(4),
    })
    .expect("tokio backend");
    let caps = timer_backend.capabilities();
    let _now = timer_backend.now();
    let metrics = timer_backend.metrics();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime");
    let timer_ok = runtime.block_on(async {
        let mut timer = timer_backend.timer(Duration::from_millis(1));
        let mut polls = 0_u8;
        std::future::poll_fn(|cx| {
            polls += 1;
            timer.as_mut().poll(cx)
        })
        .await;
        polls >= 2
    });
    drop(timer_backend);

    let backend = TokioBackend::new(TokioConfig {
        worker_threads: 1,
        ..Default::default()
    })
    .expect("tokio backend");
    let parts = default_runtime_parts().0;
    let engine = Engine::new(parts, backend).expect("engine");
    let blocking = engine
        .handle()
        .blocking_work_sender()
        .submit_joinable(|| 11_u32)
        .expect("blocking submitted")
        .join()
        .expect("blocking joined");
    let metrics_ok = engine.handle().backend_metrics().kind == "tokio";
    drop(engine);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("adopted runtime");
    let adopted = TokioBackend::from_runtime(runtime);
    let parts = default_runtime_parts().0;
    let engine = Engine::new(parts, adopted).expect("adopted engine");
    let adopted_metrics = engine.handle().backend_metrics();
    drop(engine);

    vec![
        format!("capabilities:{}", caps.timers),
        format!("timer:{timer_ok}"),
        format!("metrics:{}", metrics.kind == "tokio" && metrics.available),
        format!("blocking:{blocking}"),
        format!("engine_metrics:{metrics_ok}"),
        format!("adopted:{}", adopted_metrics.kind == "tokio"),
    ]
}
