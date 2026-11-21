use std::future::pending;
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use swactor::config::RuntimeConfig;
use swactor::runtime::RuntimeParts;
use swactor_engine::{
    BoxTask, BoxWork, Capabilities, Engine, EngineInstant, EngineMetrics, ExecutionBackend,
    SteppingBackend, TaskKind,
};

fn engine_with_metrics(metrics: Arc<EngineMetrics>) -> (Engine, SteppingBackend) {
    let backend = SteppingBackend::new();
    let engine = Engine::new_with_metrics(
        RuntimeParts::new(RuntimeConfig::default()),
        backend.clone(),
        Some(metrics),
    )
    .expect("stepping engine");
    (engine, backend)
}

fn drive_until(backend: &SteppingBackend, mut done: impl FnMut() -> bool) {
    for _ in 0..16 {
        backend.step();
        if done() {
            return;
        }
    }
    panic!("task did not complete");
}

#[test]
fn task_aggregates_count_spawns_completions_and_labels() {
    let metrics = Arc::new(EngineMetrics::new(1));
    let (engine, backend) = engine_with_metrics(Arc::clone(&metrics));
    let tasks = engine.task_spawner().with_label(TaskKind::Telemetry);
    let (done, completed) = channel();

    tasks.spawn(async move {
        let _ = done.send(());
    });
    drive_until(&backend, || completed.try_recv().is_ok());

    let snapshot = metrics.snapshot();
    let telemetry = snapshot
        .tasks
        .iter()
        .find(|task| task.kind == TaskKind::Telemetry)
        .expect("telemetry task aggregate");
    assert_eq!(telemetry.spawned, 1);
    assert_eq!(telemetry.completed, 1);
    assert_eq!(telemetry.active, 0);

    let other = snapshot
        .tasks
        .iter()
        .find(|task| task.kind == TaskKind::Other)
        .expect("other task aggregate");
    assert_eq!(other.spawned, 0);
}

#[test]
fn timer_aggregates_count_armed_and_fired_timers() {
    let metrics = Arc::new(EngineMetrics::new(1));
    let (engine, backend) = engine_with_metrics(Arc::clone(&metrics));
    let handle = engine.handle();
    let tasks = engine.task_spawner();
    let (done, completed) = channel();

    tasks.spawn(async move {
        handle.timer(Duration::from_millis(10)).await;
        let _ = done.send(());
    });

    backend.step();
    backend.advance_time(Duration::from_millis(10));
    drive_until(&backend, || completed.try_recv().is_ok());

    let snapshot = metrics.snapshot();
    assert!(snapshot.timer.armed >= 1);
    assert!(snapshot.timer.fired >= 1);
}

#[test]
fn blocking_aggregates_count_submission_and_completion() {
    let metrics = Arc::new(EngineMetrics::new(1));
    let (engine, backend) = engine_with_metrics(Arc::clone(&metrics));
    let blocking = engine.handle().blocking_work_sender();
    let (done, completed) = channel();

    assert!(
        blocking
            .submit(Box::new(move || {
                let _ = done.send(());
            }))
            .is_ok()
    );
    backend.join_blocking().expect("join blocking work");
    assert!(completed.try_recv().is_ok());

    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.blocking.submitted, 1);
    assert_eq!(snapshot.blocking.started, 1);
    assert_eq!(snapshot.blocking.completed, 1);
    assert_eq!(snapshot.blocking.active, 0);
}

#[test]
fn core_driver_aggregates_count_polls() {
    let metrics = Arc::new(EngineMetrics::new(1));
    let (_engine, backend) = engine_with_metrics(Arc::clone(&metrics));

    backend.step();
    backend.step();

    let snapshot = metrics.snapshot();
    let core = snapshot.core.first().expect("core aggregate");
    assert!(core.polls >= 2);
    assert_eq!(core.polls, core.busy_polls + core.idle_polls);
}

#[test]
fn engine_without_metrics_still_runs_tasks() {
    let backend = SteppingBackend::new();
    let engine = Engine::new(RuntimeParts::new(RuntimeConfig::default()), backend.clone())
        .expect("stepping engine");
    let tasks = engine.task_spawner();
    let (done, completed) = channel();

    tasks.spawn(async move {
        let _ = done.send(());
    });
    drive_until(&backend, || completed.try_recv().is_ok());
}

// ── Controlled backend ──────────────────────────────────────────────────────
//
// Tasks and blocking work are queued until the test drains them. This makes
// cancellation (dropping a queued task) and discard (dropping queued blocking
// work) deterministic instead of racing a worker thread.

struct NoopWake;

impl Wake for NoopWake {
    fn wake(self: Arc<Self>) {}
}

struct ControlledInner {
    tasks: Mutex<Vec<BoxTask>>,
    blocking: Mutex<Vec<BoxWork>>,
}

#[derive(Clone)]
struct ControlledBackend {
    inner: Arc<ControlledInner>,
}

impl ControlledBackend {
    fn new() -> Self {
        Self {
            inner: Arc::new(ControlledInner {
                tasks: Mutex::new(Vec::new()),
                blocking: Mutex::new(Vec::new()),
            }),
        }
    }

    fn step_all(&self) {
        let waker = Waker::from(Arc::new(NoopWake));
        let mut cx = Context::from_waker(&waker);
        let mut tasks: Vec<BoxTask> = lock(&self.inner.tasks).drain(..).collect();
        let mut alive = Vec::with_capacity(tasks.len());
        for mut task in tasks.drain(..) {
            if task.as_mut().poll(&mut cx).is_pending() {
                alive.push(task);
            }
        }
        lock(&self.inner.tasks).extend(alive);
    }

    /// Drop the most recently queued pending task, simulating cancellation.
    fn drop_last_pending_task(&self) -> bool {
        lock(&self.inner.tasks).pop().is_some()
    }

    /// Run every queued blocking closure inline, reporting the first panic.
    ///
    /// The engine's terminal accounting runs in the closure's unwind path, so
    /// catching the panic here still observes the panicked outcome.
    fn run_all_blocking(&self) -> std::thread::Result<()> {
        let work: Vec<BoxWork> = lock(&self.inner.blocking).drain(..).collect();
        let mut failure = None;
        for work in work {
            if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work))
                && failure.is_none()
            {
                failure = Some(payload);
            }
        }
        match failure {
            Some(payload) => Err(payload),
            None => Ok(()),
        }
    }

    /// Drop every queued blocking closure without running it.
    fn drop_queued_blocking(&self) {
        lock(&self.inner.blocking).clear();
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl ExecutionBackend for ControlledBackend {
    fn spawn(&self, task: BoxTask) {
        lock(&self.inner.tasks).push(task);
    }

    fn spawn_blocking(&self, work: BoxWork) {
        lock(&self.inner.blocking).push(work);
    }

    fn timer(&self, _delay: Duration) -> swactor_engine::BoxTimer {
        Box::pin(pending())
    }

    fn now(&self) -> EngineInstant {
        EngineInstant::now()
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            tasks: true,
            timers: false,
            blocking: true,
            io: false,
        }
    }
}

fn controlled_engine(metrics: &Arc<EngineMetrics>) -> (Engine, ControlledBackend) {
    let backend = ControlledBackend::new();
    let engine = Engine::new_with_metrics(
        RuntimeParts::new(RuntimeConfig::default()),
        backend.clone(),
        Some(Arc::clone(metrics)),
    )
    .expect("controlled engine");
    (engine, backend)
}

#[test]
fn task_aggregates_reconcile_completed_cancelled_and_active() {
    let metrics = Arc::new(EngineMetrics::new(1));
    let (engine, backend) = controlled_engine(&metrics);
    let tasks = engine.task_spawner();
    let (done, completed) = channel();

    tasks.spawn_labeled(TaskKind::Client, async move {
        let _ = done.send(());
    });
    tasks.spawn_labeled(TaskKind::Telemetry, async {
        pending::<()>().await;
    });
    tasks.spawn_labeled(TaskKind::Other, async {
        pending::<()>().await;
    });

    backend.step_all();
    assert!(completed.try_recv().is_ok());
    // Drop the newest pending user task, cancelling it before completion.
    assert!(backend.drop_last_pending_task());

    let snapshot = metrics.snapshot();
    let client = snapshot
        .tasks
        .iter()
        .find(|task| task.kind == TaskKind::Client)
        .expect("client aggregate");
    assert_eq!(
        (
            client.spawned,
            client.completed,
            client.cancelled,
            client.active
        ),
        (1, 1, 0, 0)
    );

    let telemetry = snapshot
        .tasks
        .iter()
        .find(|task| task.kind == TaskKind::Telemetry)
        .expect("telemetry aggregate");
    assert_eq!(
        (
            telemetry.spawned,
            telemetry.completed,
            telemetry.cancelled,
            telemetry.active,
        ),
        (1, 0, 0, 1)
    );

    let other = snapshot
        .tasks
        .iter()
        .find(|task| task.kind == TaskKind::Other)
        .expect("other aggregate");
    assert_eq!(
        (
            other.spawned,
            other.completed,
            other.cancelled,
            other.active
        ),
        (1, 0, 1, 0)
    );

    drop(engine);
    drop(backend);

    let snapshot = metrics.snapshot();
    let telemetry = snapshot
        .tasks
        .iter()
        .find(|task| task.kind == TaskKind::Telemetry)
        .expect("telemetry aggregate");
    assert_eq!(
        (
            telemetry.spawned,
            telemetry.completed,
            telemetry.cancelled,
            telemetry.active,
        ),
        (1, 0, 1, 0)
    );
    assert_eq!(
        snapshot.tasks.iter().map(|task| task.active).sum::<u64>(),
        0
    );
}

#[test]
fn blocking_aggregates_count_normal_completion() {
    let metrics = Arc::new(EngineMetrics::new(1));
    let (engine, backend) = controlled_engine(&metrics);
    let blocking = engine.handle().blocking_work_sender();
    let (done, completed) = channel();

    assert!(
        blocking
            .submit(Box::new(move || {
                let _ = done.send(());
            }))
            .is_ok()
    );

    let queued = metrics.snapshot().blocking;
    assert_eq!((queued.submitted, queued.started, queued.active), (1, 0, 0));

    backend.run_all_blocking().expect("run blocking work");
    assert!(completed.try_recv().is_ok());

    let snapshot = metrics.snapshot().blocking;
    assert_eq!(
        (
            snapshot.submitted,
            snapshot.started,
            snapshot.completed,
            snapshot.panicked,
            snapshot.discarded,
            snapshot.active,
        ),
        (1, 1, 1, 0, 0, 0)
    );
}

#[test]
fn blocking_aggregates_count_panicked_work() {
    let metrics = Arc::new(EngineMetrics::new(1));
    let (engine, backend) = controlled_engine(&metrics);
    let blocking = engine.handle().blocking_work_sender();

    assert!(
        blocking
            .submit(Box::new(|| panic!("intentional blocking panic")))
            .is_ok()
    );
    assert!(backend.run_all_blocking().is_err());

    let snapshot = metrics.snapshot().blocking;
    assert_eq!(
        (
            snapshot.submitted,
            snapshot.started,
            snapshot.completed,
            snapshot.panicked,
            snapshot.discarded,
            snapshot.active,
        ),
        (1, 1, 0, 1, 0, 0)
    );
}

#[test]
fn blocking_aggregates_count_work_discarded_before_start() {
    let metrics = Arc::new(EngineMetrics::new(1));
    let (engine, backend) = controlled_engine(&metrics);
    let blocking = engine.handle().blocking_work_sender();

    assert!(blocking.submit(Box::new(|| {})).is_ok());
    backend.drop_queued_blocking();

    let snapshot = metrics.snapshot().blocking;
    assert_eq!(
        (
            snapshot.submitted,
            snapshot.started,
            snapshot.completed,
            snapshot.panicked,
            snapshot.discarded,
            snapshot.active,
        ),
        (1, 0, 0, 0, 1, 0)
    );
}

#[test]
fn joinable_blocking_panic_has_one_terminal_outcome() {
    let metrics = Arc::new(EngineMetrics::new(1));
    let (engine, backend) = controlled_engine(&metrics);
    let blocking = engine.handle().blocking_work_sender();

    let handle = blocking
        .submit_joinable(|| panic!("intentional joinable panic"))
        .expect("submit joinable work");
    backend
        .run_all_blocking()
        .expect("catch_unwind covers the panic");
    assert!(handle.join().is_err());

    let snapshot = metrics.snapshot().blocking;
    assert_eq!(
        (
            snapshot.submitted,
            snapshot.started,
            snapshot.completed,
            snapshot.panicked,
            snapshot.discarded,
            snapshot.active,
        ),
        (1, 1, 0, 1, 0, 0)
    );
}

#[test]
fn timer_aggregates_count_fired_timer() {
    let metrics = Arc::new(EngineMetrics::new(1));
    let (engine, backend) = engine_with_metrics(Arc::clone(&metrics));
    let handle = engine.handle();
    let tasks = engine.task_spawner();
    let (done, completed) = channel();

    tasks.spawn(async move {
        handle.timer(Duration::from_millis(10)).await;
        let _ = done.send(());
    });

    backend.step();
    backend.advance_time(Duration::from_millis(10));
    drive_until(&backend, || completed.try_recv().is_ok());

    let timer = metrics.snapshot().timer;
    assert_eq!((timer.armed, timer.fired, timer.cancelled), (1, 1, 0));
}

#[test]
fn timer_aggregates_count_armed_timer_dropped_before_firing() {
    let metrics = Arc::new(EngineMetrics::new(1));
    let (engine, backend) = engine_with_metrics(Arc::clone(&metrics));
    let handle = engine.handle();
    let tasks = engine.task_spawner();

    tasks.spawn(async move {
        handle.timer(Duration::from_secs(3600)).await;
    });

    // First poll arms the timer; then dropping the backend drops the task (and
    // its live timer) before the deadline.
    backend.step();
    drop(engine);
    drop(backend);

    let timer = metrics.snapshot().timer;
    assert_eq!((timer.armed, timer.fired, timer.cancelled), (1, 0, 1));
}

#[test]
fn interval_aggregates_count_each_arm_and_drop() {
    let metrics = Arc::new(EngineMetrics::new(1));
    let (engine, backend) = engine_with_metrics(Arc::clone(&metrics));
    let handle = engine.handle();
    let tasks = engine.task_spawner();

    tasks.spawn(async move {
        let mut interval = handle.interval(Duration::from_millis(5));
        for _ in 0..3 {
            (&mut interval).await;
        }
    });

    backend.step();
    for _ in 0..3 {
        backend.advance_time(Duration::from_millis(5));
        backend.step();
    }

    let timer = metrics.snapshot().timer;
    assert_eq!((timer.armed, timer.fired, timer.cancelled), (4, 3, 1));
}
