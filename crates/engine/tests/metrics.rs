use std::future::pending;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use swactor::config::RuntimeConfig;
use swactor::runtime::RuntimeParts;
use swactor::stats::MetricsLevel;
use swactor_engine::{
    BoxTask, BoxWork, Capabilities, Engine, EngineInstant, EngineMetrics, ExecutionBackend,
    SteppingBackend, TaskKind,
};

fn stepping_engine() -> (Engine, SteppingBackend, Arc<EngineMetrics>) {
    let backend = SteppingBackend::new();
    let engine = Engine::new(RuntimeParts::new(RuntimeConfig::default()), backend.clone())
        .expect("stepping engine");
    let metrics = Arc::clone(engine.metrics());
    (engine, backend, metrics)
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
    let (engine, backend, metrics) = stepping_engine();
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
fn blocking_aggregates_count_submission_and_completion() {
    let (engine, backend, metrics) = stepping_engine();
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
    let (_engine, backend, metrics) = stepping_engine();

    backend.step();
    backend.step();

    let snapshot = metrics.snapshot();
    let core = snapshot.core.first().expect("core aggregate");
    assert!(core.polls >= 2);
    assert_eq!(core.polls, core.busy_polls + core.idle_polls);
}

#[test]
fn engine_with_metrics_off_still_runs_tasks() {
    let backend = SteppingBackend::new();
    let engine = Engine::new(RuntimeParts::new(RuntimeConfig::default()), backend.clone())
        .expect("stepping engine");
    engine.metrics_control().set_level(MetricsLevel::Off);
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
    now_calls: AtomicU64,
}

#[derive(Clone)]
struct ControlledBackend {
    inner: Arc<ControlledInner>,
    idle_poll: Duration,
    panic_on_second_timer: Option<Arc<AtomicBool>>,
}

impl ControlledBackend {
    fn new() -> Self {
        Self {
            idle_poll: Duration::ZERO,
            panic_on_second_timer: None,
            inner: Arc::new(ControlledInner {
                tasks: Mutex::new(Vec::new()),
                blocking: Mutex::new(Vec::new()),
                now_calls: AtomicU64::new(0),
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
        if let Some(armed) = &self.panic_on_second_timer {
            assert!(
                !armed.swap(true, Ordering::Relaxed),
                "intentional rearm panic"
            );
            Box::pin(std::future::ready(()))
        } else {
            Box::pin(pending())
        }
    }

    fn now(&self) -> EngineInstant {
        self.inner.now_calls.fetch_add(1, Ordering::Relaxed);
        EngineInstant::now()
    }

    fn core_idle_poll(&self) -> Duration {
        self.idle_poll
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

fn controlled_engine() -> (Engine, ControlledBackend, Arc<EngineMetrics>) {
    let backend = ControlledBackend::new();
    let engine = Engine::new(RuntimeParts::new(RuntimeConfig::default()), backend.clone())
        .expect("controlled engine");
    let metrics = Arc::clone(engine.metrics());
    (engine, backend, metrics)
}

#[test]
fn task_aggregates_reconcile_completed_cancelled_and_active() {
    let (engine, backend, metrics) = controlled_engine();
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
    let (engine, backend, metrics) = controlled_engine();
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
    let (engine, backend, metrics) = controlled_engine();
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
    let (engine, backend, metrics) = controlled_engine();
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
    let (engine, backend, metrics) = controlled_engine();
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
    let (engine, backend, metrics) = stepping_engine();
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
    let (engine, backend, metrics) = stepping_engine();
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
    let (engine, backend, metrics) = stepping_engine();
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

#[test]
fn interval_does_not_cancel_a_fired_arm_if_rearming_panics() {
    let mut backend = ControlledBackend::new();
    backend.panic_on_second_timer = Some(Arc::new(AtomicBool::new(false)));
    let engine = Engine::new(RuntimeParts::new(RuntimeConfig::default()), backend.clone()).unwrap();
    engine
        .task_spawner()
        .spawn(engine.handle().interval(Duration::from_secs(1)));

    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| backend.step_all())).is_err());
    let timer = engine.metrics().snapshot().timer;
    assert_eq!((timer.armed, timer.fired, timer.cancelled), (1, 1, 0));
}

#[test]
fn default_basic_records_counters_without_metrics_clock_reads() {
    let (engine, backend, metrics) = controlled_engine();
    assert_eq!(engine.metrics_control().level(), MetricsLevel::Basic);
    let handle = engine.handle();
    let timer = handle.timer(Duration::from_secs(1));
    let mut interval = handle.interval(Duration::from_secs(1));
    engine.task_spawner().spawn(timer);
    engine.task_spawner().spawn(async move {
        (&mut interval).await;
    });
    backend.step_all();
    let snapshot = metrics.snapshot();
    assert!(!snapshot.timing_available);
    assert_eq!(snapshot.timer.armed, 2);
    assert!(
        snapshot
            .tasks
            .iter()
            .all(|task| task.run_histogram.count == 0)
    );
    assert_eq!(backend.inner.now_calls.load(Ordering::Relaxed), 0);
}

#[test]
fn runtime_and_engine_share_control_and_off_lifecycle_is_not_subtraction() {
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let control = parts.runtime().metrics_control();
    control.set_level(MetricsLevel::Off);
    let backend = ControlledBackend::new();
    let engine = Engine::new(parts, backend.clone()).expect("engine");
    assert!(Arc::ptr_eq(&control, engine.metrics_control()));
    engine.task_spawner().spawn(async {});
    let off = engine.metrics().snapshot();
    let task = off
        .tasks
        .iter()
        .find(|task| task.kind == TaskKind::Other)
        .unwrap();
    assert_eq!((task.spawned, task.active, task.peak_active), (0, 0, 0));
    control.set_level(MetricsLevel::Basic);
    let enabled = engine.metrics().snapshot();
    let task = enabled
        .tasks
        .iter()
        .find(|task| task.kind == TaskKind::Other)
        .unwrap();
    assert_eq!((task.spawned, task.active, task.peak_active), (0, 1, 1));
    backend.step_all();
    let completed = engine.metrics().snapshot();
    let task = completed
        .tasks
        .iter()
        .find(|task| task.kind == TaskKind::Other)
        .unwrap();
    assert_eq!(
        (task.spawned, task.completed, task.active, task.polls),
        (0, 1, 0, 1)
    );
    assert_eq!(backend.inner.now_calls.load(Ordering::Relaxed), 0);
    assert!(completed.capture_start_ns <= completed.capture_end_ns);
    assert_eq!(completed.generation, completed.generation_end);
}

#[test]
fn detailed_task_distributions_measure_each_boundary() {
    let (engine, backend, metrics) = stepping_engine();
    engine.metrics_control().set_level(MetricsLevel::Detailed);
    let clock = backend.clone();
    let mut polls = 0;
    engine.task_spawner().spawn(std::future::poll_fn(move |_| {
        polls += 1;
        clock.advance_time(Duration::from_nanos(if polls == 1 { 2 } else { 4 }));
        if polls == 1 {
            std::task::Poll::Pending
        } else {
            std::task::Poll::Ready(())
        }
    }));
    backend.advance_time(Duration::from_nanos(8));
    backend.step();
    backend.advance_time(Duration::from_nanos(16));
    backend.step();
    let snapshot = metrics.snapshot();
    assert!(snapshot.timing_available);
    let task = snapshot
        .tasks
        .iter()
        .find(|task| task.kind == TaskKind::Other)
        .unwrap();
    assert_eq!((task.polls, task.peak_active, task.active), (2, 1, 0));
    assert_eq!(
        (task.wait_ns, task.run_ns, task.pending_ns, task.lifetime_ns),
        (8, 6, 16, 30)
    );
    assert_eq!(task.wait_histogram.buckets[3], 1);
    assert_eq!(task.run_histogram.buckets[1], 1);
    assert_eq!(task.run_histogram.buckets[2], 1);
    assert_eq!(task.pending_histogram.buckets[4], 1);
    assert_eq!(task.lifetime_histogram.buckets[5], 1);
    for histogram in [
        task.wait_histogram,
        task.run_histogram,
        task.pending_histogram,
        task.lifetime_histogram,
    ] {
        assert_eq!(histogram.count, histogram.buckets.iter().sum());
    }
}

#[test]
fn detailed_transitions_discard_crossing_samples_but_resume_old_tasks() {
    let (engine, backend, metrics) = stepping_engine();
    let control = Arc::clone(engine.metrics_control());
    control.set_level(MetricsLevel::Detailed);
    let mut polls = 0;
    engine.task_spawner().spawn(std::future::poll_fn(move |_| {
        polls += 1;
        if polls < 3 {
            std::task::Poll::Pending
        } else {
            std::task::Poll::Ready(())
        }
    }));
    backend.step();
    control.set_level(MetricsLevel::Basic);
    assert!(!metrics.snapshot().timing_available);
    control.set_level(MetricsLevel::Detailed);
    backend.advance_time(Duration::from_nanos(8));
    backend.step();
    backend.advance_time(Duration::from_nanos(4));
    backend.step();
    let snapshot = metrics.snapshot();
    let task = snapshot
        .tasks
        .iter()
        .find(|task| task.kind == TaskKind::Other)
        .unwrap();
    assert_eq!(task.run_histogram.count, 3);
    assert_eq!((task.pending_histogram.count, task.pending_ns), (1, 4));
    assert_eq!(task.lifetime_histogram.count, 0);
    assert_eq!(task.completed, 1);
}

#[test]
fn a_transition_inside_poll_discards_run_and_completion_lifetime() {
    let (engine, backend, metrics) = stepping_engine();
    let control = Arc::clone(engine.metrics_control());
    control.set_level(MetricsLevel::Detailed);
    engine.task_spawner().spawn(async move {
        control.set_level(MetricsLevel::Basic);
        control.set_level(MetricsLevel::Detailed);
    });
    backend.step();
    let snapshot = metrics.snapshot();
    let task = snapshot
        .tasks
        .iter()
        .find(|task| task.kind == TaskKind::Other)
        .unwrap();
    assert_eq!(task.completed, 1);
    assert_eq!(task.wait_histogram.count, 1);
    assert_eq!(task.run_histogram.count, 0);
    assert_eq!(task.lifetime_histogram.count, 0);
}

#[test]
fn cancelled_and_panicked_tasks_keep_completed_poll_samples() {
    let (engine, backend, metrics) = controlled_engine();
    engine.metrics_control().set_level(MetricsLevel::Detailed);
    engine.task_spawner().spawn(pending());
    backend.step_all();
    assert!(backend.drop_last_pending_task());
    engine.task_spawner().spawn(async {
        panic!("intentional task panic");
    });
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| backend.step_all())).is_err());
    let snapshot = metrics.snapshot();
    let task = snapshot
        .tasks
        .iter()
        .find(|task| task.kind == TaskKind::Other)
        .unwrap();
    assert_eq!((task.completed, task.cancelled, task.active), (0, 2, 0));
    assert_eq!(task.run_histogram.count, 2);
    assert_eq!(task.lifetime_histogram.count, 0);
}

#[test]
fn timer_lateness_requires_one_detailed_generation() {
    let (engine, backend, metrics) = stepping_engine();
    let control = Arc::clone(engine.metrics_control());
    control.set_level(MetricsLevel::Detailed);
    engine
        .task_spawner()
        .spawn(engine.handle().timer(Duration::from_nanos(8)));
    backend.step();
    backend.advance_time(Duration::from_nanos(12));
    backend.step();
    assert_eq!(metrics.snapshot().timer.late_ns, 4);
    assert_eq!(metrics.snapshot().timer.lateness_histogram.count, 1);
    engine
        .task_spawner()
        .spawn(engine.handle().timer(Duration::from_nanos(8)));
    backend.step();
    control.set_level(MetricsLevel::Off);
    control.set_level(MetricsLevel::Detailed);
    backend.advance_time(Duration::from_nanos(16));
    backend.step();
    let timer = metrics.snapshot().timer;
    assert_eq!(timer.fired, 2);
    assert_eq!(timer.lateness_histogram.count, 1);
}

#[test]
fn blocking_samples_follow_event_level_and_generation() {
    let (engine, backend, metrics) = controlled_engine();
    let control = Arc::clone(engine.metrics_control());
    control.set_level(MetricsLevel::Off);
    assert!(
        engine
            .handle()
            .blocking_work_sender()
            .submit(Box::new(|| {}))
            .is_ok()
    );
    control.set_level(MetricsLevel::Detailed);
    backend.run_all_blocking().unwrap();
    let first = metrics.snapshot().blocking;
    assert_eq!(
        (
            first.submitted,
            first.started,
            first.completed,
            first.active
        ),
        (0, 1, 1, 0)
    );
    assert_eq!(first.queue_histogram.count, 0);
    assert_eq!(first.run_histogram.count, 1);
    let transition = Arc::clone(&control);
    assert!(
        engine
            .handle()
            .blocking_work_sender()
            .submit(Box::new(move || {
                transition.set_level(MetricsLevel::Basic);
                transition.set_level(MetricsLevel::Detailed);
            }))
            .is_ok()
    );
    backend.run_all_blocking().unwrap();
    let second = metrics.snapshot().blocking;
    assert_eq!(second.queue_histogram.count, 1);
    assert_eq!(second.run_histogram.count, 1);
    assert_eq!(second.completed, 2);
}

#[test]
fn diagnostics_exclude_tasks_timers_and_threads_but_keep_ownership() {
    let (engine, backend, metrics) = controlled_engine();
    engine.metrics_control().set_level(MetricsLevel::Detailed);
    let handle = engine.handle().diagnostic();
    let tasks = engine.task_spawner().diagnostic();
    tasks.spawn(handle.timer(Duration::from_secs(1)));
    tasks.spawn(handle.interval(Duration::from_secs(1)));
    backend.step_all();
    assert_eq!(handle.ownership_snapshot().tasks, 2);
    let joined = handle.blocking_work_sender().submit_joinable(|| 7).unwrap();
    backend.run_all_blocking().unwrap();
    assert_eq!(joined.join().unwrap(), 7);
    let thread = engine
        .handle()
        .blocking_work_sender()
        .diagnostic()
        .spawn_owned_thread("diagnostic-test", || 9)
        .unwrap();
    assert_eq!(thread.join().unwrap(), 9);
    let snapshot = metrics.snapshot();
    assert!(
        snapshot
            .tasks
            .iter()
            .all(|task| task.spawned == 0 && task.active == 0 && task.polls == 0)
    );
    assert_eq!(snapshot.timer, Default::default());
    assert_eq!(snapshot.blocking, Default::default());
    assert!(backend.drop_last_pending_task());
    assert!(backend.drop_last_pending_task());
    assert_eq!(handle.ownership_snapshot().tasks, 0);
}

#[test]
fn core_parks_and_timing_follow_the_shared_level_per_configured_worker() {
    let mut backend = ControlledBackend::new();
    backend.idle_poll = Duration::from_nanos(1);
    let engine = Engine::new(
        RuntimeParts::new(RuntimeConfig {
            worker_count: 3,
            ..RuntimeConfig::default()
        }),
        backend.clone(),
    )
    .unwrap();
    let control = engine.metrics_control();
    backend.step_all();
    let basic = engine.metrics().snapshot();
    assert_eq!(basic.core.len(), 3);
    for (index, core) in basic.core.iter().enumerate() {
        assert_eq!(core.worker, index);
        assert_eq!(
            (core.polls, core.idle_polls, core.busy_polls, core.parks),
            (1, 1, 0, 1)
        );
        assert_eq!(core.park_histogram.count, 0);
    }
    control.set_level(MetricsLevel::Off);
    backend.step_all();
    assert_eq!(engine.metrics().snapshot().core, basic.core);
    control.set_level(MetricsLevel::Detailed);
    backend.step_all();
    let detailed = engine.metrics().snapshot();
    assert!(
        detailed
            .core
            .iter()
            .all(|core| core.park_histogram.count == 0)
    );
    backend.step_all();
    assert!(
        engine
            .metrics()
            .snapshot()
            .core
            .iter()
            .all(|core| core.park_histogram.count == 1)
    );
    control.set_level(MetricsLevel::Basic);
    control.set_level(MetricsLevel::Detailed);
    backend.step_all();
    assert!(
        engine
            .metrics()
            .snapshot()
            .core
            .iter()
            .all(|core| core.park_histogram.count == 1)
    );
    assert!(!engine.handle().backend_metrics().available);
}

#[test]
fn off_freezes_all_events_and_cancellation_updates_when_reenabled() {
    let (engine, backend, metrics) = controlled_engine();
    let control = engine.metrics_control();
    control.set_level(MetricsLevel::Off);
    engine
        .task_spawner()
        .spawn(engine.handle().timer(Duration::from_secs(1)));
    assert!(
        engine
            .handle()
            .blocking_work_sender()
            .submit(Box::new(|| {}))
            .is_ok()
    );
    backend.step_all();
    backend.run_all_blocking().unwrap();
    let off = metrics.snapshot();
    assert!(
        off.tasks
            .iter()
            .all(|task| task.spawned == 0 && task.polls == 0 && task.active == 0)
    );
    assert_eq!(off.blocking, Default::default());
    assert_eq!(off.timer, Default::default());
    assert_eq!(off.core[0].polls, 0);
    control.set_level(MetricsLevel::Basic);
    assert!(backend.drop_last_pending_task());
    let basic = metrics.snapshot();
    let task = basic
        .tasks
        .iter()
        .find(|task| task.kind == TaskKind::Other)
        .unwrap();
    assert_eq!((task.spawned, task.cancelled, task.active), (0, 1, 0));
    assert_eq!((basic.timer.armed, basic.timer.cancelled), (0, 1));
}
