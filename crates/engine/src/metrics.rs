//! Opt-in aggregate engine metrics.
//!
//! These counters are deliberately coarse: they are meant to show the
//! big-picture cost and latency of engine tasks, blocking work, timers, and the
//! core-driving loop. No per-poll event stream is produced here.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use crate::backend::{BoxTimer, BoxWork, ExecutionBackend};
use crate::time::EngineInstant;

const TASK_KIND_COUNT: usize = 7;

/// Coarse category for engine-scheduled work.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TaskKind {
    Node,
    Client,
    ShellSession,
    Telemetry,
    Dashboard,
    Transport,
    Other,
}

impl TaskKind {
    pub const ALL: [Self; TASK_KIND_COUNT] = [
        Self::Node,
        Self::Client,
        Self::ShellSession,
        Self::Telemetry,
        Self::Dashboard,
        Self::Transport,
        Self::Other,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Client => "client",
            Self::ShellSession => "shell-session",
            Self::Telemetry => "telemetry",
            Self::Dashboard => "dashboard",
            Self::Transport => "transport",
            Self::Other => "other",
        }
    }

    fn index(self) -> usize {
        match self {
            Self::Node => 0,
            Self::Client => 1,
            Self::ShellSession => 2,
            Self::Telemetry => 3,
            Self::Dashboard => 4,
            Self::Transport => 5,
            Self::Other => 6,
        }
    }
}

#[derive(Default)]
struct TaskKindMetrics {
    spawned: AtomicU64,
    completed: AtomicU64,
    cancelled: AtomicU64,
    active: AtomicU64,
    wait_ns: AtomicU64,
    run_ns: AtomicU64,
    pending_ns: AtomicU64,
}

#[derive(Default)]
struct BlockingMetrics {
    submitted: AtomicU64,
    started: AtomicU64,
    completed: AtomicU64,
    panicked: AtomicU64,
    discarded: AtomicU64,
    active: AtomicU64,
    queue_ns: AtomicU64,
    run_ns: AtomicU64,
}

#[derive(Default)]
struct TimerMetrics {
    armed: AtomicU64,
    fired: AtomicU64,
    cancelled: AtomicU64,
    late_ns: AtomicU64,
    max_late_ns: AtomicU64,
}

/// Per-core-driver scheduling aggregates.
pub(crate) struct CoreDriverMetrics {
    polls: AtomicU64,
    busy_polls: AtomicU64,
    idle_polls: AtomicU64,
    parks: AtomicU64,
    park_ns: AtomicU64,
}

impl CoreDriverMetrics {
    pub(crate) fn record_poll(&self, did_work: bool) {
        self.polls.fetch_add(1, Ordering::Relaxed);
        if did_work {
            self.busy_polls.fetch_add(1, Ordering::Relaxed);
        } else {
            self.idle_polls.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_park(&self, duration_ns: u64) {
        self.parks.fetch_add(1, Ordering::Relaxed);
        self.park_ns.fetch_add(duration_ns, Ordering::Relaxed);
    }
}

/// Shared aggregate metrics for one engine.
pub struct EngineMetrics {
    tasks: Vec<TaskKindMetrics>,
    blocking: BlockingMetrics,
    timers: TimerMetrics,
    core: Vec<Arc<CoreDriverMetrics>>,
}

impl EngineMetrics {
    pub fn new(core_workers: usize) -> Self {
        Self {
            tasks: (0..TASK_KIND_COUNT)
                .map(|_| TaskKindMetrics::default())
                .collect(),
            blocking: BlockingMetrics::default(),
            timers: TimerMetrics::default(),
            core: (0..core_workers)
                .map(|_| {
                    Arc::new(CoreDriverMetrics {
                        polls: AtomicU64::new(0),
                        busy_polls: AtomicU64::new(0),
                        idle_polls: AtomicU64::new(0),
                        parks: AtomicU64::new(0),
                        park_ns: AtomicU64::new(0),
                    })
                })
                .collect(),
        }
    }

    pub(crate) fn core_metrics(&self, index: usize) -> Option<Arc<CoreDriverMetrics>> {
        self.core.get(index).cloned()
    }

    pub(crate) fn task_started(&self, kind: TaskKind) {
        let task = &self.tasks[kind.index()];
        task.spawned.fetch_add(1, Ordering::Relaxed);
        task.active.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn task_first_poll(&self, kind: TaskKind, wait_ns: u64) {
        self.tasks[kind.index()]
            .wait_ns
            .fetch_add(wait_ns, Ordering::Relaxed);
    }

    pub(crate) fn task_completed(&self, kind: TaskKind, run_ns: u64, pending_ns: u64) {
        let task = &self.tasks[kind.index()];
        task.completed.fetch_add(1, Ordering::Relaxed);
        task.active.fetch_sub(1, Ordering::Relaxed);
        task.run_ns.fetch_add(run_ns, Ordering::Relaxed);
        task.pending_ns.fetch_add(pending_ns, Ordering::Relaxed);
    }

    pub(crate) fn task_cancelled(&self, kind: TaskKind) {
        let task = &self.tasks[kind.index()];
        task.cancelled.fetch_add(1, Ordering::Relaxed);
        task.active.fetch_sub(1, Ordering::Relaxed);
    }

    pub(crate) fn blocking_submitted(&self) {
        self.blocking.submitted.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn blocking_started(&self) {
        self.blocking.started.fetch_add(1, Ordering::Relaxed);
        self.blocking.active.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn blocking_completed(&self, queue_ns: u64, run_ns: u64) {
        self.blocking.completed.fetch_add(1, Ordering::Relaxed);
        self.blocking.active.fetch_sub(1, Ordering::Relaxed);
        self.blocking
            .queue_ns
            .fetch_add(queue_ns, Ordering::Relaxed);
        self.blocking.run_ns.fetch_add(run_ns, Ordering::Relaxed);
    }

    pub(crate) fn blocking_panicked(&self, run_ns: u64) {
        self.blocking.panicked.fetch_add(1, Ordering::Relaxed);
        self.blocking.active.fetch_sub(1, Ordering::Relaxed);
        self.blocking.run_ns.fetch_add(run_ns, Ordering::Relaxed);
    }

    pub(crate) fn blocking_discarded(&self) {
        self.blocking.discarded.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn timer_armed(&self) {
        self.timers.armed.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn timer_fired(&self, late_ns: u64) {
        self.timers.fired.fetch_add(1, Ordering::Relaxed);
        self.timers.late_ns.fetch_add(late_ns, Ordering::Relaxed);
        self.timers
            .max_late_ns
            .fetch_max(late_ns, Ordering::Relaxed);
    }

    pub(crate) fn timer_cancelled(&self) {
        self.timers.cancelled.fetch_add(1, Ordering::Relaxed);
    }

    /// Read a consistent-enough aggregate snapshot. Atomics are independent, so
    /// a concurrent update may land between fields; every value is monotonic.
    pub fn snapshot(&self) -> EngineMetricsSnapshot {
        let tasks = TaskKind::ALL
            .into_iter()
            .map(|kind| {
                let task = &self.tasks[kind.index()];
                TaskAggregate {
                    kind,
                    spawned: task.spawned.load(Ordering::Relaxed),
                    completed: task.completed.load(Ordering::Relaxed),
                    cancelled: task.cancelled.load(Ordering::Relaxed),
                    active: task.active.load(Ordering::Relaxed),
                    wait_ns: task.wait_ns.load(Ordering::Relaxed),
                    run_ns: task.run_ns.load(Ordering::Relaxed),
                    pending_ns: task.pending_ns.load(Ordering::Relaxed),
                }
            })
            .collect();

        EngineMetricsSnapshot {
            tasks,
            blocking: BlockingAggregate {
                submitted: self.blocking.submitted.load(Ordering::Relaxed),
                started: self.blocking.started.load(Ordering::Relaxed),
                completed: self.blocking.completed.load(Ordering::Relaxed),
                panicked: self.blocking.panicked.load(Ordering::Relaxed),
                discarded: self.blocking.discarded.load(Ordering::Relaxed),
                active: self.blocking.active.load(Ordering::Relaxed),
                queue_ns: self.blocking.queue_ns.load(Ordering::Relaxed),
                run_ns: self.blocking.run_ns.load(Ordering::Relaxed),
            },
            timer: TimerAggregate {
                armed: self.timers.armed.load(Ordering::Relaxed),
                fired: self.timers.fired.load(Ordering::Relaxed),
                cancelled: self.timers.cancelled.load(Ordering::Relaxed),
                late_ns: self.timers.late_ns.load(Ordering::Relaxed),
                max_late_ns: self.timers.max_late_ns.load(Ordering::Relaxed),
            },
            core: self
                .core
                .iter()
                .enumerate()
                .map(|(worker, core)| CoreDriverAggregate {
                    worker,
                    polls: core.polls.load(Ordering::Relaxed),
                    busy_polls: core.busy_polls.load(Ordering::Relaxed),
                    idle_polls: core.idle_polls.load(Ordering::Relaxed),
                    parks: core.parks.load(Ordering::Relaxed),
                    park_ns: core.park_ns.load(Ordering::Relaxed),
                })
                .collect(),
        }
    }
}

/// Aggregate for one task category.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TaskAggregate {
    pub kind: TaskKind,
    pub spawned: u64,
    pub completed: u64,
    /// Tasks dropped before completing (including panic unwinds).
    pub cancelled: u64,
    pub active: u64,
    pub wait_ns: u64,
    pub run_ns: u64,
    pub pending_ns: u64,
}

/// Aggregate for blocking work.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlockingAggregate {
    pub submitted: u64,
    pub started: u64,
    pub completed: u64,
    /// Work that panicked after it started.
    pub panicked: u64,
    /// Work dropped by the backend before it started.
    pub discarded: u64,
    pub active: u64,
    pub queue_ns: u64,
    pub run_ns: u64,
}

/// Aggregate for timers and intervals.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TimerAggregate {
    pub armed: u64,
    pub fired: u64,
    pub cancelled: u64,
    pub late_ns: u64,
    pub max_late_ns: u64,
}

/// Aggregate for one core-driving loop.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoreDriverAggregate {
    pub worker: usize,
    pub polls: u64,
    pub busy_polls: u64,
    pub idle_polls: u64,
    pub parks: u64,
    pub park_ns: u64,
}

/// One engine metrics sample.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EngineMetricsSnapshot {
    pub tasks: Vec<TaskAggregate>,
    pub blocking: BlockingAggregate,
    pub timer: TimerAggregate,
    pub core: Vec<CoreDriverAggregate>,
}

/// Portable backend counters. Backends without native metrics return defaults.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BackendMetrics {
    pub kind: &'static str,
    pub workers: Vec<BackendWorkerMetrics>,
    pub alive_tasks: usize,
    pub global_queue_depth: usize,
}

/// Per-backend-thread counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BackendWorkerMetrics {
    pub index: usize,
    pub busy_ns: u64,
    pub park_count: u64,
    pub park_unpark_count: u64,
}

pub(crate) fn elapsed_ns(start: EngineInstant, end: EngineInstant) -> u64 {
    end.to_instant()
        .duration_since(start.to_instant())
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64
}

fn backend_now(backend: &Weak<dyn ExecutionBackend>) -> EngineInstant {
    backend
        .upgrade()
        .map_or_else(EngineInstant::now, |backend| backend.now())
}

/// A task future wrapped with aggregate timing.
pub(crate) struct ObservedTask<F> {
    inner: Pin<Box<F>>,
    kind: TaskKind,
    metrics: Arc<EngineMetrics>,
    backend: Weak<dyn ExecutionBackend>,
    spawned_at: EngineInstant,
    first_polled: bool,
    last_poll_end: Option<EngineInstant>,
    run_ns: u64,
    pending_ns: u64,
    completed: bool,
}

impl<F> ObservedTask<F> {
    pub(crate) fn new(
        kind: TaskKind,
        metrics: Arc<EngineMetrics>,
        backend: Weak<dyn ExecutionBackend>,
        task: F,
    ) -> Self {
        metrics.task_started(kind);
        Self {
            inner: Box::pin(task),
            kind,
            metrics,
            spawned_at: backend_now(&backend),
            backend,
            first_polled: false,
            last_poll_end: None,
            run_ns: 0,
            pending_ns: 0,
            completed: false,
        }
    }
}

impl<F: Future<Output = ()>> Future for ObservedTask<F> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let now = backend_now(&this.backend);

        if !this.first_polled {
            this.first_polled = true;
            this.metrics
                .task_first_poll(this.kind, elapsed_ns(this.spawned_at, now));
        }
        if let Some(last) = this.last_poll_end {
            this.pending_ns += elapsed_ns(last, now);
        }

        let poll_start = now;
        let result = this.inner.as_mut().poll(cx);
        let poll_end = backend_now(&this.backend);
        this.run_ns += elapsed_ns(poll_start, poll_end);
        this.last_poll_end = Some(poll_end);

        if result.is_ready() {
            this.completed = true;
            this.metrics
                .task_completed(this.kind, this.run_ns, this.pending_ns);
        }
        result
    }
}

impl<F> Drop for ObservedTask<F> {
    fn drop(&mut self) {
        if !self.completed {
            self.metrics.task_cancelled(self.kind);
        }
    }
}

/// A timer future wrapped with deadline lateness.
pub(crate) struct ObservedTimer {
    inner: BoxTimer,
    metrics: Arc<EngineMetrics>,
    backend: Weak<dyn ExecutionBackend>,
    delay: Duration,
    deadline: Option<EngineInstant>,
    armed: bool,
    fired: bool,
}

impl ObservedTimer {
    pub(crate) fn new(
        inner: BoxTimer,
        delay: Duration,
        metrics: Arc<EngineMetrics>,
        backend: Weak<dyn ExecutionBackend>,
    ) -> Self {
        Self {
            inner,
            metrics,
            backend,
            delay,
            deadline: None,
            armed: false,
            fired: false,
        }
    }
}

impl Future for ObservedTimer {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        if this.deadline.is_none() {
            this.deadline = Some(backend_now(&this.backend) + this.delay);
            this.armed = true;
            this.metrics.timer_armed();
        }

        match this.inner.as_mut().poll(cx) {
            Poll::Ready(()) => {
                if let Some(deadline) = this.deadline.take() {
                    this.metrics
                        .timer_fired(elapsed_ns(deadline, backend_now(&this.backend)));
                }
                this.fired = true;
                Poll::Ready(())
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for ObservedTimer {
    fn drop(&mut self) {
        if self.armed && !self.fired {
            self.metrics.timer_cancelled();
        }
    }
}

/// One terminal outcome for a blocking submission.
#[derive(Clone, Copy)]
enum BlockingOutcome {
    Completed,
    Panicked,
}

/// RAII accounting for one blocking submission.
///
/// Construction records the submission. `start` records the transition to
/// running. Exactly one terminal outcome is recorded, either explicitly by
/// `finish_*` or by `Drop` when the work unwinds or is discarded from the
/// backend queue before starting.
pub(crate) struct BlockingWorkGuard {
    metrics: Option<Arc<EngineMetrics>>,
    submitted: EngineInstant,
    started: Option<EngineInstant>,
    finished: bool,
}

impl BlockingWorkGuard {
    pub(crate) fn new(metrics: Option<Arc<EngineMetrics>>) -> Self {
        if let Some(metrics) = &metrics {
            metrics.blocking_submitted();
        }
        Self {
            metrics,
            submitted: EngineInstant::now(),
            started: None,
            finished: false,
        }
    }

    pub(crate) fn start(&mut self) {
        debug_assert!(!self.finished, "blocking work started after finishing");
        debug_assert!(
            self.started.is_none(),
            "blocking work started more than once"
        );
        if let Some(metrics) = &self.metrics {
            metrics.blocking_started();
        }
        self.started = Some(EngineInstant::now());
    }

    pub(crate) fn finish_completed(&mut self) {
        self.finish(BlockingOutcome::Completed);
    }

    pub(crate) fn finish_panicked(&mut self) {
        self.finish(BlockingOutcome::Panicked);
    }

    fn finish(&mut self, outcome: BlockingOutcome) {
        if self.finished {
            return;
        }
        debug_assert!(
            self.started.is_some(),
            "blocking work finished before starting"
        );
        self.finished = true;
        let (Some(metrics), Some(started)) = (&self.metrics, self.started) else {
            return;
        };
        let now = EngineInstant::now();
        match outcome {
            BlockingOutcome::Completed => metrics.blocking_completed(
                elapsed_ns(self.submitted, started),
                elapsed_ns(started, now),
            ),
            BlockingOutcome::Panicked => {
                metrics.blocking_panicked(elapsed_ns(started, now));
            }
        }
    }
}

impl Drop for BlockingWorkGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        let Some(metrics) = &self.metrics else {
            return;
        };
        match self.started {
            Some(started) => metrics.blocking_panicked(elapsed_ns(started, EngineInstant::now())),
            None => metrics.blocking_discarded(),
        }
    }
}

/// Wrap one blocking closure with aggregate queue and run timing.
pub(crate) fn observe_blocking(metrics: Option<Arc<EngineMetrics>>, work: BoxWork) -> BoxWork {
    let Some(metrics) = metrics else {
        return work;
    };
    let mut guard = BlockingWorkGuard::new(Some(metrics));
    Box::new(move || {
        guard.start();
        work();
        guard.finish_completed();
    })
}
