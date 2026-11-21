//! Always-present, level-aware engine aggregates. No per-event allocations,
//! task identities, or event stream; diagnostics retain ownership but opt out.

use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};

use swactor::stats::{
    DurationHistogram, HistogramSnapshot, MetricsControl, MetricsLevel, MetricsState,
};

use crate::backend::ExecutionBackend;
use crate::time::{EngineInstant, backend_now};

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
        self as usize
    }
}

#[derive(Default)]
struct TaskKindMetrics {
    spawned: AtomicU64,
    completed: AtomicU64,
    cancelled: AtomicU64,
    active: AtomicU64,
    peak_active: AtomicU64,
    polls: AtomicU64,
    wait: DurationHistogram,
    run: DurationHistogram,
    pending: DurationHistogram,
    lifetime: DurationHistogram,
}

#[derive(Default)]
struct BlockingMetrics {
    submitted: AtomicU64,
    started: AtomicU64,
    completed: AtomicU64,
    panicked: AtomicU64,
    discarded: AtomicU64,
    active: AtomicU64,
    queue: DurationHistogram,
    run: DurationHistogram,
}

#[derive(Default)]
struct TimerMetrics {
    armed: AtomicU64,
    fired: AtomicU64,
    cancelled: AtomicU64,
    lateness: DurationHistogram,
    max_late_ns: AtomicU64,
}

pub(crate) struct CoreDriverMetrics {
    control: Arc<MetricsControl>,
    polls: AtomicU64,
    busy_polls: AtomicU64,
    idle_polls: AtomicU64,
    parks: AtomicU64,
    park: DurationHistogram,
}

impl CoreDriverMetrics {
    pub(crate) fn record_poll(&self, did_work: bool) {
        if self.control.enabled() {
            self.polls.fetch_add(1, Ordering::Relaxed);
            let counter = if did_work {
                &self.busy_polls
            } else {
                &self.idle_polls
            };
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn begin_park(&self) -> Option<TimingStamp> {
        let state = self.control.state();
        if state.level != MetricsLevel::Off {
            self.parks.fetch_add(1, Ordering::Relaxed);
        }
        stamp(state, EngineInstant::now)
    }

    pub(crate) fn finish_park(&self, started: Option<TimingStamp>) {
        record_until_now(&self.control, &self.park, started, EngineInstant::now);
    }
}

/// Shared aggregate metrics for one engine, adopting its runtime's control.
pub struct EngineMetrics {
    control: Arc<MetricsControl>,
    tasks: [TaskKindMetrics; TASK_KIND_COUNT],
    blocking: BlockingMetrics,
    timers: TimerMetrics,
    core: Vec<Arc<CoreDriverMetrics>>,
}

impl EngineMetrics {
    pub(crate) fn new(core_workers: usize, control: Arc<MetricsControl>) -> Self {
        Self {
            tasks: std::array::from_fn(|_| TaskKindMetrics::default()),
            blocking: BlockingMetrics::default(),
            timers: TimerMetrics::default(),
            core: (0..core_workers)
                .map(|_| {
                    Arc::new(CoreDriverMetrics {
                        control: Arc::clone(&control),
                        polls: AtomicU64::new(0),
                        busy_polls: AtomicU64::new(0),
                        idle_polls: AtomicU64::new(0),
                        parks: AtomicU64::new(0),
                        park: DurationHistogram::default(),
                    })
                })
                .collect(),
            control,
        }
    }

    pub fn control(&self) -> &Arc<MetricsControl> {
        &self.control
    }

    pub(crate) fn core_metrics(&self, index: usize) -> Arc<CoreDriverMetrics> {
        Arc::clone(&self.core[index])
    }

    fn count(&self, counter: &AtomicU64) {
        if self.control.enabled() {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn task_started(&self, kind: TaskKind) {
        let task = &self.tasks[kind.index()];
        let active = task.active.fetch_add(1, Ordering::Relaxed) + 1;
        if self.control.enabled() {
            task.spawned.fetch_add(1, Ordering::Relaxed);
            task.peak_active.fetch_max(active, Ordering::Relaxed);
        }
    }

    fn task_finished(&self, kind: TaskKind, completed: bool) {
        let task = &self.tasks[kind.index()];
        let active = task.active.fetch_sub(1, Ordering::Relaxed);
        if self.control.enabled() {
            task.peak_active.fetch_max(active, Ordering::Relaxed);
            let outcome = if completed {
                &task.completed
            } else {
                &task.cancelled
            };
            outcome.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn timer_armed(
        &self,
        deadline: impl FnOnce() -> EngineInstant,
    ) -> Option<TimingStamp> {
        let deadline = stamp(self.control.state(), deadline);
        self.count(&self.timers.armed);
        deadline
    }

    pub(crate) fn timer_cancelled(&self) {
        self.count(&self.timers.cancelled);
    }

    pub(crate) fn timer_fired(
        &self,
        deadline: Option<TimingStamp>,
        now: impl FnOnce() -> EngineInstant,
    ) {
        self.count(&self.timers.fired);
        if let Some(late_ns) = record_until_now(&self.control, &self.timers.lateness, deadline, now)
        {
            self.timers
                .max_late_ns
                .fetch_max(late_ns, Ordering::Relaxed);
        }
    }

    /// Concurrent, non-destructive sample. Consumers must reject interval
    /// arithmetic if generation changes during capture. Off gauges are unavailable;
    /// zero placeholders are not measurements. Detailed samples remain cumulative
    /// but must not be presented as current outside a stable Detailed generation.
    pub fn snapshot(&self) -> EngineMetricsSnapshot {
        let state = self.control.state();
        let capture_start_ns = self.control.capture_ns();
        let tasks = TaskKind::ALL
            .into_iter()
            .map(|kind| {
                let task = &self.tasks[kind.index()];
                let active = if state.level == MetricsLevel::Off {
                    0
                } else {
                    let active = task.active.load(Ordering::Relaxed);
                    task.peak_active.fetch_max(active, Ordering::Relaxed);
                    active
                };
                let wait_histogram = task.wait.snapshot();
                let run_histogram = task.run.snapshot();
                let pending_histogram = task.pending.snapshot();
                let lifetime_histogram = task.lifetime.snapshot();
                TaskAggregate {
                    kind,
                    spawned: task.spawned.load(Ordering::Relaxed),
                    completed: task.completed.load(Ordering::Relaxed),
                    cancelled: task.cancelled.load(Ordering::Relaxed),
                    active,
                    peak_active: task.peak_active.load(Ordering::Relaxed),
                    polls: task.polls.load(Ordering::Relaxed),
                    wait_ns: wait_histogram.sum_ns,
                    run_ns: run_histogram.sum_ns,
                    pending_ns: pending_histogram.sum_ns,
                    lifetime_ns: lifetime_histogram.sum_ns,
                    wait_histogram,
                    run_histogram,
                    pending_histogram,
                    lifetime_histogram,
                }
            })
            .collect();
        let queue_histogram = self.blocking.queue.snapshot();
        let run_histogram = self.blocking.run.snapshot();
        let lateness_histogram = self.timers.lateness.snapshot();
        let blocking = BlockingAggregate {
            submitted: self.blocking.submitted.load(Ordering::Relaxed),
            started: self.blocking.started.load(Ordering::Relaxed),
            completed: self.blocking.completed.load(Ordering::Relaxed),
            panicked: self.blocking.panicked.load(Ordering::Relaxed),
            discarded: self.blocking.discarded.load(Ordering::Relaxed),
            active: if state.level == MetricsLevel::Off {
                0
            } else {
                self.blocking.active.load(Ordering::Relaxed)
            },
            queue_ns: queue_histogram.sum_ns,
            run_ns: run_histogram.sum_ns,
            queue_histogram,
            run_histogram,
        };
        let timer = TimerAggregate {
            armed: self.timers.armed.load(Ordering::Relaxed),
            fired: self.timers.fired.load(Ordering::Relaxed),
            cancelled: self.timers.cancelled.load(Ordering::Relaxed),
            late_ns: lateness_histogram.sum_ns,
            max_late_ns: self.timers.max_late_ns.load(Ordering::Relaxed),
            lateness_histogram,
        };
        let core = self
            .core
            .iter()
            .enumerate()
            .map(|(worker, core)| {
                let park_histogram = core.park.snapshot();
                CoreDriverAggregate {
                    worker,
                    polls: core.polls.load(Ordering::Relaxed),
                    busy_polls: core.busy_polls.load(Ordering::Relaxed),
                    idle_polls: core.idle_polls.load(Ordering::Relaxed),
                    parks: core.parks.load(Ordering::Relaxed),
                    park_ns: park_histogram.sum_ns,
                    park_histogram,
                }
            })
            .collect();
        let capture_end_ns = self.control.capture_ns();
        let generation_end = self.control.generation();
        EngineMetricsSnapshot {
            level: state.level,
            generation: state.generation,
            generation_end,
            capture_start_ns,
            capture_end_ns,
            timing_available: state.level == MetricsLevel::Detailed
                && state.generation == generation_end,
            tasks,
            blocking,
            timer,
            core,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TaskAggregate {
    pub kind: TaskKind,
    pub spawned: u64,
    pub completed: u64,
    /// Dropped before completion, including panic unwind.
    pub cancelled: u64,
    pub active: u64,
    /// Lifetime maximum observed while recording is enabled; not a window delta.
    pub peak_active: u64,
    pub polls: u64,
    pub wait_ns: u64,
    pub run_ns: u64,
    pub pending_ns: u64,
    pub lifetime_ns: u64,
    pub wait_histogram: HistogramSnapshot,
    pub run_histogram: HistogramSnapshot,
    pub pending_histogram: HistogramSnapshot,
    pub lifetime_histogram: HistogramSnapshot,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlockingAggregate {
    pub submitted: u64,
    pub started: u64,
    pub completed: u64,
    pub panicked: u64,
    pub discarded: u64,
    pub active: u64,
    pub queue_ns: u64,
    pub run_ns: u64,
    pub queue_histogram: HistogramSnapshot,
    pub run_histogram: HistogramSnapshot,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TimerAggregate {
    pub armed: u64,
    pub fired: u64,
    pub cancelled: u64,
    pub late_ns: u64,
    pub max_late_ns: u64,
    pub lateness_histogram: HistogramSnapshot,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoreDriverAggregate {
    pub worker: usize,
    pub polls: u64,
    pub busy_polls: u64,
    pub idle_polls: u64,
    pub parks: u64,
    pub park_ns: u64,
    pub park_histogram: HistogramSnapshot,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EngineMetricsSnapshot {
    pub level: MetricsLevel,
    pub generation: u64,
    pub generation_end: u64,
    pub capture_start_ns: u64,
    pub capture_end_ns: u64,
    pub timing_available: bool,
    pub tasks: Vec<TaskAggregate>,
    pub blocking: BlockingAggregate,
    pub timer: TimerAggregate,
    pub core: Vec<CoreDriverAggregate>,
}

/// Native backend counters have their own instrumentation, independent of the
/// shared level. `available == false` means fields are not measured zeros.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BackendMetrics {
    pub kind: &'static str,
    pub available: bool,
    pub instrumentation: &'static str,
    pub workers: Vec<BackendWorkerMetrics>,
    pub alive_tasks: usize,
    pub global_queue_depth: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BackendWorkerMetrics {
    pub index: usize,
    pub busy_ns: u64,
    pub park_count: u64,
    pub park_unpark_count: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct TimingStamp {
    generation: u64,
    at: EngineInstant,
}

fn stamp(state: MetricsState, now: impl FnOnce() -> EngineInstant) -> Option<TimingStamp> {
    (state.level == MetricsLevel::Detailed).then(|| TimingStamp {
        generation: state.generation,
        at: now(),
    })
}

fn record_between(
    control: &MetricsControl,
    histogram: &DurationHistogram,
    start: Option<TimingStamp>,
    end: Option<TimingStamp>,
) {
    if let (Some(start), Some(end)) = (start, end)
        && start.generation == end.generation
    {
        record_elapsed(control, histogram, start, end.at);
    }
}

fn record_until_now(
    control: &MetricsControl,
    histogram: &DurationHistogram,
    start: Option<TimingStamp>,
    now: impl FnOnce() -> EngineInstant,
) -> Option<u64> {
    let start = start?;
    if !control.is_detailed_generation(start.generation) {
        return None;
    }
    record_elapsed(control, histogram, start, now())
}

fn record_elapsed(
    control: &MetricsControl,
    histogram: &DurationHistogram,
    start: TimingStamp,
    end: EngineInstant,
) -> Option<u64> {
    if !control.is_detailed_generation(start.generation) {
        return None;
    }
    let duration = end
        .to_instant()
        .saturating_duration_since(start.at.to_instant())
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64;
    histogram.record(duration);
    Some(duration)
}

/// Inline pin projection: the backend's task box is the only task allocation.
pub(crate) struct ObservedTask<F> {
    inner: F,
    kind: TaskKind,
    metrics: Arc<EngineMetrics>,
    backend: Weak<dyn ExecutionBackend>,
    spawned_at: Option<TimingStamp>,
    first_polled: bool,
    last_poll_end: Option<TimingStamp>,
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
        let spawned_at = stamp(metrics.control.state(), || backend_now(&backend));
        Self {
            inner: task,
            kind,
            metrics,
            backend,
            spawned_at,
            first_polled: false,
            last_poll_end: None,
            completed: false,
        }
    }
}

impl<F: Future<Output = ()>> Future for ObservedTask<F> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        // SAFETY: inner is structurally pinned. It is never moved by this
        // implementation or Drop, and no unpinned reference to it escapes.
        let this = unsafe { self.get_unchecked_mut() };
        let task = &this.metrics.tasks[this.kind.index()];
        let control = &this.metrics.control;
        let state = control.state();
        if state.level != MetricsLevel::Off {
            task.polls.fetch_add(1, Ordering::Relaxed);
            task.peak_active
                .fetch_max(task.active.load(Ordering::Relaxed), Ordering::Relaxed);
        }
        let now = stamp(state, || backend_now(&this.backend));
        if !this.first_polled {
            this.first_polled = true;
            record_between(control, &task.wait, this.spawned_at, now);
        }
        record_between(control, &task.pending, this.last_poll_end.take(), now);
        let mut run = PollRun {
            control,
            backend: &this.backend,
            histogram: &task.run,
            start: now,
        };
        // SAFETY: see structural pinning invariant above.
        let result = unsafe { Pin::new_unchecked(&mut this.inner) }.poll(cx);
        let end = run.finish();
        this.last_poll_end = if result.is_pending() { end } else { None };
        if result.is_ready() {
            this.completed = true;
            this.metrics.task_finished(this.kind, true);
            record_between(control, &task.lifetime, this.spawned_at, end);
        }
        result
    }
}

struct PollRun<'a> {
    control: &'a MetricsControl,
    backend: &'a Weak<dyn ExecutionBackend>,
    histogram: &'a DurationHistogram,
    start: Option<TimingStamp>,
}

impl PollRun<'_> {
    fn finish(&mut self) -> Option<TimingStamp> {
        let end = stamp(self.control.state(), || backend_now(self.backend));
        record_between(self.control, self.histogram, self.start.take(), end);
        end
    }
}

impl Drop for PollRun<'_> {
    fn drop(&mut self) {
        if self.start.is_some() {
            self.finish();
        }
    }
}

impl<F> Drop for ObservedTask<F> {
    fn drop(&mut self) {
        if !self.completed {
            self.metrics.task_finished(self.kind, false);
        }
    }
}

/// Queued work records discard unless ownership transfers to a running guard.
pub(crate) struct BlockingWorkGuard {
    metrics: Option<Arc<EngineMetrics>>,
    submitted: Option<TimingStamp>,
}

impl BlockingWorkGuard {
    pub(crate) fn new(metrics: Option<Arc<EngineMetrics>>) -> Self {
        let submitted = metrics.as_ref().and_then(|metrics| {
            metrics.count(&metrics.blocking.submitted);
            stamp(metrics.control.state(), EngineInstant::now)
        });
        Self { metrics, submitted }
    }

    pub(crate) fn run<T>(mut self, work: impl FnOnce() -> T) -> T {
        let Some(metrics) = self.metrics.take() else {
            return work();
        };
        metrics.blocking.active.fetch_add(1, Ordering::Relaxed);
        metrics.count(&metrics.blocking.started);
        let started = stamp(metrics.control.state(), EngineInstant::now);
        record_between(
            &metrics.control,
            &metrics.blocking.queue,
            self.submitted,
            started,
        );
        let mut running = RunningWork {
            metrics: &metrics,
            started,
            completed: false,
        };
        let result = work();
        running.completed = true;
        result
    }
}

impl Drop for BlockingWorkGuard {
    fn drop(&mut self) {
        if let Some(metrics) = &self.metrics {
            metrics.count(&metrics.blocking.discarded);
        }
    }
}

struct RunningWork<'a> {
    metrics: &'a EngineMetrics,
    started: Option<TimingStamp>,
    completed: bool,
}

impl Drop for RunningWork<'_> {
    fn drop(&mut self) {
        let blocking = &self.metrics.blocking;
        blocking.active.fetch_sub(1, Ordering::Relaxed);
        self.metrics.count(if self.completed {
            &blocking.completed
        } else {
            &blocking.panicked
        });
        record_until_now(
            &self.metrics.control,
            &blocking.run,
            self.started,
            EngineInstant::now,
        );
    }
}
