//! Core driving loop.
//!
//! Substrate-neutral: each driver owns one core worker. A poll runs one
//! [`Worker::try_tick`] — synchronous, returns immediately — then re-arms
//! itself. Busy workers re-arm immediately; idle workers wake on ingress,
//! observer census deadlines, or an extension's polling interval.

use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use crate::backend::{BoxTask, BoxTimer, ExecutionBackend};
use crate::metrics::{CoreDriverMetrics, EngineMetrics, TimingStamp};
use swactor::worker::Worker;

/// One core-driving loop for one worker.
///
/// Each poll runs one [`Worker::try_tick`] — synchronous, returns immediately.
/// The re-arm policy depends on the outcome and the backend's
/// [`core_idle_poll`](ExecutionBackend::core_idle_poll):
///
/// - The worker did work, or the interval is zero: re-arm immediately via
///   `cx.waker().wake_by_ref()`, handing control back to the substrate
///   scheduler between ticks so other engine work progresses.
/// - The worker was idle: register for enqueue notifications and, only if
///   needed, arm a timer for the next census or worker-extension check.
///
/// Every poll ticks exactly once. The busy path never arms a timer.
///
/// On the stepping test backend the default interval is zero and the waker is
/// a no-op; each `step` re-polls every task, so one `step` still advances the
/// driver by exactly one tick.
///
/// # Non-reentrancy
/// Each worker is moved into exactly one driver, and `try_tick` runs to
/// completion within a poll, so the same worker is never borrowed concurrently
/// by the engine.
///
/// [`Worker::try_tick`]: swactor::worker::Worker::try_tick
/// [`Worker`]: swactor::worker::Worker
struct CoreDriver {
    worker: Worker,
    /// Weak backend reference, upgraded only when arming an idle timer.
    backend: Weak<dyn ExecutionBackend>,
    /// Extension polling interval; zero selects always-immediate ticks.
    idle_poll: Duration,
    /// The armed idle timer, present only while parked.
    idle_timer: Option<BoxTimer>,
    metrics: Arc<CoreDriverMetrics>,
    park_started: Option<TimingStamp>,
}

// Core drivers are the engine's sole core-progression path; this is the one
// place permitted to call `Worker::try_tick` (ENGINE_SPEC.md §2).
impl Future for CoreDriver {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        // `CoreDriver` is `Unpin`; it contains no self-referential state.
        let this = self.get_mut();
        this.metrics.finish_park(this.park_started.take());
        let did_work = this.worker.try_tick();
        this.metrics.record_poll(did_work);

        if did_work || this.idle_poll.is_zero() {
            // Busy (or the backend has no idle parking): drop any armed
            // timer and re-arm immediately. The substrate scheduler
            // redispatches this task, yielding to other engine work between
            // ticks.
            this.idle_timer = None;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }

        let deadline = this.worker.prepare_park(cx.waker(), this.idle_poll);
        this.idle_timer = None;
        if let Some(delay) = deadline {
            if delay.is_zero() {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            let Some(backend) = this.backend.upgrade() else {
                return Poll::Pending;
            };
            let mut timer = backend.timer(delay);
            if timer.as_mut().poll(cx).is_ready() {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            this.idle_timer = Some(timer);
        }
        this.park_started = this.metrics.begin_park();
        Poll::Pending
    }
}

/// Install one core-driving loop per worker onto `backend`.
///
/// One task is allocated per worker at engine construction and runs for the
/// engine's lifetime; the substrate cancels it when the backend is dropped.
pub(crate) fn install(
    workers: Vec<Worker>,
    backend: &Arc<dyn ExecutionBackend>,
    metrics: &EngineMetrics,
) {
    let idle_poll = backend.core_idle_poll();
    for (index, worker) in workers.into_iter().enumerate() {
        let core_metrics = metrics.core_metrics(index);
        let driver: BoxTask = Box::pin(CoreDriver {
            worker,
            backend: Arc::downgrade(backend),
            idle_poll,
            idle_timer: None,
            metrics: core_metrics,
            park_started: None,
        });
        backend.spawn(driver);
    }
}
