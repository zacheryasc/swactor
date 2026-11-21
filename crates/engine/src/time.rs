//! Engine time types: a monotonic clock instant, a delay timer, and a recurring
//! interval.

use std::ops::Add;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

#[cfg(not(target_family = "wasm"))]
pub(crate) use std::time::Instant;
#[cfg(target_family = "wasm")]
pub(crate) use web_time::Instant;

use crate::backend::{BoxTimer, ExecutionBackend};
use crate::metrics::{EngineMetrics, TimingStamp};

/// A monotonic engine time instant.
///
/// Wraps [`std::time::Instant`] on native targets and `web_time::Instant` on
/// WASM. The stepping backend advances virtual time behind the same type
/// without changing engine-hosted code (see ENGINE_SPEC.md §6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct EngineInstant {
    pub(crate) instant: Instant,
}

impl EngineInstant {
    /// Create an `EngineInstant` from the real monotonic clock.
    ///
    /// Engine-hosted code should prefer [`EngineHandle::now`](crate::EngineHandle::now)
    /// so that a deterministic engine can substitute virtual time. This
    /// constructor exists for contexts that need a wall-clock reference
    /// point outside the engine handle (e.g. a test mock backend).
    pub fn now() -> Self {
        Self {
            instant: Instant::now(),
        }
    }

    /// Return the underlying [`Instant`].
    ///
    /// Core protocol messages that carry `std::time::Instant` (e.g.
    /// `SwimIn::Tick { now }`) read the engine clock via
    /// [`EngineHandle::now`](crate::EngineHandle::now) and convert here, so
    /// that a deterministic engine can still substitute virtual time through
    /// the same path (ENGINE_SPEC.md).
    pub fn to_instant(self) -> Instant {
        self.instant
    }
}

impl Add<Duration> for EngineInstant {
    type Output = Self;

    fn add(self, duration: Duration) -> Self {
        Self {
            instant: self.instant + duration,
        }
    }
}

pub(crate) fn backend_now(backend: &Weak<dyn ExecutionBackend>) -> EngineInstant {
    backend
        .upgrade()
        .map_or_else(EngineInstant::now, |backend| backend.now())
}

/// A future that completes after a configured delay.
///
/// Constructed by [`EngineHandle::timer`](crate::EngineHandle::timer). Safe to
/// construct outside the substrate runtime (ENGINE_SPEC.md §7): the underlying
/// delay is armed lazily on first poll, which runs inside an engine task where
/// the substrate's time driver is available. The delay is therefore measured
/// from first poll, not from construction.
pub struct Timer {
    inner: Option<BoxTimer>,
    backend: Weak<dyn ExecutionBackend>,
    delay: Duration,
    metrics: Option<Arc<EngineMetrics>>,
    state: TimerState,
}

// A live arm can have no timestamp at Off or Basic.
enum TimerState {
    Unarmed,
    Armed(Option<TimingStamp>),
    Fired,
}

impl Timer {
    pub(crate) fn new(
        inner: Option<BoxTimer>,
        backend: Weak<dyn ExecutionBackend>,
        delay: Duration,
        metrics: Option<Arc<EngineMetrics>>,
    ) -> Self {
        Self {
            inner,
            backend,
            delay,
            metrics,
            state: TimerState::Unarmed,
        }
    }

    fn arm(&mut self, now: impl FnOnce(&Weak<dyn ExecutionBackend>) -> EngineInstant) {
        self.state = TimerState::Armed(
            self.metrics
                .as_ref()
                .and_then(|metrics| metrics.timer_armed(|| now(&self.backend) + self.delay)),
        );
    }

    fn rearm(&mut self) -> bool {
        let Some(backend) = self.backend.upgrade() else {
            self.inner = None;
            return false;
        };
        self.inner = Some(backend.timer(self.delay));
        self.arm(|_| backend.now());
        true
    }
}

impl Future for Timer {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        if this.inner.is_none() {
            return Poll::Pending;
        }
        if matches!(this.state, TimerState::Unarmed) {
            this.arm(backend_now);
        }
        let result = this.inner.as_mut().unwrap().as_mut().poll(cx);
        if result.is_ready()
            && let TimerState::Armed(deadline) = this.state
        {
            this.state = TimerState::Fired;
            if let Some(metrics) = &this.metrics {
                metrics.timer_fired(deadline, || backend_now(&this.backend));
            }
        }
        result
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        if matches!(self.state, TimerState::Armed(_))
            && let Some(metrics) = &self.metrics
        {
            metrics.timer_cancelled();
        }
    }
}

/// Error returned when a [`Timeout`] elapses before the inner future completes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Elapsed;

/// A future that races an inner future against an engine [`Timer`].
///
/// Constructed by [`EngineHandle::timeout`](crate::EngineHandle::timeout).
/// This is a composed helper — not a new backend primitive (ENGINE_SPEC.md). It polls an engine timer and the inner future; whichever completes
/// first determines the result. When the timer fires first the future resolves
/// to [`Err(Elapsed)`](Elapsed).
///
/// The inner future is boxed once at construction so the type is `Unpin`
/// regardless of `F`.
pub struct Timeout<F: Future> {
    future: Pin<Box<F>>,
    timer: Timer,
}

impl<F: Future> Timeout<F> {
    pub(crate) fn new(timer: Timer, future: F) -> Self {
        Timeout {
            future: Box::pin(future),
            timer,
        }
    }
}

impl<F: Future> Future for Timeout<F> {
    type Output = Result<F::Output, Elapsed>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // Timeout<F> is Unpin: Timer is Unpin and Pin<Box<F>> is always Unpin.
        let this = self.get_mut();
        if Pin::new(&mut this.timer).poll(cx).is_ready() {
            return Poll::Ready(Err(Elapsed));
        }
        if let Poll::Ready(value) = this.future.as_mut().poll(cx) {
            return Poll::Ready(Ok(value));
        }
        Poll::Pending
    }
}

/// A future that recurs at a fixed period.
///
/// Constructed by [`EngineHandle::interval`](crate::EngineHandle::interval).
/// Each completion re-arms a fresh backend timer, so awaiting it repeatedly
/// yields one ready per period. The first contract requires recurrence only;
/// it does not define whether missed periods burst, skip, or shift.
///
/// Unlike the generic `Future` convention, polling after a `Poll::Ready` is
/// defined behavior for this type: it re-arms and fires again on the next
/// period. This is what lets it be awaited in a loop.
pub struct Interval(pub(crate) Timer);

impl Future for Interval {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let timer = &mut self.get_mut().0;
        // Construct lazily, and stop once the owning backend is gone.
        if timer.inner.is_none() && !timer.rearm() {
            return Poll::Pending;
        }
        let result = Pin::new(&mut *timer).poll(cx);
        if result.is_ready() {
            // Keep the next arm live between ticks, even if not polled again.
            timer.rearm();
        }
        result
    }
}
