//! Engine time types: a monotonic clock instant, a delay timer, and a recurring
//! interval.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use crate::backend::{BoxTimer, ExecutionBackend};

/// A monotonic engine time instant.
///
/// Wraps [`std::time::Instant`] on the native Tokio backend. A later
/// deterministic engine can substitute virtual time behind the same type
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
}

/// A future that completes after a configured delay.
///
/// Constructed by [`EngineHandle::timer`](crate::EngineHandle::timer). Safe to
/// construct outside the substrate runtime (ENGINE_SPEC.md §7): the underlying
/// delay is armed lazily on first poll, which runs inside an engine task where
/// the substrate's time driver is available. The delay is therefore measured
/// from first poll, not from construction.
pub struct Timer {
    pub(crate) inner: BoxTimer,
}

impl Future for Timer {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        // `Timer` is `Unpin` (it holds only a `Pin<Box<…>>`), so projecting the
        // pin onto the inner timer is sound without `unsafe`.
        self.get_mut().inner.as_mut().poll(cx)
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
pub struct Interval {
    pub(crate) period: Duration,
    pub(crate) backend: Arc<dyn ExecutionBackend>,
    pub(crate) current: Option<BoxTimer>,
}

impl Future for Interval {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        // Arm a timer on first poll (lazy: safe to construct off-runtime).
        if this.current.is_none() {
            this.current = Some(this.backend.timer(this.period));
        }
        // Poll the active timer; the mutable borrow ends at the `;` so the
        // re-arm assignment below is legal.
        let ready = this
            .current
            .as_mut()
            .expect("timer armed above")
            .as_mut()
            .poll(cx)
            .is_ready();
        if ready {
            // Re-arm for the next period so a subsequent poll waits a full
            // period again, then report readiness for this tick.
            this.current = Some(this.backend.timer(this.period));
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}
