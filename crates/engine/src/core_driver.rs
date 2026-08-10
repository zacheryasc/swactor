//! Core driving loop.
//!
//! Substrate-neutral: each scheduling turn runs one
//! [`Runtime::try_tick`] — synchronous, returns immediately — then yields to
//! the substrate via [`ExecutionBackend::yield_now`] so other engine work
//! runs. There is no inbox-wake or readiness mechanism, and no `has_work()`
//! gate; later turns observe newly delivered messages.

use std::sync::Arc;

use crate::backend::{BoxTask, ExecutionBackend};

/// Install the sole core-driving loop for `runtime` onto `backend`.
///
/// Each scheduling turn runs one [`Runtime::try_tick`] — synchronous, returns
/// immediately — then yields to the substrate via
/// [`ExecutionBackend::yield_now`] so other engine work runs. There is no
/// inbox-wake or readiness mechanism, and no `has_work()` gate; a later turn
/// observes any message delivered after an earlier turn found no actor work.
///
/// # Non-reentrancy
/// Only one loop is installed per engine, and `try_tick` runs to completion
/// before the yield, so the runtime's worker is never borrowed concurrently.
/// This is what makes `unsafe impl Sync` on [`Runtime`] sound under a single
/// driver (see ENGINE_SPEC.md §5/§8).
///
/// [`Runtime::try_tick`]: swactor::runtime::Runtime::try_tick
/// [`Runtime`]: swactor::runtime::Runtime
pub(crate) fn install(runtime: Arc<swactor::runtime::Runtime>, backend: &Arc<dyn ExecutionBackend>) {
    let yield_backend = backend.clone();
    let task: BoxTask = Box::pin(async move {
        loop {
            runtime.try_tick();
            yield_backend.yield_now().await;
        }
    });
    backend.spawn(task);
}
