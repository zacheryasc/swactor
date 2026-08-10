//! Composite engine and cloneable scheduler handle.

use std::sync::Arc;
use std::time::Duration;

use crate::backend::{Capabilities, EngineError, ExecutionBackend};
use crate::time::{EngineInstant, Interval, Timer};

/// The composite engine: retains a configured core runtime and its execution
/// backend, and owns the sole core-driving loop for that runtime.
///
/// Construct with [`Engine::new`]; obtain a scheduler handle with
/// [`Engine::handle`].
pub struct Engine {
    /// Retained so the engine owns the runtime it drives for its full lifetime.
    /// The core driver holds its own clone; this field anchors ownership (and
    /// future admin/shutdown surfaces) even though it is not read directly.
    #[allow(dead_code)]
    runtime: Arc<swactor::runtime::Runtime>,
    backend: Arc<dyn ExecutionBackend>,
}

impl Engine {
    /// Construct an engine over `runtime` driven by `backend`.
    ///
    /// The runtime must be fully configured beforehand; after construction the
    /// engine is its sole driver. Construction fails if `backend` does not
    /// advertise a capability the engine requires (at minimum, `tasks`).
    pub fn new(
        runtime: Arc<swactor::runtime::Runtime>,
        backend: impl ExecutionBackend,
    ) -> Result<Self, EngineError> {
        let backend: Arc<dyn ExecutionBackend> = Arc::new(backend);
        if !backend.capabilities().tasks {
            return Err(EngineError::MissingRequiredCapability);
        }
        // Install exactly one core-driving loop; the engine is now the sole
        // driver of `runtime`. This is substrate-neutral — no Tokio feature
        // gate — so core progression does not silently disappear when an
        // alternate backend is used (ENGINE_COMPLETION.md §4/§8.1).
        crate::core_driver::install(runtime.clone(), &backend);
        Ok(Engine { runtime, backend })
    }

    /// Return a clonable handle for scheduling engine work.
    pub fn handle(&self) -> EngineHandle {
        EngineHandle {
            backend: self.backend.clone(),
        }
    }
}

/// A cloneable scheduler handle.
///
/// Schedules work and reads engine time without exposing the underlying
/// backend; in particular it never hands out a raw `tokio::runtime::Handle`.
#[derive(Clone)]
pub struct EngineHandle {
    backend: Arc<dyn ExecutionBackend>,
}

impl EngineHandle {
    /// Schedule `task` as cooperative engine work.
    pub fn spawn<F>(&self, task: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.backend.spawn(Box::pin(task))
    }

    /// Schedule `work` on a dedicated blocking thread.
    pub fn spawn_blocking<F>(&self, work: F)
    where
        F: FnOnce() + Send + 'static,
    {
        self.backend.spawn_blocking(Box::new(work))
    }

    /// Produce a future that completes after `delay`.
    pub fn timer(&self, delay: Duration) -> Timer {
        Timer {
            inner: self.backend.timer(delay),
        }
    }

    /// Produce a future that recurs every `period`.
    pub fn interval(&self, period: Duration) -> Interval {
        Interval {
            period,
            backend: self.backend.clone(),
            current: None,
        }
    }

    /// Read the engine's monotonic clock.
    pub fn now(&self) -> EngineInstant {
        self.backend.now()
    }

    /// Report the backend's advertised capabilities.
    pub fn capabilities(&self) -> Capabilities {
        self.backend.capabilities()
    }

    /// Validate that this engine satisfies `required` before starting work.
    ///
    /// Returns `Err` if the backend cannot provide a requested capability.
    /// Call this before allocating resources, starting background work, or
    /// becoming externally visible so that an incompatible engine is rejected
    /// early (ENGINE_COMPLETION.md §6.2).
    pub fn require(&self, required: Capabilities) -> Result<(), EngineError> {
        if self.backend.capabilities().satisfies(required) {
            Ok(())
        } else {
            Err(EngineError::MissingRequiredCapability)
        }
    }
}
