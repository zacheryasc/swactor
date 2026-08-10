//! swactor-engine: an execution engine that drives a `swactor` core runtime on
//! a selected substrate without exposing that substrate through its handle.
//!
//! The default substrate is Tokio; a deterministic [`SteppingBackend`] provides
//! a non-Tokio portability proof. The public contract is defined by
//! [`ENGINE_SPEC.md`](../../../docs/specs/drafts/ENGINE_SPEC.md); remaining
//! integration and portability requirements are tracked in
//! [`ENGINE_COMPLETION.md`](../../../docs/specs/drafts/ENGINE_COMPLETION.md).

mod backend;
mod core_driver;
mod engine;
mod stepping;
mod time;

#[cfg(feature = "tokio")]
mod tokio;

pub use backend::{
    BoxTask, BoxTimer, BoxWork, BoxYield, Capabilities, EngineError, ExecutionBackend,
};
pub use engine::{Engine, EngineHandle};
pub use stepping::SteppingBackend;
pub use time::{EngineInstant, Interval, Timer};

#[cfg(feature = "tokio")]
pub use tokio::{TokioBackend, TokioConfig};
