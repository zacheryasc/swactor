//! Diagnostic observation of the runtime's internal core transitions.
//!
//! This is a test-facing seam (D1): it exposes the transition vocabulary the
//! actor-core model in `verification/actor-core` talks about, without changing
//! runtime behavior. Events are only produced when a [`CoreTraceHook`] is
//! installed via [`Runtime::set_core_trace_hook`](crate::runtime::Runtime::set_core_trace_hook).
//!
//! # Trace handles
//!
//! The Lean model identifies messages by an `OccId` allocated at admission.
//! The runtime does not carry such an identifier through mailboxes, envelopes,
//! or inbox channels. Events that have an occurrence id in the model instead
//! carry a [`TraceId`]: a monotonically increasing, trace-local sequence
//! number. It is a handle for ordering and log correlation, **not** a model
//! occurrence id — the id on an `Admit` event does not identify later
//! `Deliver`/`Begin`/`EndOk` events for the same message.
//!
//! # Fields
//!
//! Addresses are the real [`ActorAddress`] values used by the runtime. Message
//! type names are available only at typed boundaries or from actor metadata:
//!
//! * `Admit` carries the concrete type of the typed send.
//! * `Deliver` carries the destination actor's declared incoming type, or the
//!   inbox's message type.
//! * `Begin`/`EndOk` carry the actor's declared incoming type / the type the
//!   handler actually consumed.
//! * `Mismatch` and inbox `Drop` carry the expected type; the runtime cannot
//!   recover the erased actual type name.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::actor::{ActorAddress, StopReason};
use crate::runtime::RuntimeShared;

/// A trace-local sequence handle for an occurrence-bearing event.
///
/// See the [module documentation](self) for why this is not a model `OccId`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TraceId(pub u64);

/// Why the runtime discarded a message instead of enqueueing it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DropReason {
    /// The destination actor was not present in the owning worker's pool.
    NoSuchActor,
    /// The destination inbox expects a different message type.
    TypeMismatch,
}

/// One observable core transition.
///
/// Variant names match the Lean action names in
/// `verification/actor-core/Spec.lean`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoreTraceEvent {
    /// A typed send was accepted for routing (actor or inbox target).
    Admit {
        id: TraceId,
        target: ActorAddress,
        message_type: Option<&'static str>,
    },
    /// A message entered an actor mailbox or was accepted by an inbox.
    Deliver {
        id: TraceId,
        target: ActorAddress,
        message_type: Option<&'static str>,
    },
    /// A message was discarded instead of being delivered.
    Drop {
        id: TraceId,
        target: ActorAddress,
        message_type: Option<&'static str>,
        reason: DropReason,
    },
    /// An actor handler is about to run for the message.
    Begin {
        id: TraceId,
        actor: ActorAddress,
        message_type: Option<&'static str>,
    },
    /// An actor handler returned normally.
    EndOk {
        id: TraceId,
        actor: ActorAddress,
        message_type: Option<&'static str>,
    },
    /// An actor handler panicked.
    EndPanic { id: TraceId, actor: ActorAddress },
    /// The delivered message did not match the actor's incoming type.
    Mismatch {
        id: TraceId,
        actor: ActorAddress,
        expected_message_type: Option<&'static str>,
    },
    /// An external inbox yielded a message to its receiver.
    Recv {
        id: TraceId,
        inbox: ActorAddress,
        message_type: Option<&'static str>,
    },
    /// An external inbox was dropped/closed.
    CloseInbox { inbox: ActorAddress },
    /// An actor's `on_start` hook is about to run for the first time.
    Start { actor: ActorAddress },
    /// An actor transitioned to stopping.
    Stop {
        actor: ActorAddress,
        reason: StopReason,
    },
    /// A stopped or poisoned actor was removed from its worker.
    Cleanup {
        actor: ActorAddress,
        reason: StopReason,
    },
    /// An actor was suspended.
    Suspend { actor: ActorAddress },
    /// A suspended actor was resumed.
    Resume { actor: ActorAddress },
}

/// Receives every enabled [`CoreTraceEvent`].
///
/// Hooks run synchronously on the emitting thread. They must not block or call
/// back into the same runtime in a way that re-enters an emission path, and the
/// runtime never calls them while holding an internal lock.
pub trait CoreTraceHook: Send + Sync {
    fn on_core_event(&self, event: &CoreTraceEvent);
}

/// Cheap view of the runtime's trace hook used on emission paths.
///
/// Constructing it loads the `OnceLock` once per worker pass; when no hook is
/// installed every emission method is a no-op and allocates or formats nothing.
#[derive(Clone, Copy)]
pub(crate) struct TraceCtx<'a> {
    hook: Option<&'a dyn CoreTraceHook>,
    seq: &'a AtomicU64,
}

impl<'a> TraceCtx<'a> {
    pub(crate) fn from_shared(shared: &'a RuntimeShared) -> Self {
        Self {
            hook: shared.core_trace_hook.get().map(Arc::as_ref),
            seq: &shared.trace_seq,
        }
    }

    #[inline]
    pub(crate) fn enabled(&self) -> bool {
        self.hook.is_some()
    }

    #[inline]
    fn next_id(&self) -> TraceId {
        TraceId(self.seq.fetch_add(1, Ordering::Relaxed))
    }

    #[inline]
    fn with_id(&self, event: impl FnOnce(TraceId) -> CoreTraceEvent) {
        if let Some(hook) = self.hook {
            let event = event(self.next_id());
            hook.on_core_event(&event);
        }
    }

    #[inline]
    pub(crate) fn emit(&self, event: CoreTraceEvent) {
        if let Some(hook) = self.hook {
            hook.on_core_event(&event);
        }
    }

    pub(crate) fn emit_admit(&self, target: ActorAddress, message_type: Option<&'static str>) {
        self.with_id(|id| CoreTraceEvent::Admit {
            id,
            target,
            message_type,
        });
    }

    pub(crate) fn emit_deliver(&self, target: ActorAddress, message_type: Option<&'static str>) {
        self.with_id(|id| CoreTraceEvent::Deliver {
            id,
            target,
            message_type,
        });
    }

    pub(crate) fn emit_drop(
        &self,
        target: ActorAddress,
        message_type: Option<&'static str>,
        reason: DropReason,
    ) {
        self.with_id(|id| CoreTraceEvent::Drop {
            id,
            target,
            message_type,
            reason,
        });
    }

    pub(crate) fn emit_begin(&self, actor: ActorAddress, message_type: Option<&'static str>) {
        self.with_id(|id| CoreTraceEvent::Begin {
            id,
            actor,
            message_type,
        });
    }

    pub(crate) fn emit_end_ok(&self, actor: ActorAddress, message_type: Option<&'static str>) {
        self.with_id(|id| CoreTraceEvent::EndOk {
            id,
            actor,
            message_type,
        });
    }

    pub(crate) fn emit_end_panic(&self, actor: ActorAddress) {
        self.with_id(|id| CoreTraceEvent::EndPanic { id, actor });
    }

    pub(crate) fn emit_mismatch(
        &self,
        actor: ActorAddress,
        expected_message_type: Option<&'static str>,
    ) {
        self.with_id(|id| CoreTraceEvent::Mismatch {
            id,
            actor,
            expected_message_type,
        });
    }

    pub(crate) fn emit_recv(&self, inbox: ActorAddress, message_type: Option<&'static str>) {
        self.with_id(|id| CoreTraceEvent::Recv {
            id,
            inbox,
            message_type,
        });
    }

    pub(crate) fn emit_close_inbox(&self, inbox: ActorAddress) {
        if self.hook.is_some() {
            self.emit(CoreTraceEvent::CloseInbox { inbox });
        }
    }

    pub(crate) fn emit_start(&self, actor: ActorAddress) {
        if self.hook.is_some() {
            self.emit(CoreTraceEvent::Start { actor });
        }
    }

    pub(crate) fn emit_stop(&self, actor: ActorAddress, reason: StopReason) {
        if self.hook.is_some() {
            self.emit(CoreTraceEvent::Stop { actor, reason });
        }
    }

    pub(crate) fn emit_cleanup(&self, actor: ActorAddress, reason: StopReason) {
        if self.hook.is_some() {
            self.emit(CoreTraceEvent::Cleanup { actor, reason });
        }
    }

    pub(crate) fn emit_suspend(&self, actor: ActorAddress) {
        if self.hook.is_some() {
            self.emit(CoreTraceEvent::Suspend { actor });
        }
    }

    pub(crate) fn emit_resume(&self, actor: ActorAddress) {
        if self.hook.is_some() {
            self.emit(CoreTraceEvent::Resume { actor });
        }
    }
}
