//! Production authority trace capture for Lean replay.
//!
//! The trace is deliberately decision-level: ACL mutations, the allow/admit
//! predicates that drive service gates, and the production connection/stream/
//! session transitions. It is disabled by default and has one atomic check per
//! decision when disabled. Stream completion is not traced (see
//! `PRODUCTION_MAPPING.md`).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::access::Capability;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AuthorityEvent {
    Grant {
        peer: [u8; 32],
        caps: Option<BTreeSet<Capability>>,
        label: Option<String>,
        accepted: bool,
    },
    Revoke {
        peer: [u8; 32],
        caps: Option<BTreeSet<Capability>>,
        accepted: bool,
    },
    Drop {
        peer: [u8; 32],
        accepted: bool,
    },
    Allow {
        peer: [u8; 32],
        cap: Capability,
        allowed: bool,
    },
    Admit {
        peer: [u8; 32],
        admitted: bool,
    },
    Authorize {
        peer: [u8; 32],
        gate: Option<Capability>,
        allowed: bool,
    },
    Connect {
        slot: u32,
        peer: [u8; 32],
        gate: Option<Capability>,
        accepted: bool,
    },
    Disconnect {
        slot: u32,
    },
    OpenStream {
        slot: u32,
        conn: u32,
        cap: Capability,
        target: [u8; 32],
        accepted: bool,
    },
    StartStream {
        slot: u32,
        accepted: bool,
    },
    EffectStream {
        slot: u32,
        allowed: bool,
    },
    StartSession {
        slot: u32,
        peer: [u8; 32],
        cap: Capability,
        target: [u8; 32],
        accepted: bool,
    },
    EffectSession {
        slot: u32,
        allowed: bool,
    },
    ControlSession {
        slot: u32,
        allowed: bool,
    },
    CancelSession {
        slot: u32,
    },
    ReleaseSession {
        slot: u32,
    },
}

#[derive(Clone, Default)]
pub struct AuthorityTrace {
    enabled: Arc<AtomicBool>,
    events: Arc<Mutex<Vec<AuthorityEvent>>>,
}

impl AuthorityTrace {
    /// Clear prior events and start recording. Existing events are discarded.
    pub fn begin(&self) {
        self.events.lock().clear();
        self.enabled.store(true, Ordering::Release);
    }

    pub fn finish(&self) {
        self.enabled.store(false, Ordering::Release);
    }

    pub fn events(&self) -> Vec<AuthorityEvent> {
        self.events.lock().clone()
    }

    pub(crate) fn record(&self, event: AuthorityEvent) {
        if self.enabled.load(Ordering::Acquire) {
            self.events.lock().push(event);
        }
    }
}
