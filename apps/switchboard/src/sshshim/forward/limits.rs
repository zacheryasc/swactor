//! Forwarding resource limits and byte accounting (§6).
//!
//! Limits are per forwarding session, not per node: one invocation cannot
//! exhaust another's listener or stream budget. Counters are cheap atomics so
//! a test can assert byte-exact conformance without a diagnostic tap.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct Limits {
    /// Forward specifications accepted on one control stream.
    pub max_forwards: usize,
    /// Concurrent listeners a peer opens for remote forwarding.
    pub max_listeners: usize,
    /// Concurrent byte streams on one forwarding session.
    pub max_streams: usize,
    /// Control or stream silence before teardown. The session loop arms one
    /// audited wall-clock deadline per iteration and rearms it on any activity.
    pub idle: Duration,
    /// A single target dial, bounded by an audited wall-clock deadline. A
    /// timeout resets only that stream and increments the reset counter.
    pub dial_timeout: Duration,
    /// Payload copy buffer.
    pub buffer: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_forwards: 64,
            max_listeners: 64,
            max_streams: 256,
            idle: Duration::from_secs(300),
            dial_timeout: Duration::from_secs(10),
            buffer: crate::sshshim::forward::wire::MAX_DATA,
        }
    }
}

impl Limits {
    /// Tests and constrained embedders can shrink every budget without
    /// touching the production defaults.
    #[cfg(test)]
    pub fn tiny() -> Self {
        Self {
            max_forwards: 4,
            max_listeners: 2,
            max_streams: 4,
            idle: Duration::from_secs(30),
            dial_timeout: Duration::from_secs(1),
            buffer: 1024,
        }
    }
}

#[derive(Debug, Default)]
pub struct Counters {
    pub sessions: AtomicU64,
    pub listeners: AtomicU64,
    pub streams_opened: AtomicU64,
    pub streams_rejected: AtomicU64,
    pub resets: AtomicU64,
    pub bytes_from_client: AtomicU64,
    pub bytes_to_client: AtomicU64,
}

#[cfg(test)]
#[derive(Clone, Debug, Default)]
pub struct CounterSnapshot {
    pub sessions: u64,
    pub listeners: u64,
    pub streams_opened: u64,
    pub streams_rejected: u64,
    pub resets: u64,
    pub bytes_from_client: u64,
    pub bytes_to_client: u64,
}

impl Counters {
    #[cfg(test)]
    pub fn snapshot(&self) -> CounterSnapshot {
        CounterSnapshot {
            sessions: self.sessions.load(Ordering::Relaxed),
            listeners: self.listeners.load(Ordering::Relaxed),
            streams_opened: self.streams_opened.load(Ordering::Relaxed),
            streams_rejected: self.streams_rejected.load(Ordering::Relaxed),
            resets: self.resets.load(Ordering::Relaxed),
            bytes_from_client: self.bytes_from_client.load(Ordering::Relaxed),
            bytes_to_client: self.bytes_to_client.load(Ordering::Relaxed),
        }
    }
}

/// Shared active-stream budget. A permit represents one live forwarded socket
/// pair; dropping it releases the slot, including on task abort.
#[derive(Clone)]
pub(crate) struct StreamBudget {
    active: Arc<AtomicUsize>,
    max: usize,
    counters: Arc<Counters>,
}

pub(crate) struct StreamPermit {
    budget: StreamBudget,
}

impl StreamBudget {
    pub(crate) fn new(max: usize, counters: Arc<Counters>) -> Self {
        Self {
            active: Arc::new(AtomicUsize::new(0)),
            max,
            counters,
        }
    }

    pub(crate) fn try_acquire(&self) -> Option<StreamPermit> {
        let mut observed = self.active.load(Ordering::Acquire);
        loop {
            if observed >= self.max {
                self.counters
                    .streams_rejected
                    .fetch_add(1, Ordering::Relaxed);
                return None;
            }
            match self.active.compare_exchange_weak(
                observed,
                observed + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.counters.streams_opened.fetch_add(1, Ordering::Relaxed);
                    return Some(StreamPermit {
                        budget: self.clone(),
                    });
                }
                Err(current) => observed = current,
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn active(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }
}

impl Drop for StreamPermit {
    fn drop(&mut self) {
        self.budget.active.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Listener budget shared by all remote forwards of one control session.
#[derive(Clone)]
pub(crate) struct ListenerBudget {
    active: Arc<AtomicUsize>,
    max: usize,
}

pub(crate) struct ListenerPermit {
    budget: ListenerBudget,
}

impl ListenerBudget {
    pub(crate) fn new(max: usize) -> Self {
        Self {
            active: Arc::new(AtomicUsize::new(0)),
            max,
        }
    }

    pub(crate) fn try_acquire(&self) -> Option<ListenerPermit> {
        let mut observed = self.active.load(Ordering::Acquire);
        loop {
            if observed >= self.max {
                return None;
            }
            match self.active.compare_exchange_weak(
                observed,
                observed + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(ListenerPermit {
                        budget: self.clone(),
                    });
                }
                Err(current) => observed = current,
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn active(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }
}

impl Drop for ListenerPermit {
    fn drop(&mut self) {
        self.budget.active.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_budget_never_oversubscribes_and_releases_on_drop() {
        let counters = Arc::new(Counters::default());
        let budget = StreamBudget::new(2, counters.clone());
        let first = budget.try_acquire().unwrap();
        let second = budget.try_acquire().unwrap();
        assert!(budget.try_acquire().is_none());
        assert_eq!(budget.active(), 2);
        assert_eq!(counters.snapshot().streams_opened, 2);
        assert_eq!(counters.snapshot().streams_rejected, 1);
        drop(first);
        assert_eq!(budget.active(), 1);
        let third = budget.try_acquire().unwrap();
        assert_eq!(budget.active(), 2);
        drop((second, third));
        assert_eq!(budget.active(), 0);
    }

    #[test]
    fn listener_budget_stops_at_the_limit() {
        let budget = ListenerBudget::new(1);
        let permit = budget.try_acquire().unwrap();
        assert!(budget.try_acquire().is_none());
        drop(permit);
        assert!(budget.try_acquire().is_some());
    }

    #[test]
    fn counters_snapshot_is_consistent() {
        let counters = Counters::default();
        counters.bytes_from_client.store(17, Ordering::Relaxed);
        counters.bytes_to_client.store(3, Ordering::Relaxed);
        counters.resets.store(1, Ordering::Relaxed);
        let snapshot = counters.snapshot();
        assert_eq!(snapshot.bytes_from_client, 17);
        assert_eq!(snapshot.bytes_to_client, 3);
        assert_eq!(snapshot.resets, 1);
    }
}
