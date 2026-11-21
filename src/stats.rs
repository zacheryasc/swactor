use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crossbeam_queue::ArrayQueue;

use crate::actor::ActorAddress;

const TICK_BUFFER_CAP: usize = 1024;
const TICK_HISTOGRAM_BUCKETS: usize = 32;

/// Timing data for one tick_once invocation.
#[derive(Debug, Clone, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TickTiming {
    /// Microseconds spent in each of the 6 phases.
    pub phase_us: [u64; 6],
    /// Total messages processed this tick.
    pub messages_processed: usize,
    /// Whether any work was done this tick.
    pub did_work: bool,
}

/// Per-worker stats published via atomics. Readable from any thread.
pub struct WorkerStats {
    pub num_actors: AtomicUsize,
    pub total_mailbox_depth: AtomicUsize,
    pub messages_processed: AtomicU64,
    // Message routing counters
    pub local_sends: AtomicU64,
    pub inbox_sends: AtomicU64,
    // Error counters
    pub type_mismatches: AtomicU64,
    pub panics: AtomicU64,
    /// Number of actors gracefully stopped via `ctx.stop_self()` or `Runtime::stop_actor()`.
    pub stops: AtomicU64,
    /// Total worker passes, including idle passes.
    pub ticks: AtomicU64,
    /// Worker passes that performed work.
    pub busy_ticks: AtomicU64,
    /// Actors visited by `tick_all` across busy passes.
    pub actors_visited: AtomicU64,
    /// Actors whose mailbox was non-empty when visited.
    pub actors_active: AtomicU64,
    /// Sum and sample count for mailbox depth (busy passes).
    pub mailbox_depth_sum: AtomicU64,
    pub mailbox_depth_samples: AtomicU64,
    pub mailbox_depth_max: AtomicUsize,
    /// Sum and sample count for transfer depth (all passes).
    pub transfer_depth_sum: AtomicU64,
    pub transfer_depth_samples: AtomicU64,
    pub transfer_depth_max: AtomicUsize,
    pub transfer_overflow_max: AtomicUsize,
    pub spawn_depth_max: AtomicUsize,
    pub admin_depth_max: AtomicUsize,
    /// Tick duration sum, count, and log-bucket histogram.
    pub tick_ns_sum: AtomicU64,
    pub tick_ns_count: AtomicU64,
    tick_histogram: [AtomicU64; TICK_HISTOGRAM_BUCKETS],
    /// Time spent publishing actor stats to the observer.
    pub stats_hook_ns: AtomicU64,
    pub stats_hook_calls: AtomicU64,
    // Tick timing ring buffer (last N ticks, lock-free)
    tick_timings: ArrayQueue<TickTiming>,
}

impl Default for WorkerStats {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkerStats {
    pub fn new() -> Self {
        Self {
            num_actors: AtomicUsize::new(0),
            total_mailbox_depth: AtomicUsize::new(0),
            messages_processed: AtomicU64::new(0),
            local_sends: AtomicU64::new(0),
            inbox_sends: AtomicU64::new(0),
            type_mismatches: AtomicU64::new(0),
            panics: AtomicU64::new(0),
            stops: AtomicU64::new(0),
            ticks: AtomicU64::new(0),
            busy_ticks: AtomicU64::new(0),
            actors_visited: AtomicU64::new(0),
            actors_active: AtomicU64::new(0),
            mailbox_depth_sum: AtomicU64::new(0),
            mailbox_depth_samples: AtomicU64::new(0),
            mailbox_depth_max: AtomicUsize::new(0),
            transfer_depth_sum: AtomicU64::new(0),
            transfer_depth_samples: AtomicU64::new(0),
            transfer_depth_max: AtomicUsize::new(0),
            transfer_overflow_max: AtomicUsize::new(0),
            spawn_depth_max: AtomicUsize::new(0),
            admin_depth_max: AtomicUsize::new(0),
            tick_ns_sum: AtomicU64::new(0),
            tick_ns_count: AtomicU64::new(0),
            tick_histogram: std::array::from_fn(|_| AtomicU64::new(0)),
            stats_hook_ns: AtomicU64::new(0),
            stats_hook_calls: AtomicU64::new(0),
            tick_timings: ArrayQueue::new(TICK_BUFFER_CAP),
        }
    }

    pub fn push_tick_timing(&self, timing: TickTiming) {
        if let Err(rejected) = self.tick_timings.push(timing) {
            // Ring full — drop oldest, then retry (best-effort for stats)
            let _ = self.tick_timings.pop();
            let _ = self.tick_timings.push(rejected);
        }
    }

    /// Returns a snapshot of recent tick timings (drains the buffer).
    pub fn drain_tick_timings(&self) -> Vec<TickTiming> {
        let mut out = Vec::new();
        while let Some(t) = self.tick_timings.pop() {
            out.push(t);
        }
        out
    }

    pub(crate) fn record_queue_depths(
        &self,
        transfer: usize,
        transfer_overflow: usize,
        spawn: usize,
        admin: usize,
    ) {
        self.transfer_depth_sum
            .fetch_add(transfer as u64, Ordering::Relaxed);
        self.transfer_depth_samples.fetch_add(1, Ordering::Relaxed);
        self.transfer_depth_max
            .fetch_max(transfer, Ordering::Relaxed);
        self.transfer_overflow_max
            .fetch_max(transfer_overflow, Ordering::Relaxed);
        self.spawn_depth_max.fetch_max(spawn, Ordering::Relaxed);
        self.admin_depth_max.fetch_max(admin, Ordering::Relaxed);
    }

    pub(crate) fn record_mailbox_depth(&self, depth: usize) {
        self.mailbox_depth_sum
            .fetch_add(depth as u64, Ordering::Relaxed);
        self.mailbox_depth_samples.fetch_add(1, Ordering::Relaxed);
        self.mailbox_depth_max.fetch_max(depth, Ordering::Relaxed);
    }

    pub(crate) fn record_actors(&self, visited: usize, active: usize) {
        self.actors_visited
            .fetch_add(visited as u64, Ordering::Relaxed);
        self.actors_active
            .fetch_add(active as u64, Ordering::Relaxed);
    }

    pub(crate) fn record_tick_duration(&self, duration_ns: u64) {
        self.tick_ns_sum.fetch_add(duration_ns, Ordering::Relaxed);
        self.tick_ns_count.fetch_add(1, Ordering::Relaxed);
        self.tick_histogram[tick_bucket(duration_ns)].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_stats_hook(&self, duration_ns: u64) {
        self.stats_hook_ns.fetch_add(duration_ns, Ordering::Relaxed);
        self.stats_hook_calls.fetch_add(1, Ordering::Relaxed);
    }

    /// Create an aggregate performance snapshot for this worker.
    pub(crate) fn aggregate(&self, id: usize) -> WorkerAggregate {
        let tick_count = self.tick_ns_count.load(Ordering::Relaxed);
        let tick_sum = self.tick_ns_sum.load(Ordering::Relaxed);
        let mailbox_samples = self.mailbox_depth_samples.load(Ordering::Relaxed);
        let transfer_samples = self.transfer_depth_samples.load(Ordering::Relaxed);
        let hook_calls = self.stats_hook_calls.load(Ordering::Relaxed);
        WorkerAggregate {
            worker_id: id,
            ticks: self.ticks.load(Ordering::Relaxed),
            busy_ticks: self.busy_ticks.load(Ordering::Relaxed),
            messages_processed: self.messages_processed.load(Ordering::Relaxed),
            actors_visited: self.actors_visited.load(Ordering::Relaxed),
            actors_active: self.actors_active.load(Ordering::Relaxed),
            mailbox_depth_mean: mean(
                self.mailbox_depth_sum.load(Ordering::Relaxed),
                mailbox_samples,
            ),
            mailbox_depth_max: self.mailbox_depth_max.load(Ordering::Relaxed),
            transfer_depth_mean: mean(
                self.transfer_depth_sum.load(Ordering::Relaxed),
                transfer_samples,
            ),
            transfer_depth_max: self.transfer_depth_max.load(Ordering::Relaxed),
            transfer_overflow_max: self.transfer_overflow_max.load(Ordering::Relaxed),
            spawn_depth_max: self.spawn_depth_max.load(Ordering::Relaxed),
            admin_depth_max: self.admin_depth_max.load(Ordering::Relaxed),
            tick_ns_sum: tick_sum,
            timed_ticks: tick_count,
            tick_histogram: self
                .tick_histogram
                .iter()
                .map(|hits| hits.load(Ordering::Relaxed))
                .collect(),
            tick_mean_ns: mean(tick_sum, tick_count),
            tick_p95_ns: self.tick_percentile(tick_count, 95),
            stats_hook_ns: self.stats_hook_ns.load(Ordering::Relaxed),
            stats_hook_calls: hook_calls,
            stats_hook_mean_ns: mean(self.stats_hook_ns.load(Ordering::Relaxed), hook_calls),
        }
    }

    fn tick_percentile(&self, count: u64, percentile: u64) -> u64 {
        if count == 0 {
            return 0;
        }
        let target = count.saturating_mul(percentile).div_ceil(100);
        let mut seen = 0_u64;
        for (bucket, hits) in self.tick_histogram.iter().enumerate() {
            seen = seen.saturating_add(hits.load(Ordering::Relaxed));
            if seen >= target {
                return tick_bucket_upper_ns(bucket);
            }
        }
        tick_bucket_upper_ns(TICK_HISTOGRAM_BUCKETS - 1)
    }

    /// Create a point-in-time snapshot as a [`WorkerInfo`].
    pub fn snapshot(&self, id: usize) -> WorkerInfo {
        use std::sync::atomic::Ordering::Relaxed;
        WorkerInfo {
            id,
            num_actors: self.num_actors.load(Relaxed),
            mailbox_depth: self.total_mailbox_depth.load(Relaxed),
            messages_processed: self.messages_processed.load(Relaxed),
            local_sends: self.local_sends.load(Relaxed),
            inbox_sends: self.inbox_sends.load(Relaxed),
            type_mismatches: self.type_mismatches.load(Relaxed),
            panics: self.panics.load(Relaxed),
            stops: self.stops.load(Relaxed),
        }
    }
}

/// Snapshot of per-worker state.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct WorkerInfo {
    pub id: usize,
    pub num_actors: usize,
    pub mailbox_depth: usize,
    pub messages_processed: u64,
    pub local_sends: u64,
    pub inbox_sends: u64,
    pub type_mismatches: u64,
    pub panics: u64,
    pub stops: u64,
}

/// Aggregate performance counters for one worker.
///
/// Unlike [`WorkerInfo`], these are sampled without draining the tick-timing
/// ring and are intended for run-level performance snapshots.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct WorkerAggregate {
    pub worker_id: usize,
    pub ticks: u64,
    pub busy_ticks: u64,
    pub messages_processed: u64,
    pub actors_visited: u64,
    pub actors_active: u64,
    pub mailbox_depth_mean: u64,
    pub mailbox_depth_max: usize,
    pub transfer_depth_mean: u64,
    pub transfer_depth_max: usize,
    pub transfer_overflow_max: usize,
    pub spawn_depth_max: usize,
    pub admin_depth_max: usize,
    pub tick_ns_sum: u64,
    /// Ticks that contributed a duration sample. Fast-idle ticks are excluded,
    /// so `timed_ticks <= ticks` and `tick_histogram` sums to this value.
    pub timed_ticks: u64,
    pub tick_histogram: Vec<u64>,
    /// Mean duration over timed ticks only (not all `ticks`).
    pub tick_mean_ns: u64,
    /// p95 duration over timed ticks only (not all `ticks`).
    pub tick_p95_ns: u64,
    pub stats_hook_ns: u64,
    pub stats_hook_calls: u64,
    pub stats_hook_mean_ns: u64,
}

/// Aggregate runtime performance snapshot across all workers.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RuntimeMetrics {
    pub num_workers: usize,
    pub workers: Vec<WorkerAggregate>,
}

/// Why a worker is publishing a complete in-memory snapshot to its observer.
///
/// The reason lets observers emit sparse activity without losing immediate
/// lifecycle changes or periodic recovery censuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatsSnapshotKind {
    pub activity: bool,
    pub census: bool,
}

impl StatsSnapshotKind {
    pub const VITAL: Self = Self {
        activity: false,
        census: false,
    };
    pub const ACTIVITY: Self = Self {
        activity: true,
        census: false,
    };
    pub const CENSUS: Self = Self {
        activity: false,
        census: true,
    };
    pub const ACTIVITY_AND_CENSUS: Self = Self {
        activity: true,
        census: true,
    };
}

/// Snapshot of one actor transferred from worker to observer (not serialized).
pub struct ActorSnapshot {
    pub address: ActorAddress,
    pub mailbox_depth: usize,
    pub mailbox_max_depth: usize,
    pub last_msg_type: Option<&'static str>,
    pub actor_type: Option<&'static str>,
    pub message_type: Option<&'static str>,
    pub messages_processed: u64,
    pub poisoned: bool,
    /// Per-message-type counts, sorted descending by count.
    pub message_type_counts: Vec<(&'static str, u64)>,
}

/// Observer hook called with rate-limited, worker-owned actor snapshots.
///
/// The runtime stores no observer state. Snapshots are ephemeral and borrowed;
/// observers copy only what they retain.
pub trait StatsHook: Send + Sync {
    /// Called for immediate vital changes, activity sampling, periodic census,
    /// or a combined activity/census deadline.
    ///
    /// `worker_id` is the index of the worker (0..num_workers).
    fn on_snapshot(&self, worker_id: usize, snapshots: &[ActorSnapshot], kind: StatsSnapshotKind);
}

/// Per-actor runtime stats.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ActorInfo {
    pub address: ActorAddress,
    pub worker_id: usize,
    pub mailbox_depth: usize,
    /// Rust type name of the last message this actor successfully handled.
    #[cfg_attr(feature = "serde", serde(default))]
    pub last_msg_type: Option<String>,
    /// Total messages successfully processed by this actor.
    #[cfg_attr(feature = "serde", serde(default))]
    pub messages_processed: u64,
    /// Whether the actor has panicked and is no longer processing messages.
    #[cfg_attr(feature = "serde", serde(default))]
    pub poisoned: bool,
    /// Human-readable name from the name registry (if registered).
    #[cfg_attr(feature = "serde", serde(default))]
    pub name: Option<String>,
    /// Per-message-type counts, sorted descending by count. Top 32 types.
    #[cfg_attr(feature = "serde", serde(default))]
    pub message_type_counts: Vec<(String, u64)>,
}

/// Snapshot of overall runtime state.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RuntimeStats {
    pub num_workers: usize,
    /// Milliseconds since the runtime was created.
    #[cfg_attr(feature = "serde", serde(default))]
    pub uptime_ms: u64,
    /// Each entry is (address, worker_id).
    pub actors: Vec<(ActorAddress, usize)>,
    pub workers: Vec<WorkerInfo>,
    /// Per-actor detail including mailbox depth.
    pub actor_details: Vec<ActorInfo>,
    /// Recent tick timings per worker (index = worker id).
    pub tick_timings: Vec<Vec<TickTiming>>,
}

fn mean(sum: u64, count: u64) -> u64 {
    sum.checked_div(count).unwrap_or(0)
}

fn tick_bucket(duration_ns: u64) -> usize {
    if duration_ns == 0 {
        0
    } else {
        (63 - duration_ns.leading_zeros() as usize).min(TICK_HISTOGRAM_BUCKETS - 1)
    }
}

fn tick_bucket_upper_ns(bucket: usize) -> u64 {
    1_u64 << (bucket + 1).min(63)
}
