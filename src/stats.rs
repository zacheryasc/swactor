use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crate::Instant;

use crossbeam_queue::ArrayQueue;

use crate::actor::ActorAddress;

const TICK_BUFFER_CAP: usize = 1024;
pub const HISTOGRAM_BUCKETS: usize = 64;

/// Instrumentation shared by runtime workers and their engine.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum MetricsLevel {
    Off,
    #[default]
    Basic,
    Detailed,
}

impl MetricsLevel {
    pub fn label(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Basic => "basic",
            Self::Detailed => "detailed",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetricsState {
    pub level: MetricsLevel,
    pub generation: u64,
}

/// Level and generation change atomically, including transitions through Off.
pub struct MetricsControl {
    state: AtomicU64,
    origin: Instant,
}

impl Default for MetricsControl {
    fn default() -> Self {
        Self {
            state: AtomicU64::new(1),
            origin: Instant::now(),
        }
    }
}

impl MetricsControl {
    pub fn state(&self) -> MetricsState {
        Self::decode(self.state.load(Ordering::Acquire))
    }

    fn decode(state: u64) -> MetricsState {
        MetricsState {
            level: match state & 3 {
                0 => MetricsLevel::Off,
                1 => MetricsLevel::Basic,
                _ => MetricsLevel::Detailed,
            },
            generation: state >> 2,
        }
    }

    pub fn level(&self) -> MetricsLevel {
        self.state().level
    }

    pub fn generation(&self) -> u64 {
        self.state().generation
    }

    pub fn set_level(&self, level: MetricsLevel) -> MetricsLevel {
        let mut previous = self.state.load(Ordering::Acquire);
        loop {
            let old = Self::decode(previous);
            if old.level == level {
                return old.level;
            }
            let next = ((old.generation + 1) << 2) | level as u64;
            match self.state.compare_exchange_weak(
                previous,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return old.level,
                Err(actual) => previous = actual,
            }
        }
    }

    pub fn enabled(&self) -> bool {
        self.level() != MetricsLevel::Off
    }

    /// Returns a generation without reading a clock.
    pub fn detailed_generation(&self) -> Option<u64> {
        let state = self.state();
        (state.level == MetricsLevel::Detailed).then_some(state.generation)
    }

    pub fn is_detailed_generation(&self, generation: u64) -> bool {
        self.detailed_generation() == Some(generation)
    }

    /// Snapshot-time clock, relative to this runtime's construction.
    pub fn capture_ns(&self) -> u64 {
        self.origin.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
    }

    pub(crate) fn start_timing(&self) -> Option<(u64, Instant)> {
        self.detailed_generation()
            .map(|generation| (generation, Instant::now()))
    }
}

/// Cumulative fixed-bucket nanosecond distribution. Bucket zero is [0, 1],
/// bucket i is (2^(i-1), 2^i], and the final bucket has no finite upper bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct HistogramSnapshot {
    pub count: u64,
    pub sum_ns: u64,
    #[cfg_attr(feature = "serde", serde(with = "histogram_serde"))]
    pub buckets: [u64; HISTOGRAM_BUCKETS],
}

impl Default for HistogramSnapshot {
    fn default() -> Self {
        Self {
            count: 0,
            sum_ns: 0,
            buckets: [0; HISTOGRAM_BUCKETS],
        }
    }
}

impl HistogramSnapshot {
    /// Returns bucket bounds, never an interpolated duration.
    pub fn percentile_bounds(&self, percentile: u8) -> Option<(u64, Option<u64>)> {
        let index = self.percentile_bucket(percentile)?;
        let lower = if index == 0 {
            0
        } else {
            (1_u64 << (index - 1)) + 1
        };
        let upper = (index < HISTOGRAM_BUCKETS - 1).then(|| tick_bucket_upper_ns(index));
        Some((lower, upper))
    }

    fn percentile_bucket(&self, percentile: u8) -> Option<usize> {
        if self.count == 0 {
            return None;
        }
        let rank = (u128::from(self.count) * u128::from(percentile.min(100)))
            .div_ceil(100)
            .max(1) as u64;
        let mut seen = 0_u64;
        self.buckets.iter().position(|&hits| {
            seen = seen.saturating_add(hits);
            seen >= rank
        })
    }
}

#[cfg(feature = "serde")]
mod histogram_serde {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(buckets: &[u64; 64], serializer: S) -> Result<S::Ok, S::Error> {
        buckets.as_slice().serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<[u64; 64], D::Error> {
        Vec::<u64>::deserialize(deserializer)?
            .try_into()
            .map_err(|_| serde::de::Error::custom("expected 64 histogram buckets"))
    }
}

/// Fixed storage, allocated with its owner rather than on the recording path.
pub struct DurationHistogram {
    count: AtomicU64,
    sum_ns: AtomicU64,
    buckets: [AtomicU64; HISTOGRAM_BUCKETS],
}

impl Default for DurationHistogram {
    fn default() -> Self {
        Self {
            count: AtomicU64::new(0),
            sum_ns: AtomicU64::new(0),
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

impl DurationHistogram {
    pub fn record(&self, duration_ns: u64) {
        self.buckets[duration_bucket(duration_ns)].fetch_add(1, Ordering::Relaxed);
        self.sum_ns.fetch_add(duration_ns, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> HistogramSnapshot {
        HistogramSnapshot {
            count: self.count.load(Ordering::Relaxed),
            sum_ns: self.sum_ns.load(Ordering::Relaxed),
            buckets: std::array::from_fn(|index| self.buckets[index].load(Ordering::Relaxed)),
        }
    }
}

fn duration_bucket(duration_ns: u64) -> usize {
    if duration_ns <= 1 {
        0
    } else {
        (64 - (duration_ns - 1).leading_zeros() as usize).min(HISTOGRAM_BUCKETS - 1)
    }
}

/// Timing data for one tick_once invocation.
#[derive(Debug, Clone, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TickTiming {
    /// Recording generation; recent consumers discard samples from older levels.
    pub generation: u64,
    /// Microseconds spent in each of the 6 phases.
    pub phase_us: [u64; 6],
    /// Total messages processed this tick.
    pub messages_processed: usize,
    /// Whether any work was done this tick.
    pub did_work: bool,
}

/// Per-worker stats published via atomics. Readable from any thread.
pub struct WorkerStats {
    pub(crate) control: Arc<MetricsControl>,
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
    tick_histogram: [AtomicU64; HISTOGRAM_BUCKETS],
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
        Self::with_control(Arc::new(MetricsControl::default()))
    }

    pub(crate) fn with_control(control: Arc<MetricsControl>) -> Self {
        Self {
            control,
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
        if !self.control.is_detailed_generation(timing.generation) {
            return;
        }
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
            if self.control.is_detailed_generation(t.generation) {
                out.push(t);
            }
        }
        out
    }

    pub(crate) fn count(&self, counter: &AtomicU64, amount: u64) {
        if self.control.enabled() {
            counter.fetch_add(amount, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_queue_depths(
        &self,
        transfer: usize,
        transfer_overflow: usize,
        spawn: usize,
        admin: usize,
    ) {
        if !self.control.enabled() {
            return;
        }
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
        if !self.control.enabled() {
            return;
        }
        self.mailbox_depth_sum
            .fetch_add(depth as u64, Ordering::Relaxed);
        self.mailbox_depth_samples.fetch_add(1, Ordering::Relaxed);
        self.mailbox_depth_max.fetch_max(depth, Ordering::Relaxed);
    }

    pub(crate) fn record_actors(&self, visited: usize, active: usize) {
        if !self.control.enabled() {
            return;
        }
        self.actors_visited
            .fetch_add(visited as u64, Ordering::Relaxed);
        self.actors_active
            .fetch_add(active as u64, Ordering::Relaxed);
    }

    pub(crate) fn record_tick_duration(&self, generation: u64, duration_ns: u64) {
        if !self.control.is_detailed_generation(generation) {
            return;
        }
        self.tick_ns_sum.fetch_add(duration_ns, Ordering::Relaxed);
        self.tick_ns_count.fetch_add(1, Ordering::Relaxed);
        self.tick_histogram[duration_bucket(duration_ns)].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_stats_hook(&self, started: Option<(u64, Instant)>) {
        if let (Some((generation, started)), Some((end_generation, ended))) =
            (started, started.and_then(|_| self.control.start_timing()))
            && generation == end_generation
            && self.control.is_detailed_generation(generation)
        {
            self.stats_hook_ns.fetch_add(
                ended.duration_since(started).as_nanos() as u64,
                Ordering::Relaxed,
            );
            self.stats_hook_calls.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Create an aggregate performance snapshot for this worker.
    pub(crate) fn aggregate(&self, id: usize) -> WorkerAggregate {
        let tick_count = self.tick_ns_count.load(Ordering::Relaxed);
        let tick_sum = self.tick_ns_sum.load(Ordering::Relaxed);
        let mailbox_samples = self.mailbox_depth_samples.load(Ordering::Relaxed);
        let transfer_samples = self.transfer_depth_samples.load(Ordering::Relaxed);
        let hook_calls = self.stats_hook_calls.load(Ordering::Relaxed);
        let tick = HistogramSnapshot {
            count: tick_count,
            sum_ns: tick_sum,
            buckets: std::array::from_fn(|index| {
                self.tick_histogram[index].load(Ordering::Relaxed)
            }),
        };
        let tick_p95_ns = if tick_count == 0 {
            0
        } else {
            tick_bucket_upper_ns(tick.percentile_bucket(95).unwrap_or(HISTOGRAM_BUCKETS - 1))
        };
        WorkerAggregate {
            worker_id: id,
            ticks: self.ticks.load(Ordering::Relaxed),
            busy_ticks: self.busy_ticks.load(Ordering::Relaxed),
            messages_processed: self.messages_processed.load(Ordering::Relaxed),
            local_sends: self.local_sends.load(Ordering::Relaxed),
            inbox_sends: self.inbox_sends.load(Ordering::Relaxed),
            type_mismatches: self.type_mismatches.load(Ordering::Relaxed),
            panics: self.panics.load(Ordering::Relaxed),
            stops: self.stops.load(Ordering::Relaxed),
            actors_visited: self.actors_visited.load(Ordering::Relaxed),
            actors_active: self.actors_active.load(Ordering::Relaxed),
            mailbox_depth_sum: self.mailbox_depth_sum.load(Ordering::Relaxed),
            mailbox_depth_samples: mailbox_samples,
            mailbox_depth_mean: mean(
                self.mailbox_depth_sum.load(Ordering::Relaxed),
                mailbox_samples,
            ),
            mailbox_depth_max: self.mailbox_depth_max.load(Ordering::Relaxed),
            transfer_depth_sum: self.transfer_depth_sum.load(Ordering::Relaxed),
            transfer_depth_samples: transfer_samples,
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
            tick,
            tick_histogram: tick.buckets.to_vec(),
            tick_mean_ns: mean(tick_sum, tick_count),
            tick_p95_ns,
            stats_hook_ns: self.stats_hook_ns.load(Ordering::Relaxed),
            stats_hook_calls: hook_calls,
            stats_hook_mean_ns: mean(self.stats_hook_ns.load(Ordering::Relaxed), hook_calls),
        }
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
    pub local_sends: u64,
    pub inbox_sends: u64,
    pub type_mismatches: u64,
    pub panics: u64,
    pub stops: u64,
    pub actors_visited: u64,
    pub actors_active: u64,
    pub mailbox_depth_sum: u64,
    pub mailbox_depth_samples: u64,
    pub mailbox_depth_mean: u64,
    pub mailbox_depth_max: usize,
    pub transfer_depth_sum: u64,
    pub transfer_depth_samples: u64,
    pub transfer_depth_mean: u64,
    pub transfer_depth_max: usize,
    pub transfer_overflow_max: usize,
    pub spawn_depth_max: usize,
    pub admin_depth_max: usize,
    pub tick_ns_sum: u64,
    pub tick: HistogramSnapshot,
    /// Ticks that contributed a duration sample. Fast-idle ticks are excluded,
    /// so `timed_ticks <= ticks` and `tick_histogram` sums to this value.
    pub timed_ticks: u64,
    pub tick_histogram: Vec<u64>,
    /// Mean duration over timed ticks only (not all `ticks`).
    pub tick_mean_ns: u64,
    /// Upper bound of the p95 bucket (u64::MAX for the unbounded bucket).
    pub tick_p95_ns: u64,
    pub stats_hook_ns: u64,
    pub stats_hook_calls: u64,
    pub stats_hook_mean_ns: u64,
}

/// Aggregate runtime performance snapshot across all workers.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RuntimeMetrics {
    pub level: MetricsLevel,
    pub generation: u64,
    pub generation_end: u64,
    pub capture_start_ns: u64,
    pub capture_end_ns: u64,
    pub timing_available: bool,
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

fn tick_bucket_upper_ns(bucket: usize) -> u64 {
    if bucket == HISTOGRAM_BUCKETS - 1 {
        u64::MAX
    } else {
        1_u64 << bucket
    }
}
