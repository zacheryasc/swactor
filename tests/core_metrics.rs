use swactor::actor::{ActorInterface, Ctx};
use swactor::config::RuntimeConfig;
use swactor::runtime::{RuntimeParts, SingleThreadRuntime};
use swactor::stats::{DurationHistogram, MetricsControl, MetricsLevel};

struct Counter;

impl ActorInterface for Counter {
    type Incoming = ();
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx<'_>, _message: Self::Incoming) {}
}

#[test]
fn basic_ticks_have_no_timings_and_off_preserves_recorded_counts() {
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let runtime = parts.runtime().clone();
    let control = runtime.metrics_control();
    let mut host = SingleThreadRuntime::new(parts);
    let counter = runtime.spawn(Counter).unwrap();
    runtime.send_to(counter, ()).unwrap();
    host.tick();
    let basic = runtime.metrics();
    assert_eq!(basic.level, MetricsLevel::Basic);
    assert!(!basic.timing_available);
    assert_eq!(basic.workers[0].tick.count, 0);
    assert_eq!(basic.workers[0].stats_hook_calls, 0);
    assert!(runtime.stats().tick_timings[0].is_empty());
    control.set_level(MetricsLevel::Off);
    for _ in 0..3 {
        runtime.send_to(counter, ()).unwrap();
        host.tick();
    }
    let off = runtime.metrics();
    assert_eq!(off.workers[0].ticks, basic.workers[0].ticks);
    assert_eq!(
        off.workers[0].messages_processed,
        basic.workers[0].messages_processed
    );
    assert_eq!(
        off.workers[0].mailbox_depth_max,
        basic.workers[0].mailbox_depth_max
    );
    assert_eq!(
        off.workers[0].transfer_depth_max,
        basic.workers[0].transfer_depth_max
    );
    control.set_level(MetricsLevel::Detailed);
    runtime.send_to(counter, ()).unwrap();
    host.tick();
    let detailed = runtime.metrics();
    assert!(detailed.timing_available);
    assert_eq!(detailed.workers[0].tick.count, 1);
    assert_eq!(
        detailed.workers[0].tick.count,
        detailed.workers[0].timed_ticks
    );
    assert!(detailed.capture_start_ns <= detailed.capture_end_ns);
    assert_eq!(detailed.generation, detailed.generation_end);
}

#[test]
fn recent_tick_ring_filters_past_generations_without_resetting_aggregates() {
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let runtime = parts.runtime().clone();
    let control = runtime.metrics_control();
    control.set_level(MetricsLevel::Detailed);
    let mut host = SingleThreadRuntime::new(parts);
    let counter = runtime.spawn(Counter).unwrap();
    runtime.send_to(counter, ()).unwrap();
    host.tick();
    assert_eq!(runtime.metrics().workers[0].timed_ticks, 1);
    control.set_level(MetricsLevel::Basic);
    control.set_level(MetricsLevel::Detailed);
    assert!(runtime.stats().tick_timings[0].is_empty());
    assert_eq!(runtime.metrics().workers[0].timed_ticks, 1);
    runtime.send_to(counter, ()).unwrap();
    host.tick();
    let recent = runtime.stats().tick_timings.remove(0);
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0].generation, control.generation());
    assert_eq!(runtime.metrics().workers[0].timed_ticks, 2);
}

struct TransitionDuringTick(std::sync::Arc<MetricsControl>);

impl ActorInterface for TransitionDuringTick {
    type Incoming = ();
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx<'_>, _message: ()) {
        self.0.set_level(MetricsLevel::Basic);
        self.0.set_level(MetricsLevel::Detailed);
    }
}

#[test]
fn runtime_tick_crossing_a_level_transition_is_not_timed() {
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let runtime = parts.runtime().clone();
    let control = runtime.metrics_control();
    control.set_level(MetricsLevel::Detailed);
    let mut host = SingleThreadRuntime::new(parts);
    let actor = runtime.spawn(TransitionDuringTick(control)).unwrap();
    runtime.send_to(actor, ()).unwrap();
    host.tick();
    let snapshot = runtime.metrics();
    assert_eq!(snapshot.workers[0].messages_processed, 1);
    assert_eq!(snapshot.workers[0].timed_ticks, 0);
    assert!(runtime.stats().tick_timings[0].is_empty());
}

#[test]
fn runtime_metrics_report_ticks_and_messages_without_draining() {
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let runtime = parts.runtime().clone();
    let mut host = SingleThreadRuntime::new(parts);

    let counter = runtime.spawn(Counter).expect("spawn counter");
    for _ in 0..4 {
        runtime.send_to(counter, ()).expect("send counter");
    }
    for _ in 0..4 {
        host.tick();
    }

    let metrics = runtime.metrics();
    assert_eq!(metrics.num_workers, 1);
    let worker = &metrics.workers[0];
    assert!(worker.ticks >= 4);
    assert!(worker.busy_ticks >= 1);
    assert!(worker.messages_processed >= 4);
    assert!(worker.actors_visited >= 1);

    let again = runtime.metrics();
    assert!(again.workers[0].ticks >= worker.ticks);
    assert!(again.workers[0].messages_processed >= worker.messages_processed);
}

#[test]
fn metrics_control_defaults_and_generations_are_atomic_pairs() {
    let control = MetricsControl::default();
    assert_eq!(control.level(), MetricsLevel::Basic);
    assert_eq!(control.generation(), 0);
    assert_eq!(control.set_level(MetricsLevel::Basic), MetricsLevel::Basic);
    assert_eq!(control.generation(), 0);
    assert_eq!(
        control.set_level(MetricsLevel::Detailed),
        MetricsLevel::Basic
    );
    assert_eq!(control.state().generation, 1);
    control.set_level(MetricsLevel::Off);
    control.set_level(MetricsLevel::Detailed);
    assert_eq!(control.state().generation, 3);
    assert!(!control.is_detailed_generation(1));
    assert!(control.is_detailed_generation(3));
}

#[test]
fn histogram_boundaries_are_power_of_two_and_non_destructive() {
    let histogram = DurationHistogram::default();
    for value in [0, 1, 2, 3, 4, 5, 8, 9] {
        histogram.record(value);
    }
    let snapshot = histogram.snapshot();
    assert_eq!(snapshot.count, 8);
    assert_eq!(snapshot.sum_ns, 32);
    assert_eq!(&snapshot.buckets[..5], &[2, 1, 2, 2, 1]);
    assert_eq!(snapshot.percentile_bounds(50), Some((3, Some(4))));
    assert_eq!(snapshot.percentile_bounds(100), Some((9, Some(16))));
    assert_eq!(snapshot, histogram.snapshot());
    let largest = DurationHistogram::default();
    largest.record(u64::MAX);
    let snapshot = largest.snapshot();
    assert_eq!(snapshot.buckets[63], 1);
    assert_eq!(
        snapshot.percentile_bounds(95),
        Some(((1_u64 << 62) + 1, None))
    );
}

#[test]
fn timed_ticks_match_histogram_and_exclude_fast_idle_ticks() {
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let runtime = parts.runtime().clone();
    runtime.metrics_control().set_level(MetricsLevel::Detailed);
    let mut host = SingleThreadRuntime::new(parts);

    let counter = runtime.spawn(Counter).expect("spawn counter");
    runtime.send_to(counter, ()).expect("send counter");
    host.tick();
    // No work remains: these passes take the fast-idle path, which does not
    // contribute a duration sample.
    host.tick();
    host.tick();

    let metrics = runtime.metrics();
    let worker = &metrics.workers[0];
    let histogram: u64 = worker.tick_histogram.iter().sum();
    assert_eq!(histogram, worker.timed_ticks);
    assert!(worker.timed_ticks >= 1);
    assert!(worker.timed_ticks <= worker.ticks);
    assert!(
        worker.ticks > worker.timed_ticks,
        "fast-idle ticks must not contribute timing samples: ticks={} timed_ticks={}",
        worker.ticks,
        worker.timed_ticks,
    );
}

#[test]
fn histogram_percentiles_preserve_rank_for_large_cumulative_counts() {
    use swactor::stats::HistogramSnapshot;

    let mut snapshot = HistogramSnapshot {
        count: u64::MAX,
        ..HistogramSnapshot::default()
    };
    snapshot.buckets[0] = u64::MAX / 2;
    snapshot.buckets[63] = u64::MAX - snapshot.buckets[0];
    assert_eq!(snapshot.percentile_bounds(0), Some((0, Some(1))));
    let unbounded = Some(((1_u64 << 62) + 1, None));
    assert_eq!(snapshot.percentile_bounds(50), unbounded);
    assert_eq!(snapshot.percentile_bounds(95), unbounded);
    assert_eq!(snapshot.percentile_bounds(100), unbounded);
    assert_eq!(snapshot.percentile_bounds(255), unbounded);
    assert_eq!(HistogramSnapshot::default().percentile_bounds(95), None);
}
