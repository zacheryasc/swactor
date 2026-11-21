use swactor::actor::{ActorInterface, Ctx};
use swactor::config::RuntimeConfig;
use swactor::runtime::{RuntimeParts, SingleThreadRuntime};

struct Counter;

impl ActorInterface for Counter {
    type Incoming = ();
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx<'_>, _message: Self::Incoming) {}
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
fn timed_ticks_match_histogram_and_exclude_fast_idle_ticks() {
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let runtime = parts.runtime().clone();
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
