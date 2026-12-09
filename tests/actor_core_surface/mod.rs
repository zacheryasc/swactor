//! Additional conformance scenarios that drive the privileged, telemetry,
//! routing, and extension surfaces of the runtime through public APIs.
//!
//! Every scenario is a row in `tests/actor_core_oracle.rs`; `coverage.sh` runs
//! one test per scenario so its profile is attributed to that row.

use std::any::{Any, TypeId};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use swactor::actor::{
    ActorAddress, ActorExited, ActorInterface, CapabilitySet, Ctx, Down, Environment,
    EnvironmentBuilder, ExitReason, ExitValue, LogicalName, MonitorRef, ServiceBinding,
    SpawnTimestamp, StopReason, StopSignal, StopWithSignal,
};
use swactor::admin::{ActorStateSnapshot, AdminError, ListActorsResponse};
use swactor::extension::{RuntimeExtension, WorkerExtension};
use swactor::runtime::{Runtime, RuntimeAddress, RuntimeConfig, RuntimeParts, SingleThreadRuntime};
use swactor::stats::{
    DurationHistogram, HistogramSnapshot, MetricsLevel, StatsHook, TickTiming, WorkerStats,
};

// ─── Shared helpers ─────────────────────────────────────────────────────────

fn plain_host(config: RuntimeConfig) -> (Runtime, SingleThreadRuntime) {
    let parts = RuntimeParts::new(config);
    let runtime = parts.runtime().clone();
    let host = SingleThreadRuntime::new(parts);
    (runtime, host)
}

fn tick_n(host: &mut SingleThreadRuntime, n: usize) {
    for _ in 0..n {
        host.try_tick();
    }
}

#[derive(Clone, Copy)]
struct Marker;

struct OtherMarker;

// ─── Handler fallback + accessor actors ─────────────────────────────────────

struct AccessorChild {
    reply: ActorAddress,
}

impl ActorInterface for AccessorChild {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, _value: u64) {
        let _ = ctx.send(
            self.reply,
            format!("child_parent:{}", ctx.parent().is_some()),
        );
    }
}

struct AccessorProbe {
    reply: ActorAddress,
}

impl ActorInterface for AccessorProbe {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, value: u64) {
        let info = ctx.system_info();
        let raw = ctx.raw_inner().system_info();
        let _ = ctx.send(
            self.reply,
            format!(
                "probe:parent_none={}:workers={}:total={}:raw_total={}:msgs={}:depth={}:types={}:env_len={}:env_empty={}:ext={}:inner_ext={}:observer={}",
                ctx.parent().is_none(),
                info.num_workers,
                info.total_actors,
                raw.total_actors,
                ctx.messages_processed(),
                ctx.mailbox_depth(),
                ctx.message_type_counts().len(),
                ctx.environment().len(),
                ctx.environment().is_empty(),
                ctx.extension().is_some(),
                ctx.raw_inner().extension().is_some(),
                ctx.raw_inner().process_output_observer().is_some(),
            ),
        );
        let _ = ctx.send(self.reply, format!("env_get:{:?}", ctx.env::<u64>()));
        let child = ctx.spawn(AccessorChild { reply: self.reply }).unwrap();
        let builder_child = ctx
            .spawn_builder(AccessorChild { reply: self.reply })
            .finish()
            .is_ok();
        let child_send = ctx.send(child, value).is_ok();
        let stop = ctx.stop_actor(child).is_ok();
        let _ = ctx.send(self.reply, format!("builder_nocaps:{builder_child}"));
        let _ = ctx.send(self.reply, format!("child_send:{child_send}:stop:{stop}"));
    }
}

pub fn ctx_accessors() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let replies = rt.new_inbox::<String>().unwrap();
    let probe = rt
        .spawn(AccessorProbe {
            reply: *replies.addr(),
        })
        .unwrap();
    tick_n(&mut host, 1);
    rt.send_to(probe, 5_u64).unwrap();
    tick_n(&mut host, 6);
    let mut out = Vec::new();
    while let Some(line) = replies.try_recv() {
        out.push(line);
    }
    out.sort();
    out.push(format!("stops:{}", rt.stats().workers[0].stops));
    out
}

struct FallbackProbe {
    reply: ActorAddress,
}

impl ActorInterface for FallbackProbe {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, _value: u64) {
        let counts = ctx.message_type_counts();
        let down = counts
            .iter()
            .any(|(name, count)| name.ends_with("Down") && *count == 1);
        let exited = counts
            .iter()
            .any(|(name, count)| *name == "ActorExited" && *count == 1);
        let _ = ctx.send(
            self.reply,
            format!(
                "fallback:down={down}:exited={exited}:types={}:msgs={}",
                counts.len(),
                ctx.messages_processed()
            ),
        );
    }
}

pub fn handler_fallbacks() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let replies = rt.new_inbox::<String>().unwrap();
    let actor = rt
        .spawn(FallbackProbe {
            reply: *replies.addr(),
        })
        .unwrap();
    tick_n(&mut host, 1);
    rt.send_to(actor, String::from("wrong-type")).unwrap();
    rt.send_to(
        actor,
        Down {
            addr: ActorAddress::new_random(),
            reason: StopReason::Normal,
            exit_value: None,
        },
    )
    .unwrap();
    rt.send_to(
        actor,
        ActorExited {
            addr: ActorAddress::new_random(),
            reason: ExitReason::Stopped,
            exit_value: None,
        },
    )
    .unwrap();
    tick_n(&mut host, 1);
    rt.send_to(actor, 1_u64).unwrap();
    tick_n(&mut host, 2);
    let mut out = Vec::new();
    while let Some(line) = replies.try_recv() {
        out.push(line);
    }
    out.push(format!(
        "mismatches:{}",
        rt.stats().workers[0].type_mismatches
    ));
    out
}

// ─── Capability matrix ──────────────────────────────────────────────────────

struct CapTarget {
    stopped: Arc<AtomicUsize>,
}

impl ActorInterface for CapTarget {
    type Incoming = u64;
    type Response = ();

    fn on_stop(&mut self, _ctx: &Ctx) {
        self.stopped.fetch_add(1, Ordering::SeqCst);
    }

    fn handle(&mut self, _ctx: &Ctx, _value: u64) {}
}

struct CapChild {
    reply: ActorAddress,
}

impl ActorInterface for CapChild {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, value: u64) {
        let _ = ctx.send(
            self.reply,
            format!("cap_child:parent={}:value={value}", ctx.parent().is_some()),
        );
    }
}

struct CapProbe {
    reply: ActorAddress,
    allowed: ActorAddress,
    typed_allowed: ActorAddress,
    denied: ActorAddress,
}

impl ActorInterface for CapProbe {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, value: u64) {
        if value == 0 {
            let _ = ctx.send(self.reply, String::from("cap_self:true"));
            return;
        }
        let self_send = ctx.send(ctx.self_addr(), 0_u64).is_ok();
        let allowed_send = ctx.send(self.allowed, 1_u64).is_ok();
        let typed_send = ctx.send(self.typed_allowed, 2_u64).is_ok();
        let denied_send = ctx.send(self.denied, 3_u64).is_err();
        let denied_stop = ctx.stop_actor(self.denied).is_err();
        let allowed_stop = ctx.stop_actor(self.allowed).is_ok();
        let spawn_plain = ctx.spawn(CapChild { reply: self.reply }).is_ok();
        let spawn_env = ctx
            .spawn_builder(CapChild { reply: self.reply })
            .env(55_u64)
            .finish()
            .is_ok();
        let spawn_builder = ctx
            .spawn_builder(CapChild { reply: self.reply })
            .finish()
            .is_ok();
        let _ = ctx.send(
            self.reply,
            format!(
                "cap_probe:self={self_send}:allowed={allowed_send}:typed={typed_send}:denied={denied_send}:denied_stop={denied_stop}:allowed_stop={allowed_stop}:spawn={spawn_plain}:spawn_env={spawn_env}:spawn_builder={spawn_builder}"
            ),
        );
    }
}

struct CapDenied {
    reply: ActorAddress,
    denied: Arc<AtomicUsize>,
}

impl ActorInterface for CapDenied {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, _value: u64) {
        let mut denied = 0;
        if ctx.send(self.reply, 1_u64).is_err() {
            denied += 1;
        }
        if ctx.stop_actor(self.reply).is_err() {
            denied += 1;
        }
        if ctx.spawn(CapChild { reply: self.reply }).is_err() {
            denied += 1;
        }
        if ctx
            .spawn_builder(CapChild { reply: self.reply })
            .finish()
            .is_err()
        {
            denied += 1;
        }
        self.denied.store(denied, Ordering::SeqCst);
    }
}

pub fn capability_matrix() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let replies = rt.new_inbox::<String>().unwrap();
    let stopped = Arc::new(AtomicUsize::new(0));
    let reply_addr = *replies.addr();
    let allowed = rt
        .spawn(CapTarget {
            stopped: stopped.clone(),
        })
        .unwrap();
    let typed_allowed = rt
        .spawn(CapTarget {
            stopped: stopped.clone(),
        })
        .unwrap();
    let denied = rt
        .spawn(CapTarget {
            stopped: stopped.clone(),
        })
        .unwrap();
    tick_n(&mut host, 1);
    let caps = CapabilitySet::new()
        .with_send(reply_addr)
        .with_send(allowed)
        .with_send_typed::<u64>(typed_allowed)
        .with_spawn();
    let probe = rt
        .spawn_with_env(
            CapProbe {
                reply: reply_addr,
                allowed,
                typed_allowed,
                denied,
            },
            EnvironmentBuilder::new().set(caps).build(),
        )
        .unwrap();
    let denied_hits = Arc::new(AtomicUsize::new(0));
    let restricted = rt
        .spawn_with_env(
            CapDenied {
                reply: reply_addr,
                denied: denied_hits.clone(),
            },
            EnvironmentBuilder::new().set(CapabilitySet::new()).build(),
        )
        .unwrap();
    tick_n(&mut host, 1);
    rt.send_to(probe, 7_u64).unwrap();
    rt.send_to(restricted, 1_u64).unwrap();
    tick_n(&mut host, 6);
    let mut out = Vec::new();
    while let Some(line) = replies.try_recv() {
        out.push(line);
    }
    out.sort();
    out.push(format!(
        "cap_denied_hits:{}",
        denied_hits.load(Ordering::SeqCst)
    ));
    out.push(format!("cap_stopped:{}", stopped.load(Ordering::SeqCst)));
    out
}

// ─── Telemetry surface ──────────────────────────────────────────────────────

#[derive(Debug)]
struct HookEvent {
    worker: usize,
    snapshots: usize,
    activity: bool,
    census: bool,
    max_depth: usize,
    processed: u64,
}

#[derive(Default)]
struct RecordingHook {
    events: Mutex<Vec<HookEvent>>,
}

impl StatsHook for RecordingHook {
    fn on_snapshot(
        &self,
        worker_id: usize,
        snapshots: &[swactor::stats::ActorSnapshot],
        kind: swactor::stats::StatsSnapshotKind,
    ) {
        let max_depth = snapshots
            .iter()
            .map(|snapshot| snapshot.mailbox_max_depth)
            .max()
            .unwrap_or(0);
        let processed = snapshots
            .iter()
            .map(|snapshot| snapshot.messages_processed)
            .max()
            .unwrap_or(0);
        self.events.lock().unwrap().push(HookEvent {
            worker: worker_id,
            snapshots: snapshots.len(),
            activity: kind.activity,
            census: kind.census,
            max_depth,
            processed,
        });
    }
}

fn event_kind(event: &HookEvent) -> &'static str {
    match (event.activity, event.census) {
        (true, true) => "both",
        (true, false) => "activity",
        (false, true) => "census",
        (false, false) => "vital",
    }
}

pub fn telemetry_surface() -> Vec<String> {
    let mut out = Vec::new();

    // RuntimeParts::with_stats_hook.
    let hook_a = Arc::new(RecordingHook::default());
    let parts = RuntimeParts::new(RuntimeConfig::default()).with_stats_hook(hook_a.clone());
    let _runtime_a = parts.runtime().clone();
    let mut host_a = SingleThreadRuntime::new(parts);
    host_a.try_tick();
    let a_kinds: Vec<_> = hook_a
        .events
        .lock()
        .unwrap()
        .iter()
        .map(event_kind)
        .collect();
    out.push(format!("parts_hook:{a_kinds:?}"));

    // Runtime::set_stats_hook + the four publication kinds.
    let hook = Arc::new(RecordingHook::default());
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let rt = parts.runtime().clone();
    let mut host = SingleThreadRuntime::new(parts);
    host.try_tick(); // before the hook: deadlines stay unset
    rt.set_stats_hook(hook.clone());
    let replies = rt.new_inbox::<String>().unwrap();
    let actor = rt
        .spawn(FallbackProbe {
            reply: *replies.addr(),
        })
        .unwrap();
    host.try_tick(); // activity + census
    rt.send_to(
        actor,
        Down {
            addr: ActorAddress::new_random(),
            reason: StopReason::Normal,
            exit_value: None,
        },
    )
    .unwrap();
    host.try_tick(); // message handling, no due snapshot
    let second = rt
        .spawn(FallbackProbe {
            reply: *replies.addr(),
        })
        .unwrap();
    host.try_tick(); // vital
    // The activity publication window is 250 ms; spin the clock rather than
    // blocking, which the crate lint policy forbids.
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_millis(300) {
        std::hint::spin_loop();
    }
    rt.send_to(
        actor,
        ActorExited {
            addr: ActorAddress::new_random(),
            reason: ExitReason::Stopped,
            exit_value: None,
        },
    )
    .unwrap();
    host.try_tick(); // activity only (census is not due)
    host.try_tick(); // no publication
    rt.stop_actor(actor).unwrap();
    host.try_tick(); // cleanup publication
    let events = hook.events.lock().unwrap();
    let kinds: Vec<&'static str> = events.iter().map(event_kind).collect();
    out.push(format!("hook_kinds:{kinds:?}"));
    out.push(format!(
        "hook_workers:{:?}",
        events.iter().map(|event| event.worker).collect::<Vec<_>>()
    ));
    out.push(format!(
        "hook_counts:{:?}",
        events
            .iter()
            .map(|event| event.snapshots)
            .collect::<Vec<_>>()
    ));
    out.push(format!(
        "hook_processed:{}",
        events
            .iter()
            .map(|event| event.processed)
            .max()
            .unwrap_or(0)
    ));
    out.push(format!(
        "hook_depth:{}",
        events
            .iter()
            .map(|event| event.max_depth)
            .max()
            .unwrap_or(0)
    ));
    drop(events);
    let _ = second;

    // Basic-level aggregate before any timed tick (zero-sample mean path).
    let basic = rt.metrics();
    out.push(format!(
        "metrics_basic:{}:{}:{}",
        basic.level.label(),
        basic.timing_available,
        basic.workers[0].tick_mean_ns
    ));

    // Level transitions and detailed generation capture.
    let control = rt.metrics_control();
    out.push(format!("label_basic:{}", control.level().label()));
    out.push(format!("enabled_basic:{}", control.enabled()));
    out.push(format!(
        "detailed_basic:{:?}",
        control.detailed_generation()
    ));
    let previous = control.set_level(MetricsLevel::Detailed);
    out.push(format!("previous_basic:{}", previous.label()));
    let same = control.set_level(MetricsLevel::Detailed);
    out.push(format!("same_detailed:{}", same.label()));
    out.push(format!(
        "is_detailed:{}",
        control.is_detailed_generation(control.generation())
    ));
    out.push(format!(
        "not_detailed:{}",
        control.is_detailed_generation(control.generation() + 1)
    ));
    out.push(format!("capture_nonzero:{}", control.capture_ns() > 0));

    for value in 0_u64..3 {
        rt.send_to(second, value).unwrap();
        host.try_tick();
    }
    let detailed = rt.metrics();
    out.push(format!(
        "metrics_detailed:{}:{}:{}:{}",
        detailed.level.label(),
        detailed.timing_available,
        detailed.workers[0].timed_ticks > 0,
        detailed.workers[0].tick_histogram.len()
    ));
    out.push(format!(
        "metrics_p95_positive:{}",
        detailed.workers[0].tick_p95_ns > 0
    ));

    // Fill the 1024-slot tick-timing ring, then drain it.
    for value in 0_u64..1030 {
        rt.send_to(second, value).unwrap();
        host.try_tick();
    }
    let stats = rt.stats();
    out.push(format!("timings_full:{}", stats.tick_timings[0].len()));

    // Timings from an older generation are discarded on drain.
    rt.send_to(second, 5_u64).unwrap();
    host.try_tick();
    control.set_level(MetricsLevel::Basic);
    let stale = rt.stats();
    out.push(format!("timings_stale:{}", stale.tick_timings[0].len()));

    control.set_level(MetricsLevel::Off);
    let off = rt.metrics();
    out.push(format!(
        "off:{}:{}",
        off.level.label(),
        off.timing_available
    ));
    out.push(format!(
        "off_state:{}:{}",
        control.enabled(),
        control.detailed_generation().is_none()
    ));
    // Disabled ticks take the early-return paths in the record helpers.
    rt.send_to(second, 9_u64).unwrap();
    host.try_tick();
    let back = control.set_level(MetricsLevel::Basic);
    out.push(format!("back:{}", back.label()));

    // Histogram public API.
    let empty = HistogramSnapshot::default();
    out.push(format!("hist_empty:{:?}", empty.percentile_bounds(50)));
    let mut histogram = HistogramSnapshot {
        count: 10,
        sum_ns: 25,
        buckets: [0; 64],
    };
    histogram.buckets[0] = 3;
    histogram.buckets[1] = 4;
    histogram.buckets[63] = 3;
    out.push(format!("hist_p0:{:?}", histogram.percentile_bounds(0)));
    out.push(format!("hist_p50:{:?}", histogram.percentile_bounds(50)));
    out.push(format!("hist_p100:{:?}", histogram.percentile_bounds(100)));
    let raw = DurationHistogram::default();
    for value in [0_u64, 1, 2, 3, 5, u64::MAX] {
        raw.record(value);
    }
    let raw_snapshot = raw.snapshot();
    out.push(format!(
        "raw_hist:{}:{}:{}",
        raw_snapshot.count,
        raw_snapshot.sum_ns,
        raw_snapshot
            .buckets
            .iter()
            .filter(|count| **count > 0)
            .count()
    ));

    // Direct WorkerStats surface.
    let worker_stats = WorkerStats::new();
    worker_stats.push_tick_timing(TickTiming::default());
    let default_stats = WorkerStats::default();
    out.push(format!(
        "worker_stats:{}:{}:{}",
        worker_stats.snapshot(0).num_actors,
        worker_stats.drain_tick_timings().len(),
        default_stats.snapshot(0).messages_processed
    ));

    out
}

// ─── Admin surface ──────────────────────────────────────────────────────────

struct CensusSink {
    reply: ActorAddress,
}

impl ActorInterface for CensusSink {
    type Incoming = ListActorsResponse;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, response: ListActorsResponse) {
        let _ = ctx.send(self.reply, format!("census:{}", response.actors.len()));
    }
}

pub fn admin_surface() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig {
        worker_count: 2,
        ..Default::default()
    });
    let replies = rt.new_inbox::<String>().unwrap();
    let sink = rt
        .spawn(CensusSink {
            reply: *replies.addr(),
        })
        .unwrap();
    let victim = rt
        .spawn(CapTarget {
            stopped: Arc::new(AtomicUsize::new(0)),
        })
        .unwrap();
    tick_n(&mut host, 1);
    let mut out = Vec::new();

    let request = rt
        .admin()
        .list_actors_to(sink, |response| response)
        .unwrap();
    tick_n(&mut host, 3);
    let mut census = Vec::new();
    while let Some(line) = replies.try_recv() {
        census.push(line);
    }
    out.push(format!("census_reply:{census:?}"));
    drop(request);

    let nonlocal = ActorAddress::new_random();
    out.push(format!(
        "census_nonlocal:{}",
        rt.admin()
            .list_actors_to(nonlocal, |response| response)
            .is_err()
    ));

    let cancelled = rt
        .admin()
        .list_actors_to(sink, |response| response)
        .unwrap();
    cancelled.cancel();
    tick_n(&mut host, 2);
    out.push("cancelled:true".to_owned());

    let dropped = rt.admin().list_actors().unwrap();
    drop(dropped);
    tick_n(&mut host, 1);
    out.push("list_dropped:true".to_owned());

    let listed = rt.admin().list_actors().unwrap();
    if let Ok(response) = listed.recv_ticking(&mut host, 10) {
        out.push(format!("list_count:{}", response.actors.len()));
    }
    out.push(format!(
        "reply_addr:{}",
        listed.reply_addr() != &ActorAddress::default()
    ));

    let timeout = rt.admin().inspect_actor(victim).unwrap();
    out.push(format!("timeout:{:?}", timeout.recv_ticking(&mut host, 0)));

    let first_stop = rt.admin().stop_actor(victim).unwrap();
    let second_stop = rt.admin().stop_actor(victim).unwrap();
    out.push(format!(
        "double_stop:{:?}:{:?}",
        first_stop.recv_ticking(&mut host, 10),
        second_stop.recv_ticking(&mut host, 10)
    ));
    tick_n(&mut host, 2);
    out.push(format!(
        "stopped_gone:{}",
        matches!(
            rt.admin()
                .inspect_actor(victim)
                .unwrap()
                .recv_ticking(&mut host, 10),
            Err(AdminError::ActorNotFound { .. })
        )
    ));

    let replace_target = rt
        .spawn(CapTarget {
            stopped: Arc::new(AtomicUsize::new(0)),
        })
        .unwrap();
    tick_n(&mut host, 1);
    out.push(format!(
        "replace_wrong_type:{}",
        matches!(
            rt.admin()
                .replace_actor_state::<CensusSink>(
                    replace_target,
                    ActorStateSnapshot::new(
                        replace_target,
                        CensusSink {
                            reply: ActorAddress::new_random(),
                        },
                    ),
                )
                .unwrap()
                .recv_ticking(&mut host, 10),
            Err(AdminError::TypeMismatch { .. })
        )
    ));
    let suspend_target = rt
        .spawn(CapTarget {
            stopped: Arc::new(AtomicUsize::new(0)),
        })
        .unwrap();
    tick_n(&mut host, 1);
    let suspended = rt.admin().suspend_actor(suspend_target).unwrap();
    out.push(format!(
        "suspend:{:?}",
        suspended.recv_ticking(&mut host, 10)
    ));
    let resumed = rt.admin().resume_actor(suspend_target).unwrap();
    out.push(format!("resume:{:?}", resumed.recv_ticking(&mut host, 10)));
    out.push(format!(
        "missing_admin:{}",
        rt.admin()
            .stop_actor(ActorAddress::new_random())
            .unwrap()
            .recv_ticking(&mut host, 10)
            .is_err()
    ));

    // The reply is deferred while the target spawn is still queued, so
    // recv_ticking observes at least one empty pass before the reply lands.
    let parts = RuntimeParts::new(RuntimeConfig {
        worker_ingress_budget: 1,
        ..Default::default()
    });
    let rt4 = parts.runtime().clone();
    let mut host4 = SingleThreadRuntime::new(parts);
    let _first = rt4
        .spawn(CapTarget {
            stopped: Arc::new(AtomicUsize::new(0)),
        })
        .unwrap();
    let delayed_target = rt4
        .spawn(CapTarget {
            stopped: Arc::new(AtomicUsize::new(0)),
        })
        .unwrap();
    let delayed = rt4.admin().inspect_actor(delayed_target).unwrap();
    out.push(format!(
        "delayed_reply:{}",
        delayed.recv_ticking(&mut host4, 5).is_ok()
    ));

    out
}

// ─── Deferred ingress ───────────────────────────────────────────────────────

struct CrossSender {
    reply: ActorAddress,
}

struct U64Forwarder {
    target: ActorAddress,
}

impl ActorInterface for U64Forwarder {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, value: u64) {
        let _ = ctx.send(self.target, value);
    }
}

impl ActorInterface for CrossSender {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, value: u64) {
        let _ = ctx.send(self.reply, value);
    }
}

pub fn worker_deferred() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig {
        worker_ingress_budget: 1,
        channel_buffer_size: 1,
        ..Default::default()
    });
    let replies = rt.new_inbox::<u64>().unwrap();
    let actors: Vec<_> = (0..6)
        .map(|_| {
            rt.spawn(CrossSender {
                reply: *replies.addr(),
            })
            .unwrap()
        })
        .collect();
    tick_n(&mut host, 1);
    for index in (0..6).rev() {
        for round in 0..3_u64 {
            rt.send_to(actors[index], index as u64 * 10 + round)
                .unwrap();
        }
    }
    tick_n(&mut host, 40);
    let mut values = Vec::new();
    while let Some(value) = replies.try_recv() {
        values.push(value);
    }
    values.sort_unstable();
    let mut out = vec![format!("delivered:{}", values.len())];

    // Budget zero means unlimited ingress in one pass.
    let (rt2, mut host2) = plain_host(RuntimeConfig {
        worker_ingress_budget: 0,
        ..Default::default()
    });
    let unlimited_replies = rt2.new_inbox::<u64>().unwrap();
    let actor = rt2
        .spawn(CrossSender {
            reply: *unlimited_replies.addr(),
        })
        .unwrap();
    host2.try_tick();
    for value in 0..4_u64 {
        rt2.send_to(actor, value).unwrap();
    }
    host2.try_tick();
    let mut unlimited = 0;
    while unlimited_replies.try_recv().is_some() {
        unlimited += 1;
    }
    out.push(format!("unlimited:{unlimited}"));

    // Cross-worker sends and the external sender handle.
    let (rt3, mut host3) = plain_host(RuntimeConfig {
        worker_count: 2,
        channel_buffer_size: 1,
        ..Default::default()
    });
    let cross_replies = rt3.new_inbox::<u64>().unwrap();
    let first = rt3
        .spawn(CrossSender {
            reply: *cross_replies.addr(),
        })
        .unwrap();
    let second = rt3.spawn(U64Forwarder { target: first }).unwrap();
    tick_n(&mut host3, 1);
    let sender = rt3.create_sender();
    let sender_clone = sender.clone();
    out.push(format!(
        "external:{}:{}",
        sender_clone.send_to(first, 9_u64).is_ok(),
        sender.send_to(ActorAddress::new_random(), 9_u64).is_err()
    ));
    let queued = rt3.send_to(second, 1_u64).is_ok();
    tick_n(&mut host3, 3);
    out.push(format!(
        "worker_isolation:{}:{}",
        queued,
        rt3.is_local_actor(first)
    ));
    out.push(format!(
        "stop_missing:{}",
        rt3.stop_actor(ActorAddress::new_random()).is_err()
    ));
    let _ = host3.runtime();
    host3.tick();
    out.push(format!("host_work:{}", host3.has_work()));
    out
}

// ─── Extension routing and lifecycle requests ───────────────────────────────

#[derive(Default)]
struct ExtShared {
    spawns: AtomicUsize,
    deaths: AtomicUsize,
    cleans: AtomicUsize,
    gc: AtomicUsize,
    pending: AtomicBool,
    requests: Mutex<Vec<String>>,
    same: Mutex<Option<ActorAddress>>,
    cross: Mutex<Option<ActorAddress>>,
    nonlocal: Mutex<Option<ActorAddress>>,
}

struct TestRuntimeExt {
    shared: Arc<ExtShared>,
    created: AtomicUsize,
}

#[derive(Default)]
struct StringSink {
    seen: Arc<Mutex<Vec<String>>>,
}

impl ActorInterface for StringSink {
    type Incoming = String;
    type Response = ();

    fn handle(&mut self, _ctx: &Ctx, message: String) {
        self.seen.lock().unwrap().push(message);
    }
}

impl RuntimeExtension for TestRuntimeExt {
    fn on_actor_death(
        &self,
        dead: &[(ActorAddress, StopReason, Option<ExitValue>)],
    ) -> Vec<(ActorAddress, Box<dyn Any + Send>)> {
        self.shared.deaths.fetch_add(dead.len(), Ordering::SeqCst);
        let mut out = Vec::new();
        if let Some(dest) = *self.shared.same.lock().unwrap() {
            out.push((
                dest,
                Box::new(String::from("death-same")) as Box<dyn Any + Send>,
            ));
        }
        if let Some(dest) = *self.shared.cross.lock().unwrap() {
            out.push((
                dest,
                Box::new(String::from("death-cross")) as Box<dyn Any + Send>,
            ));
        }
        if let Some(dest) = *self.shared.nonlocal.lock().unwrap() {
            out.push((
                dest,
                Box::new(String::from("death-nonlocal")) as Box<dyn Any + Send>,
            ));
        }
        out
    }

    fn cleanup_dead(&self, dead: &[ActorAddress]) {
        self.shared.cleans.fetch_add(dead.len(), Ordering::SeqCst);
    }

    fn on_spawn(
        &self,
        _child: ActorAddress,
        _parent: Option<ActorAddress>,
        env: Environment,
        _uptime_ms: u64,
    ) -> Environment {
        self.shared.spawns.fetch_add(1, Ordering::SeqCst);
        env
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn create_worker_extension(&self) -> Option<Box<dyn WorkerExtension>> {
        let index = self.created.fetch_add(1, Ordering::SeqCst);
        Some(Box::new(TestWorkerExt {
            index,
            shared: self.shared.clone(),
        }))
    }
}

struct TestWorkerExt {
    index: usize,
    shared: Arc<ExtShared>,
}

impl WorkerExtension for TestWorkerExt {
    fn has_pending_work(&self) -> bool {
        self.index == 0 && self.shared.pending.load(Ordering::SeqCst)
    }

    fn on_tick(&mut self) -> Vec<(ActorAddress, Box<dyn Any + Send>)> {
        if self.index != 0 || !self.shared.pending.swap(false, Ordering::SeqCst) {
            return Vec::new();
        }
        let mut out = Vec::new();
        if let Some(dest) = *self.shared.same.lock().unwrap() {
            out.push((
                dest,
                Box::new(String::from("tick-same")) as Box<dyn Any + Send>,
            ));
        }
        if let Some(dest) = *self.shared.cross.lock().unwrap() {
            out.push((
                dest,
                Box::new(String::from("tick-cross")) as Box<dyn Any + Send>,
            ));
        }
        if let Some(dest) = *self.shared.nonlocal.lock().unwrap() {
            out.push((
                dest,
                Box::new(String::from("tick-nonlocal")) as Box<dyn Any + Send>,
            ));
        }
        out
    }

    fn handle_request(&mut self, request: Box<dyn Any + Send>) {
        if let Ok(message) = request.downcast::<String>() {
            self.shared
                .requests
                .lock()
                .unwrap()
                .push(format!("{}:{}", self.index, *message));
        }
    }

    fn gc_dead(&mut self, dead: &[ActorAddress]) {
        self.shared.gc.fetch_add(dead.len(), Ordering::SeqCst);
    }
}

struct NullExt;

impl RuntimeExtension for NullExt {
    fn on_actor_death(
        &self,
        _dead: &[(ActorAddress, StopReason, Option<ExitValue>)],
    ) -> Vec<(ActorAddress, Box<dyn Any + Send>)> {
        Vec::new()
    }

    fn cleanup_dead(&self, _dead: &[ActorAddress]) {}

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct Requester;

impl ActorInterface for Requester {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, value: u64) {
        ctx.raw_inner()
            .post_worker_request(Box::new(String::from("req")));
        let info = ctx.raw_inner().system_info();
        let ext = ctx.raw_inner().extension().is_some();
        let observer = ctx.raw_inner().process_output_observer().is_some();
        let _ = (value, info.worker_id, info.num_workers, ext, observer);
    }
}

struct StopOnStart {
    stopped: Arc<AtomicUsize>,
}

impl ActorInterface for StopOnStart {
    type Incoming = u64;
    type Response = ();

    fn on_start(&mut self, ctx: &Ctx) {
        ctx.stop_self();
    }

    fn on_stop(&mut self, _ctx: &Ctx) {
        self.stopped.fetch_add(1, Ordering::SeqCst);
    }

    fn handle(&mut self, _ctx: &Ctx, _value: u64) {}
}

struct StopWithOnStart;

impl ActorInterface for StopWithOnStart {
    type Incoming = u64;
    type Response = ();

    fn on_start(&mut self, ctx: &Ctx) {
        ctx.stop_with(13_u64);
    }

    fn handle(&mut self, _ctx: &Ctx, _value: u64) {}
}

struct StopBothOnStart;

impl ActorInterface for StopBothOnStart {
    type Incoming = u64;
    type Response = ();

    fn on_start(&mut self, ctx: &Ctx) {
        ctx.stop_self();
        ctx.stop_with(11_u64);
    }

    fn handle(&mut self, _ctx: &Ctx, _value: u64) {}
}

struct SuspendOnStart;

impl ActorInterface for SuspendOnStart {
    type Incoming = u64;
    type Response = ();

    fn on_start(&mut self, ctx: &Ctx) {
        ctx.suspend_self();
    }

    fn handle(&mut self, _ctx: &Ctx, _value: u64) {}
}

struct SignalSender {
    target: ActorAddress,
}

impl ActorInterface for SignalSender {
    type Incoming = u64;
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, value: u64) {
        let signal: Box<dyn Any + Send> = if value == 0 {
            Box::new(StopSignal)
        } else {
            Box::new(StopWithSignal(ExitValue::new(value)))
        };
        let _ = ctx.raw_inner().send_any(self.target, signal);
    }
}

struct StopSender {
    reply: ActorAddress,
    live: ActorAddress,
    peer: Arc<Mutex<Option<ActorAddress>>>,
}

impl ActorInterface for StopSender {
    type Incoming = ();
    type Response = ();

    fn handle(&mut self, ctx: &Ctx, _value: ()) {
        let _ = ctx.send(self.reply, 17_u64);
    }

    fn on_stop(&mut self, ctx: &Ctx) {
        let _ = ctx.send(self.reply, 18_u64);
        let _ = ctx.send(self.live, String::from("from-stop-live"));
        if let Some(peer) = *self.peer.lock().unwrap() {
            let _ = ctx.send(peer, String::from("from-stop-dead"));
        }
    }
}

pub fn worker_extension() -> Vec<String> {
    let shared = Arc::new(ExtShared::default());
    let extension = Arc::new(TestRuntimeExt {
        shared: shared.clone(),
        created: AtomicUsize::new(0),
    });
    let parts = RuntimeParts::new(RuntimeConfig {
        worker_count: 2,
        channel_buffer_size: 1,
        ..Default::default()
    })
    .with_extension(extension);
    let rt = parts.runtime().clone();
    let mut host = SingleThreadRuntime::new(parts);
    let replies = rt.new_inbox::<String>().unwrap();
    let seen_same = Arc::new(Mutex::new(Vec::new()));
    let seen_cross = Arc::new(Mutex::new(Vec::new()));
    let same = rt
        .spawn(StringSink {
            seen: seen_same.clone(),
        })
        .unwrap();
    let cross = rt
        .spawn(StringSink {
            seen: seen_cross.clone(),
        })
        .unwrap();
    let peer_slot = Arc::new(Mutex::new(None));
    let victim = rt
        .spawn(StopSender {
            reply: *replies.addr(),
            live: same,
            peer: peer_slot.clone(),
        })
        .unwrap();
    let filler_seen = Arc::new(Mutex::new(Vec::new()));
    let _filler = rt.spawn(StringSink { seen: filler_seen }).unwrap();
    let peer = rt
        .spawn(StopSender {
            reply: *replies.addr(),
            live: same,
            peer: Arc::new(Mutex::new(None)),
        })
        .unwrap();
    *peer_slot.lock().unwrap() = Some(peer);
    let requester = rt.spawn(Requester).unwrap();
    tick_n(&mut host, 1);
    *shared.same.lock().unwrap() = Some(same);
    *shared.cross.lock().unwrap() = Some(cross);
    *shared.nonlocal.lock().unwrap() = Some(*replies.addr());
    shared.pending.store(true, Ordering::SeqCst);
    let has_work = host.has_work();
    tick_n(&mut host, 2);
    rt.send_to(requester, 0_u64).unwrap();
    rt.send_to(victim, ()).unwrap();
    tick_n(&mut host, 2);
    rt.stop_actor(victim).unwrap();
    rt.stop_actor(peer).unwrap();
    tick_n(&mut host, 6);
    let mut out = Vec::new();
    out.push(format!("has_work:{has_work}"));
    out.push(format!("spawns:{}", shared.spawns.load(Ordering::SeqCst)));
    out.push(format!("deaths:{}", shared.deaths.load(Ordering::SeqCst)));
    out.push(format!("cleans:{}", shared.cleans.load(Ordering::SeqCst)));
    out.push(format!("gc:{}", shared.gc.load(Ordering::SeqCst)));
    out.push(format!(
        "requests:{:?}",
        shared.requests.lock().unwrap().clone()
    ));
    let mut same_seen = seen_same.lock().unwrap().clone();
    same_seen.sort();
    out.push(format!("same:{same_seen:?}"));
    out.push(format!("cross:{:?}", seen_cross.lock().unwrap().clone()));
    let mut nonlocal = Vec::new();
    while let Some(message) = replies.try_recv() {
        nonlocal.push(message);
    }
    nonlocal.sort();
    out.push(format!("nonlocal:{nonlocal:?}"));
    out.push(format!("extension_present:{}", rt.extension().is_some()));

    // A runtime extension that creates no worker extensions and keeps the
    // default on_spawn body.
    let parts = RuntimeParts::new(RuntimeConfig::default()).with_extension(Arc::new(NullExt));
    let rt2 = parts.runtime().clone();
    let seen_null = Arc::new(Mutex::new(Vec::new()));
    let sink = rt2
        .spawn(StringSink {
            seen: seen_null.clone(),
        })
        .unwrap();
    let mut host2 = SingleThreadRuntime::new(parts);
    host2.try_tick();
    rt2.send_to(sink, String::from("null")).unwrap();
    host2.try_tick();
    out.push(format!(
        "null_extension:{}",
        seen_null.lock().unwrap().len()
    ));
    out
}

pub fn lifecycle_requests() -> Vec<String> {
    let (rt, mut host) = plain_host(RuntimeConfig::default());
    let stopped = Arc::new(AtomicUsize::new(0));
    let stop = rt
        .spawn(StopOnStart {
            stopped: stopped.clone(),
        })
        .unwrap();
    let stop_with = rt.spawn(StopWithOnStart).unwrap();
    let both = rt.spawn(StopBothOnStart).unwrap();
    let suspend = rt.spawn(SuspendOnStart).unwrap();
    tick_n(&mut host, 3);
    let mut out = Vec::new();
    out.push(format!("stopped:{}", stopped.load(Ordering::SeqCst)));
    for (name, actor) in [("stop", stop), ("stop_with", stop_with), ("both", both)] {
        out.push(format!(
            "{name}:{}",
            rt.admin()
                .inspect_actor(actor)
                .unwrap()
                .recv_ticking(&mut host, 5)
                .is_err()
        ));
    }
    let suspended = rt
        .admin()
        .inspect_actor(suspend)
        .unwrap()
        .recv_ticking(&mut host, 5)
        .unwrap()
        .summary
        .status
        .suspended;
    out.push(format!("suspended:{suspended}"));

    // Control signals delivered to a suspended actor are intercepted at delivery.
    let sender = rt.spawn(SignalSender { target: suspend }).unwrap();
    rt.send_to(sender, 9_u64).unwrap();
    tick_n(&mut host, 3);
    out.push(format!(
        "suspended_signal:{}",
        rt.admin()
            .inspect_actor(suspend)
            .unwrap()
            .recv_ticking(&mut host, 5)
            .is_err()
    ));
    let running = rt
        .spawn(CapTarget {
            stopped: Arc::new(AtomicUsize::new(0)),
        })
        .unwrap();
    tick_n(&mut host, 1);
    let running_sender = rt.spawn(SignalSender { target: running }).unwrap();
    rt.send_to(running_sender, 5_u64).unwrap();
    tick_n(&mut host, 3);
    out.push(format!(
        "running_stop_with:{}",
        rt.admin()
            .inspect_actor(running)
            .unwrap()
            .recv_ticking(&mut host, 5)
            .is_err()
    ));
    let target = rt
        .spawn(CapTarget {
            stopped: Arc::new(AtomicUsize::new(0)),
        })
        .unwrap();
    tick_n(&mut host, 1);
    rt.admin()
        .suspend_actor(target)
        .unwrap()
        .recv_ticking(&mut host, 5)
        .unwrap();
    let stop_sender = rt.spawn(SignalSender { target }).unwrap();
    rt.send_to(stop_sender, 0_u64).unwrap();
    tick_n(&mut host, 3);
    out.push(format!(
        "stop_signal:{}",
        rt.admin()
            .inspect_actor(target)
            .unwrap()
            .recv_ticking(&mut host, 5)
            .is_err()
    ));
    out
}

// ─── Pure public helper surface ─────────────────────────────────────────────

pub fn surface_helpers() -> Vec<String> {
    let mut out = Vec::new();
    let first = ActorAddress::new_random();
    let second = ActorAddress::new_random();
    let third = ActorAddress::new_random();

    let value = ExitValue::new(7_u64);
    out.push(format!("exit_u64:{:?}", value.downcast_ref::<u64>()));
    out.push(format!("exit_u32:{:?}", value.downcast_ref::<u32>()));
    out.push(format!("exit_eq:{}", value == value.clone()));
    out.push(format!("exit_debug:{value:?}"));

    let down = Down {
        addr: first,
        reason: StopReason::Normal,
        exit_value: Some(value.clone()),
    };
    out.push(format!("down_eq:{}", down == down.clone()));
    let mut other_down = down.clone();
    other_down.reason = StopReason::Panicked;
    out.push(format!("down_ne:{}", down != other_down));

    let exited = ActorExited {
        addr: first,
        reason: ExitReason::Stopped,
        exit_value: Some(value),
    };
    out.push(format!("exited_eq:{}", exited == exited.clone()));
    let mut other_exited = exited.clone();
    other_exited.addr = second;
    out.push(format!("exited_ne:{}", exited != other_exited));

    let display = first.to_string();
    out.push(format!(
        "addr_display:{}:{}",
        display.chars().count(),
        display.ends_with('\u{2026}')
    ));
    out.push(format!("addr_full:{}", first.to_full_hex().len()));
    let runtime_address = RuntimeAddress::new_random().to_string();
    out.push(format!(
        "runtime_address:{}:{}",
        runtime_address.chars().count(),
        runtime_address.ends_with('\u{2026}')
    ));
    out.push(format!(
        "logged:{:?}:{:?}:{}",
        LogicalName(String::from("svc")).as_str(),
        MonitorRef::from_raw(9),
        SpawnTimestamp(3).0
    ));
    let binding = ServiceBinding::<Marker>::new(third);
    out.push(format!("binding:{}", binding.addr == third));

    let empty = Environment::new();
    out.push(format!("env_empty:{}:{}", empty.is_empty(), empty.len()));
    let built = EnvironmentBuilder::new()
        .set(11_u64)
        .set(String::from("value"))
        .build();
    out.push(format!(
        "env_built:{}:{}:{}:{:?}",
        built.len(),
        built.is_empty(),
        built.contains::<u64>(),
        built.get::<u64>()
    ));
    out.push(format!(
        "env_typeid:{}",
        built.contains_type_id(TypeId::of::<u64>())
    ));
    let mut copied_builder = EnvironmentBuilder::from_env(&built);
    copied_builder.set_raw(TypeId::of::<bool>(), Arc::new(true));
    let copied = copied_builder.build();
    out.push(format!(
        "env_copied:{}:{:?}",
        copied.len(),
        copied.get::<bool>()
    ));
    let defaulted = EnvironmentBuilder::default().build();
    out.push(format!("env_default:{}", defaulted.is_empty()));

    let caps = CapabilitySet::new()
        .with_send(first)
        .with_send_typed::<u64>(second)
        .with_spawn()
        .with_service::<Marker>()
        .with_monitor(third);
    out.push(format!("caps_debug:{caps:?}"));
    let mut granted = CapabilitySet::new();
    granted.grant_send(first);
    granted.grant_send_typed::<u64>(second);
    out.push(format!(
        "caps_checks:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}",
        caps.check_send::<u64>(first).is_ok(),
        caps.check_send::<u64>(second).is_ok(),
        caps.check_send::<String>(second).is_err(),
        caps.check_send_addr(first).is_ok(),
        caps.check_send_addr(second).is_err(),
        caps.check_spawn().is_ok(),
        caps.check_service::<Marker>().is_ok(),
        caps.check_service::<OtherMarker>().is_err(),
        caps.check_monitor(third).is_ok(),
        caps.check_monitor(first).is_err(),
    ));
    out.push(format!(
        "caps_granted:{}:{}",
        granted.check_send::<u64>(first).is_ok(),
        granted.check_send::<u64>(second).is_ok()
    ));
    {
        use std::hash::{BuildHasher, Hasher};
        let mut hasher = swactor::AddrBuildHasher.build_hasher();
        hasher.write(&[1, 2, 3]);
        hasher.write_u64(9);
        out.push(format!("addr_hasher:{}", hasher.finish()));
    }
    out
}
