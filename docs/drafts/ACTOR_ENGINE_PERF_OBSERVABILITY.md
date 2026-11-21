# Actor Core and Engine Performance Observability

Status: implemented 2026-11-20; knob sweeps now run through
`switchboard trace sweep --knob`. See Implementation notes at the end.

This document is the working reference for the actor-core and engine
observability lane. It is intentionally aggregate-first: big-picture run
statistics now, per-event/per-tick microscopy later.

## Goal

Expose the performance internals of the actor core and the engine so that
Switchboard can answer, from real running statistics:

- How hard is the core working?
- Where does control-plane latency come from: handler time, mailbox/queue wait,
  engine idle park, scheduler runqueue wait, or task-pool contention?
- How do engine and core knobs change throughput, latency, and CPU cost?
- Which profile fits a particular device and process mix?

Anchor the measurements on the real Switchboard daemon composition: one
logical actor worker by default, two Tokio threads, `core_idle_poll = 500 us`,
the six distribution/lifecycle actors, and the telemetry stats hook installed.
Do not add synthetic actor topologies or a new harness composition.

## Non-goals

- No per-message trace and no per-poll event stream.
- No six-phase tick taxonomy as the primary model. Keep the existing
  `TickTiming` ring untouched; aggregate tick duration and counters alongside it.
- No scheduler policy changes, mailbox bounds, or fairness experiments yet.
- No `cluster::install` refactor or new Switchboard lib target.
- No synthetic workload harness. Knob comparisons use the real trace workload
  and its report; the recorder is an implementation detail.
- No per-run raw engine-metric archive. The trace cell keeps the process CPU,
  runqueue, and RSS it needs; full JSONL remains available when requested.

## Aggregate measurements

### Tasks

Instrument the four engine task boundaries:

- `TaskSpawner::spawn`;
- `BlockingWorkSender` submissions;
- timers and intervals.

Core-driver polls, parks, and idle time are reported separately in
`engine.core`; the core driver is not a `TaskSpawner` task.

Per task kind (`Node`, `Client`, `ShellSession`, `Telemetry`, `Dashboard`,
`Transport`, `Other`):

- started, completed, active;
- mean spawn-to-first-poll wait;
- mean pending time between polls;
- mean run time.

Blocking work is reported separately with submit-to-start queue wait and run
time. Timers and intervals are reported separately with armed, fired,
cancelled, mean lateness, and max lateness.

No per-task records. Long-lived tasks are visible through `active`; completed
task aggregates describe finite work.

### Ticks

Per worker:

- total ticks, busy ticks, idle ticks;
- mean and p95 tick duration;
- messages processed per tick;
- actors visited and actors with messages;
- mean and max mailbox depth;
- mean and max transfer, spawn, and admin queue depth;
- mean stats-hook time and call count.

`Runtime::metrics()` reads atomics and histograms without draining
`TickTiming`; existing `Runtime::stats()` keeps its current behavior.

### Hardware

Sampled once per second on Linux:

- process CPU, RSS, virtual memory, thread count (reuse
  `telemetry::hardware::cpu::CpuSampler`);
- per-thread CPU time, runqueue wait, timeslices, and context switches from
  `/proc/self/task/<tid>/{schedstat,status,comm}`;
- Tokio `RuntimeMetrics`: per-worker busy duration, park counts, global queue
  depth, and alive tasks. (Tokio's blocking queue depth requires
  `tokio_unstable`; it is intentionally omitted.)

The core driver is a task, not a dedicated thread. Attribute core work through
tick spans and Tokio worker busy duration; per-thread stats describe the Tokio
worker and blocking pools.

### Knobs

Existing core knobs: `worker_count`, `actor_message_budget`,
`worker_ingress_budget`, `channel_buffer_size`.

Add to `TokioConfig`:

- `max_blocking_threads` (default 512);
- `event_interval` (default 61);
- `global_queue_interval` (default `None`).

Record the full tuning profile in every run's metadata.

## Knob sweeps

`switchboard trace sweep --knob NAME=V1,V2 --mib 1,4,16 --repeat N` starts a
disposable local member per value, joins the operator the CLI already talks to,
runs the existing trace cells, and writes one report grouped by the knob. The
report adds member CPU and runqueue per cell. The synthetic `cargo xtask perf`
harness was removed; the trace workload is the only driver.

## Switchboard scenarios

Drive the real daemon; no synthetic workload layer:

- idle daemon;
- membership transition fanout;
- registry register/resolve/gossip;
- directory claims and route handshakes;
- lifecycle timer/peer changes;
- session interference from real shell/process work;
- telemetry stats-hook and sampler overhead.

The recorder labels each run through its config; one scenario per run is enough.

## Implementation map

### Engine metrics substrate

- New `crates/engine/src/metrics.rs`: task kinds, `EngineMetrics`, aggregate
  snapshots, backend metrics, observed task/timer/blocking wrappers.
- `crates/engine/src/lib.rs`: exports.
- `crates/engine/src/engine.rs`: `Engine::new_with_metrics`, optional metrics on
  `Engine`, `EngineHandle`, `TaskSpawner`, `BlockingWorkSender`;
  `TaskSpawner::with_label` and `spawn_labeled`.
- `crates/engine/src/time.rs`: observed timers and interval lateness.
- `crates/engine/src/core_driver.rs`: poll, busy/idle, and park aggregates.
- `crates/engine/src/backend.rs`: default `metrics()` backend hook.
- `crates/engine/src/tokio.rs`: new config knobs and Tokio metrics snapshot.

### Actor core

- `src/stats.rs`: aggregate counters, tick histogram, `WorkerAggregate`,
  `RuntimeMetrics`.
- `src/worker.rs`: tick/queue/stats-hook/actor-count recording; `tick_all`
  returns visited/active counts.
- `src/channel.rs`: queue length and overflow length.
- `src/runtime.rs`: non-draining `Runtime::metrics()`.
- `src/lib.rs`: exports.

### Switchboard

- New `apps/switchboard/src/perf.rs`: JSON config, aggregate recorder on an
  engine-owned diagnostic thread, process/host sampler, per-thread `/proc`
  sampler, JSONL output.
- `apps/switchboard/src/main.rs`: load config, apply knobs, build engine with
  metrics, start recorder, apply top-level task labels.
- `apps/switchboard/src/cluster.rs`: `runtime_parts_with(RuntimeConfig)`.
- `apps/switchboard/src/remote_shell.rs`, `telemetry.rs`,
  `telemetry_access.rs`: labeled task spawners/call sites.
- `crates/dashboard/src/lib.rs`: dashboard task label.
- `crates/telemetry/src/hardware/mod.rs`: telemetry sampler label.
- `tools/actor-control-flow-lint/timing_policy.rs`: exact allowance for the
  recorder cadence sleep (not a product timeout).

## Output

`SWITCHBOARD_PERF_CONFIG=/path/to/config.json` enables the recorder. The first
line is `meta` with scenario, build, and tuning profile; each subsequent line is
one aggregate sample with engine tasks/core, runtime worker aggregates, host
CPU, and per-thread counters. The trace sweep uses this file to apply the knob
configuration; it writes the per-cell CPU, runqueue, and RSS to
`<trace>.cell.json` for the trace report.

## Verification

- Engine metrics unit tests: task counts/waits, blocking queue wait, timer
  lateness, core-driver counters, disabled-metrics behavior.
- Core tests: `Runtime::metrics()` reports ticks, messages, queue maxima, and
  stats-hook time without draining `TickTiming`.
- Switchboard smoke: start with a perf config, run one `exec` or `connect`,
  confirm `meta` and samples contain nonzero ticks/tasks/CPU.
- Overhead: same engine workload with metrics on/off; confirm no scheduling
  behavior change.
- `cargo lint` after registering the recorder timing allowance.


## Implementation notes

- `Engine::new_with_metrics(parts, backend, Option<Arc<EngineMetrics>>)` is the
  opt-in constructor; `Engine::new` is unchanged.
- `TaskSpawner::with_label(TaskKind)` and `spawn_labeled` apply coarse labels;
  `TaskSpawner::spawn` remains the only scheduling path.
- `Runtime::metrics()` returns `WorkerAggregate` counters without draining the
  legacy `TickTiming` ring. `Runtime::stats()` is unchanged.
- Core-driver polls/parks are reported in `engine.core`; the core driver is not
  a `TaskSpawner` task.
- Blocking work and timers are separate aggregate sections, not task kinds.
- Tokio blocking-queue depth is omitted because it requires `tokio_unstable`.
- The recorder runs through
  `BlockingWorkSender::without_metrics().spawn_owned_thread(...)` so it does not
  contaminate the blocking aggregates it is measuring.
- Recorder sampling is Linux-only; other platforms load no recorder.

Example config:

```json
{
  "scenario": "idle",
  "output": "target/switchboard-perf.jsonl",
  "interval_ms": 1000,
  "workers": 1,
  "threads": 2,
  "idle_poll_us": 500,
  "actor_budget": 64,
  "ingress_budget": 1024,
  "channel_buffer": 1000,
  "max_blocking_threads": 512,
  "event_interval": 61
}
```
