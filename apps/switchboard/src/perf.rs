//! Opt-in aggregate performance snapshots for the real daemon.
//!
//! Enable with `SWITCHBOARD_PERF_CONFIG=/path/to/config.json`. The recorder
//! writes one JSON line per sample; no per-event trace is produced.

use std::path::PathBuf;

#[cfg(not(test))]
use std::sync::Arc;
#[cfg(all(not(test), target_os = "linux"))]
use std::time::Duration;

#[cfg(all(not(test), target_os = "linux"))]
use anyhow::Context;
#[cfg(not(test))]
use anyhow::Result;
use serde::{Deserialize, Serialize};
#[cfg(all(not(test), target_os = "linux"))]
use swactor::config::RuntimeConfig;
#[cfg(not(test))]
use swactor::runtime::Runtime;
#[cfg(all(not(test), target_os = "linux"))]
use swactor_engine::TokioConfig;
#[cfg(not(test))]
use swactor_engine::{EngineHandle, EngineMetrics};

#[cfg(all(not(test), target_os = "linux"))]
use std::collections::BTreeMap;
#[cfg(all(not(test), target_os = "linux"))]
use std::fs::File;
#[cfg(all(not(test), target_os = "linux"))]
use std::io::{BufWriter, Write};
#[cfg(all(not(test), target_os = "linux"))]
use std::sync::atomic::{AtomicBool as LinuxAtomicBool, Ordering};
#[cfg(all(not(test), target_os = "linux"))]
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(all(not(test), target_os = "linux"))]
use ::telemetry::hardware::cpu::CpuSampler;

#[cfg(not(test))]
const CONFIG_ENV: &str = "SWITCHBOARD_PERF_CONFIG";
#[cfg(all(not(test), target_os = "linux"))]
const DEFAULT_INTERVAL_MS: u64 = 1_000;

fn recording_default() -> bool {
    true
}

/// Configuration read from `SWITCHBOARD_PERF_CONFIG`.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub(crate) struct Config {
    #[serde(default)]
    pub scenario: Option<String>,
    #[serde(default)]
    pub output: Option<PathBuf>,
    #[serde(default = "recording_default")]
    pub recording: bool,
    #[serde(default)]
    pub interval_ms: Option<u64>,
    #[serde(default)]
    pub workers: Option<usize>,
    #[serde(default)]
    pub threads: Option<usize>,
    #[serde(default)]
    pub idle_poll_us: Option<u64>,
    #[serde(default)]
    pub actor_budget: Option<usize>,
    #[serde(default)]
    pub ingress_budget: Option<usize>,
    #[serde(default)]
    pub channel_buffer: Option<usize>,
    #[serde(default)]
    pub max_blocking_threads: Option<usize>,
    #[serde(default)]
    pub event_interval: Option<u32>,
    #[serde(default)]
    pub global_queue_interval: Option<u32>,
}

impl Config {
    #[cfg(all(not(test), target_os = "linux"))]
    pub(crate) fn runtime_config(&self) -> RuntimeConfig {
        let mut config = RuntimeConfig::default();
        if let Some(workers) = self.workers {
            config.worker_count = workers.max(1);
        }
        if let Some(budget) = self.actor_budget {
            config.actor_message_budget = budget;
        }
        if let Some(budget) = self.ingress_budget {
            config.worker_ingress_budget = budget;
        }
        if let Some(buffer) = self.channel_buffer {
            config.channel_buffer_size = buffer.max(1);
        }
        config
    }

    #[cfg(all(not(test), target_os = "linux"))]
    pub(crate) fn tokio_config(&self) -> TokioConfig {
        let mut config = TokioConfig::default();
        if let Some(threads) = self.threads {
            config.worker_threads = threads.max(1);
        }
        if let Some(idle_poll_us) = self.idle_poll_us {
            config.core_idle_poll = Duration::from_micros(idle_poll_us);
        }
        if let Some(max_blocking_threads) = self.max_blocking_threads {
            config.max_blocking_threads = max_blocking_threads.max(1);
        }
        if let Some(event_interval) = self.event_interval {
            config.event_interval = event_interval.max(1);
        }
        if let Some(global_queue_interval) = self.global_queue_interval
            && global_queue_interval > 0
        {
            config.global_queue_interval = Some(global_queue_interval);
        }
        config
    }

    #[cfg(all(not(test), target_os = "linux"))]
    fn interval(&self) -> Duration {
        Duration::from_millis(self.interval_ms.unwrap_or(DEFAULT_INTERVAL_MS).max(50))
    }

    #[cfg(all(not(test), target_os = "linux"))]
    fn scenario(&self) -> &str {
        self.scenario.as_deref().unwrap_or("daemon")
    }
}

/// Load the recorder configuration when explicitly requested.
#[cfg(not(test))]
pub(crate) fn load() -> Result<Option<(Config, PathBuf)>> {
    #[cfg(not(target_os = "linux"))]
    {
        let _ = CONFIG_ENV;
        return Ok(None);
    }
    #[cfg(target_os = "linux")]
    {
        let Some(path) = std::env::var_os(CONFIG_ENV) else {
            return Ok(None);
        };
        let path = PathBuf::from(path);
        let raw =
            std::fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
        let config: Config =
            serde_json::from_str(&raw).with_context(|| format!("parse {}", path.display()))?;
        let output = config
            .output
            .clone()
            .unwrap_or_else(|| std::env::temp_dir().join("switchboard-perf.jsonl"));
        Ok(Some((config, output)))
    }
}

/// Live recorder. Dropping it stops and joins the sampler thread.
#[cfg(not(test))]
pub(crate) struct Recorder {
    #[cfg(target_os = "linux")]
    stop: Arc<LinuxAtomicBool>,
    #[cfg(target_os = "linux")]
    worker: Option<swactor_engine::OwnedIoThread<()>>,
}

#[cfg(not(test))]
impl Recorder {
    pub(crate) fn start(
        config: &Config,
        output: &PathBuf,
        runtime: Runtime,
        engine: EngineHandle,
        metrics: Arc<EngineMetrics>,
    ) -> Result<Self> {
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (config, output, runtime, engine, metrics);
            return Ok(Self {});
        }
        #[cfg(target_os = "linux")]
        {
            let file =
                File::create(output).with_context(|| format!("create {}", output.display()))?;
            let stop = Arc::new(LinuxAtomicBool::new(false));
            let thread_stop = Arc::clone(&stop);
            let config = config.clone();
            let worker = engine
                .blocking_work_sender()
                .without_metrics()
                .spawn_owned_thread("switchboard-perf", move || {
                    recorder_loop(config, file, runtime, engine, metrics, thread_stop);
                })
                .context("start switchboard perf recorder")?;
            Ok(Self {
                stop,
                worker: Some(worker),
            })
        }
    }
}

#[cfg(not(test))]
impl Drop for Recorder {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(worker) = self.worker.take() {
                let _ = worker.join();
            }
        }
    }
}

#[cfg(all(not(test), target_os = "linux"))]
fn recorder_loop(
    config: Config,
    file: File,
    runtime: Runtime,
    engine: EngineHandle,
    metrics: Arc<EngineMetrics>,
    stop: Arc<LinuxAtomicBool>,
) {
    let mut out = BufWriter::new(file);
    let runtime_config = config.runtime_config();
    let tokio_config = config.tokio_config();
    let profile = serde_json::json!({
        "scenario": config.scenario(),
        "interval_ms": config.interval().as_millis() as u64,
        "runtime": {
            "workers": runtime_config.worker_count,
            "actor_message_budget": runtime_config.actor_message_budget,
            "worker_ingress_budget": runtime_config.worker_ingress_budget,
            "channel_buffer_size": runtime_config.channel_buffer_size,
        },
        "tokio": {
            "worker_threads": tokio_config.worker_threads,
            "core_idle_poll_us": tokio_config.core_idle_poll.as_micros() as u64,
            "max_blocking_threads": tokio_config.max_blocking_threads,
            "event_interval": tokio_config.event_interval,
            "global_queue_interval": tokio_config.global_queue_interval,
        },
    });
    let meta = serde_json::json!({
        "kind": "meta",
        "build": crate::build_info::VERSION,
        "scenario": config.scenario(),
        "profile": profile,
        "started_unix_ms": unix_ms(),
    });
    if writeln!(out, "{meta}").is_err() {
        return;
    }

    let mut cpu = CpuSampler::new([std::process::id()]);
    let mut threads = ProcSampler::new();
    let mut seq = 0_u64;
    let interval = config.interval();
    while !stop.load(Ordering::Relaxed) {
        let engine_snapshot = metrics.snapshot();
        let runtime_snapshot = runtime.metrics();
        let backend = engine.backend_metrics();
        let host = cpu.sample(seq);
        let thread_samples = threads.sample();

        let engine_json = serde_json::json!({
            "tasks": engine_snapshot.tasks.iter().map(|task| serde_json::json!({
                "kind": task.kind.label(),
                "spawned": task.spawned,
                "completed": task.completed,
                "cancelled": task.cancelled,
                "active": task.active,
                "wait_ns": task.wait_ns,
                "run_ns": task.run_ns,
                "pending_ns": task.pending_ns,
            })).collect::<Vec<_>>(),
            "blocking": {
                "submitted": engine_snapshot.blocking.submitted,
                "started": engine_snapshot.blocking.started,
                "completed": engine_snapshot.blocking.completed,
                "panicked": engine_snapshot.blocking.panicked,
                "discarded": engine_snapshot.blocking.discarded,
                "active": engine_snapshot.blocking.active,
                "queue_ns": engine_snapshot.blocking.queue_ns,
                "run_ns": engine_snapshot.blocking.run_ns,
            },
            "timer": {
                "armed": engine_snapshot.timer.armed,
                "fired": engine_snapshot.timer.fired,
                "cancelled": engine_snapshot.timer.cancelled,
                "late_ns": engine_snapshot.timer.late_ns,
                "max_late_ns": engine_snapshot.timer.max_late_ns,
            },
            "core": engine_snapshot.core.iter().map(|core| serde_json::json!({
                "worker": core.worker,
                "polls": core.polls,
                "busy_polls": core.busy_polls,
                "idle_polls": core.idle_polls,
                "parks": core.parks,
                "park_ns": core.park_ns,
            })).collect::<Vec<_>>(),
        });
        let backend_json = serde_json::json!({
            "kind": backend.kind,
            "alive_tasks": backend.alive_tasks,
            "global_queue_depth": backend.global_queue_depth,
            "workers": backend.workers.iter().map(|worker| serde_json::json!({
                "index": worker.index,
                "busy_ns": worker.busy_ns,
                "park_count": worker.park_count,
                "park_unpark_count": worker.park_unpark_count,
            })).collect::<Vec<_>>(),
        });
        let sample = serde_json::json!({
            "kind": "sample",
            "seq": seq,
            "unix_ms": unix_ms(),
            "engine": engine_json,
            "backend": backend_json,
            "runtime": runtime_snapshot,
            "host_cpu": host,
            "threads": thread_samples,
        });
        if writeln!(out, "{sample}").is_err() {
            return;
        }
        let _ = out.flush();
        seq += 1;
        std::thread::sleep(interval);
    }
}

#[cfg(all(not(test), target_os = "linux"))]
fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64)
}

#[cfg(all(not(test), target_os = "linux"))]
#[derive(Clone, Copy, Default)]
struct ThreadCounters {
    cpu_ns: u64,
    runqueue_ns: u64,
    timeslices: u64,
    voluntary: u64,
    nonvoluntary: u64,
}

#[cfg(all(not(test), target_os = "linux"))]
#[derive(Debug, Serialize)]
struct ThreadSample {
    tid: u32,
    comm: String,
    cpu_ns: u64,
    runqueue_ns: u64,
    timeslices: u64,
    voluntary_ctxt_switches: u64,
    nonvoluntary_ctxt_switches: u64,
}

#[cfg(all(not(test), target_os = "linux"))]
struct ProcSampler {
    previous: BTreeMap<u32, ThreadCounters>,
}

#[cfg(all(not(test), target_os = "linux"))]
impl ProcSampler {
    fn new() -> Self {
        Self {
            previous: BTreeMap::new(),
        }
    }

    fn sample(&mut self) -> Vec<ThreadSample> {
        let mut current = BTreeMap::new();
        let mut samples = Vec::new();
        let Ok(entries) = std::fs::read_dir("/proc/self/task") else {
            return samples;
        };
        for entry in entries.flatten() {
            let Ok(tid) = entry.file_name().to_string_lossy().parse::<u32>() else {
                continue;
            };
            let base = entry.path();
            let comm = std::fs::read_to_string(base.join("comm"))
                .unwrap_or_default()
                .trim()
                .to_owned();
            let Some((cpu_ns, runqueue_ns, timeslices)) = read_schedstat(&base.join("schedstat"))
            else {
                continue;
            };
            let (voluntary, nonvoluntary) = read_status(&base.join("status"));
            let counters = ThreadCounters {
                cpu_ns,
                runqueue_ns,
                timeslices,
                voluntary,
                nonvoluntary,
            };
            let previous = self.previous.get(&tid).copied().unwrap_or(counters);
            samples.push(ThreadSample {
                tid,
                comm,
                cpu_ns: cpu_ns.saturating_sub(previous.cpu_ns),
                runqueue_ns: runqueue_ns.saturating_sub(previous.runqueue_ns),
                timeslices: timeslices.saturating_sub(previous.timeslices),
                voluntary_ctxt_switches: voluntary.saturating_sub(previous.voluntary),
                nonvoluntary_ctxt_switches: nonvoluntary.saturating_sub(previous.nonvoluntary),
            });
            current.insert(tid, counters);
        }
        self.previous = current;
        samples.sort_by_key(|sample| sample.tid);
        samples
    }
}

#[cfg(all(not(test), target_os = "linux"))]
fn read_schedstat(path: &std::path::Path) -> Option<(u64, u64, u64)> {
    let raw = std::fs::read_to_string(path).ok()?;
    let mut fields = raw.split_whitespace();
    Some((
        fields.next()?.parse().ok()?,
        fields.next()?.parse().ok()?,
        fields.next()?.parse().ok()?,
    ))
}

#[cfg(all(not(test), target_os = "linux"))]
fn read_status(path: &std::path::Path) -> (u64, u64) {
    let Ok(raw) = std::fs::read_to_string(path) else {
        return (0, 0);
    };
    let mut voluntary = 0;
    let mut nonvoluntary = 0;
    for line in raw.lines() {
        if let Some(value) = line.strip_prefix("voluntary_ctxt_switches:") {
            voluntary = value.trim().parse().unwrap_or(0);
        } else if let Some(value) = line.strip_prefix("nonvoluntary_ctxt_switches:") {
            nonvoluntary = value.trim().parse().unwrap_or(0);
        }
    }
    (voluntary, nonvoluntary)
}
