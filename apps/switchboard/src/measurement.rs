//! Connection-scoped local measurement and versioned trace resource sidecars.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use swactor::runtime::Runtime;
use swactor::stats::{MetricsControl, MetricsLevel};
use swactor_engine::{Engine, EngineHandle, EngineMetrics};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::protocol::{Frame, MAX_MEASUREMENT_CHUNK, read_frame, write_frame};

const MAX_SNAPSHOT: usize = 16 * 1024 * 1024;

pub(crate) fn level_name(level: MetricsLevel) -> &'static str {
    match level {
        MetricsLevel::Off => "off",
        MetricsLevel::Basic => "basic",
        MetricsLevel::Detailed => "detailed",
    }
}

fn decode_level(level: u8) -> Result<MetricsLevel> {
    match level {
        0 => Ok(MetricsLevel::Off),
        1 => Ok(MetricsLevel::Basic),
        2 => Ok(MetricsLevel::Detailed),
        _ => bail!("invalid measurement level"),
    }
}

pub(crate) fn run_id() -> String {
    format!("{:032x}", rand::random::<u128>())
}

fn wire_id(id: &str) -> Result<[u8; 16]> {
    ensure!(
        id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid measurement run ID"
    );
    Ok(u128::from_str_radix(id, 16)?.to_be_bytes())
}

fn build() -> &'static str {
    #[cfg(not(test))]
    {
        crate::build_info::VERSION
    }
    #[cfg(test)]
    {
        "switchboard-test-build"
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct ProcessIdentity {
    pid: u32,
    instance_id: String,
}

fn identity() -> ProcessIdentity {
    static INSTANCE: LazyLock<String> = LazyLock::new(run_id);
    ProcessIdentity {
        pid: std::process::id(),
        instance_id: INSTANCE.clone(),
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct ProcessSample {
    #[serde(skip_serializing_if = "Option::is_none")]
    cpu_user_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cpu_system_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rss_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    threads: Option<u64>,
}

/// /proc/self/stat is process-wide, unlike a sum of surviving thread schedstats.
/// Exited threads remain included in utime/stime. Child process CPU is excluded.
pub(crate) fn sample_process() -> Result<ProcessSample> {
    #[cfg(target_os = "linux")]
    {
        let raw =
            std::fs::read_to_string("/proc/self/stat").context("read process CPU counters")?;
        let tail = raw.rsplit_once(')').context("invalid process stat")?.1;
        let mut fields = tail.split_whitespace();
        let user = fields.nth(11).context("truncated process user CPU")?;
        let system = fields.next().context("truncated process system CPU")?;
        // SAFETY: sysconf has no pointer arguments and does not mutate Rust memory.
        let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
        ensure!(ticks > 0, "process CPU clock frequency unavailable");
        let ns = |text: &str| -> Result<u64> {
            let count: u64 = text.parse()?;
            Ok(
                (u128::from(count) * 1_000_000_000 / ticks as u128).min(u128::from(u64::MAX))
                    as u64,
            )
        };
        let status = std::fs::read_to_string("/proc/self/status").context("read process gauges")?;
        let gauge = |name: &str| -> Option<u64> {
            status
                .lines()
                .find_map(|line| line.strip_prefix(name))?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        };
        Ok(ProcessSample {
            cpu_user_ns: Some(ns(user)?),
            cpu_system_ns: Some(ns(system)?),
            rss_bytes: gauge("VmRSS:").map(|v| v.saturating_mul(1024)),
            threads: gauge("Threads:"),
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok(ProcessSample::default())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Capabilities {
    process_cpu: bool,
    rss: bool,
    threads: bool,
    runqueue: bool,
    backend: bool,
    limitations: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Snapshot {
    capture_start_ns: u64,
    capture_end_ns: u64,
    wall_ns: u64,
    metrics_generation: u64,
    engine: Value,
    runtime: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    backend: Option<Value>,
    process: ProcessSample,
}

#[derive(Clone)]
pub(crate) struct Source {
    runtime: Runtime,
    metrics: Arc<EngineMetrics>,
    engine: EngineHandle,
    control: Arc<MetricsControl>,
}

impl Source {
    pub(crate) fn new(runtime: Runtime, engine: &Engine) -> Self {
        Self {
            runtime,
            metrics: Arc::clone(engine.metrics()),
            engine: engine.handle(),
            control: Arc::clone(engine.metrics_control()),
        }
    }

    fn capture(&self) -> Result<(Snapshot, Option<String>)> {
        let capture_start_ns = self.control.capture_ns();
        let generation = self.control.generation();
        let level = self.control.level();
        let (process, limitation) = match sample_process() {
            Ok(process) => (process, None),
            Err(error) => (
                ProcessSample::default(),
                Some(format!("Process sampling unavailable: {error:#}")),
            ),
        };
        let engine = engine_json(&self.metrics.snapshot());
        let mut runtime = if level == MetricsLevel::Off {
            json!({})
        } else {
            serde_json::to_value(self.runtime.metrics())?
        };
        if level == MetricsLevel::Basic
            && let Some(workers) = runtime["workers"].as_array_mut()
        {
            for fields in workers.iter_mut().filter_map(Value::as_object_mut) {
                for key in [
                    "tick_ns_sum",
                    "tick",
                    "timed_ticks",
                    "tick_histogram",
                    "tick_mean_ns",
                    "tick_p95_ns",
                    "stats_hook_ns",
                    "stats_hook_mean_ns",
                ] {
                    fields.remove(key);
                }
            }
        }
        let native = self.engine.backend_metrics();
        let backend = native.available.then(|| json!({
            "kind":native.kind,"available":true,"instrumentation":native.instrumentation,
            "alive_tasks":native.alive_tasks,"global_queue_depth":native.global_queue_depth,
            "workers":native.workers.iter().map(|w| json!({"index":w.index,"busy_ns":w.busy_ns,"park_count":w.park_count,"park_unpark_count":w.park_unpark_count})).collect::<Vec<_>>()
        }));
        let wall_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)?
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        let capture_end_ns = self.control.capture_ns();
        ensure!(
            generation == self.control.generation(),
            "metrics level changed during snapshot"
        );
        Ok((
            Snapshot {
                capture_start_ns,
                capture_end_ns,
                wall_ns,
                metrics_generation: generation,
                engine,
                runtime,
                backend,
                process,
            },
            limitation,
        ))
    }
}

fn extend_metrics(base: &mut Value, fields: Value) {
    let Value::Object(fields) = fields else {
        unreachable!("metrics fields are an object")
    };
    base.as_object_mut().expect("metrics object").extend(fields);
}

pub(crate) fn engine_json(snapshot: &swactor_engine::EngineMetricsSnapshot) -> Value {
    if snapshot.level == MetricsLevel::Off {
        return json!({});
    }
    let detailed = snapshot.timing_available;
    let tasks = snapshot.tasks.iter().map(|t| {
        let mut value = json!({"kind":t.kind.label(),"spawned":t.spawned,"completed":t.completed,"cancelled":t.cancelled,"active":t.active,"peak_active":t.peak_active,"polls":t.polls});
        if detailed {
            extend_metrics(&mut value, json!({"wait_ns":t.wait_ns,"run_ns":t.run_ns,"pending_ns":t.pending_ns,"lifetime_ns":t.lifetime_ns,"wait_histogram":t.wait_histogram,"run_histogram":t.run_histogram,"pending_histogram":t.pending_histogram,"lifetime_histogram":t.lifetime_histogram}));
        }
        value
    }).collect::<Vec<_>>();
    let b = &snapshot.blocking;
    let mut blocking = json!({"submitted":b.submitted,"started":b.started,"completed":b.completed,"panicked":b.panicked,"discarded":b.discarded,"active":b.active});
    if detailed {
        extend_metrics(
            &mut blocking,
            json!({"queue_ns":b.queue_ns,"run_ns":b.run_ns,"queue_histogram":b.queue_histogram,"run_histogram":b.run_histogram}),
        );
    }
    let t = &snapshot.timer;
    let mut timer = json!({"armed":t.armed,"fired":t.fired,"cancelled":t.cancelled});
    if detailed {
        extend_metrics(
            &mut timer,
            json!({"late_ns":t.late_ns,"max_late_ns":t.max_late_ns,"lateness_histogram":t.lateness_histogram}),
        );
    }
    let core = snapshot.core.iter().map(|c| {
        let mut value = json!({"worker":c.worker,"polls":c.polls,"busy_polls":c.busy_polls,"idle_polls":c.idle_polls,"parks":c.parks});
        if detailed {
            extend_metrics(&mut value, json!({"park_ns":c.park_ns,"park_histogram":c.park_histogram}));
        }
        value
    }).collect::<Vec<_>>();
    json!({"tasks":tasks,"blocking":blocking,"timer":timer,"core":core})
}

fn capabilities(snapshot: &Snapshot, limitation: Option<String>) -> Capabilities {
    let mut limitations = vec![
        "Process cost includes diagnostic writer/profiler threads; engine aggregates exclude them.".into(),
        "Process runqueue delta unavailable: exited threads prevent complete cumulative sampling.".into(),
        "Operator aggregates include concurrent activity; probe traffic is included, probe child resources are not captured.".into(),
        "Peak and queue/mailbox maxima are lifetime maxima, not trace-window maxima.".into(),
    ];
    if !cfg!(target_os = "linux") {
        limitations
            .push("Process CPU, RSS and thread sampling unavailable on this platform.".into());
    }
    if snapshot.backend.is_none() {
        limitations.push("Backend-native metrics unavailable.".into());
    }
    if let Some(limitation) = limitation {
        limitations.push(limitation);
    }
    if cfg!(target_os = "linux")
        && (snapshot.process.rss_bytes.is_none() || snapshot.process.threads.is_none())
    {
        limitations.push("Some process gauges are unavailable in /proc/self/status.".into());
    }
    Capabilities {
        process_cpu: snapshot.process.cpu_user_ns.is_some()
            && snapshot.process.cpu_system_ns.is_some(),
        rss: snapshot.process.rss_bytes.is_some(),
        threads: snapshot.process.threads.is_some(),
        runqueue: false,
        backend: snapshot.backend.is_some(),
        limitations,
    }
}

/// Restores even if capture, transport, handler cancellation, or shutdown fails.
pub(crate) struct LevelGuard {
    control: Arc<MetricsControl>,
    previous: MetricsLevel,
}
impl LevelGuard {
    pub(crate) fn new(control: Arc<MetricsControl>, level: MetricsLevel) -> Self {
        let previous = control.set_level(level);
        Self { control, previous }
    }
}
impl Drop for LevelGuard {
    fn drop(&mut self) {
        self.control.set_level(self.previous);
    }
}
struct Lease<'a> {
    slot: &'a LeaseSlot,
    level: Option<LevelGuard>,
}

#[derive(Default)]
pub(crate) struct LeaseSlot {
    busy: AtomicBool,
}
impl LeaseSlot {
    fn acquire(&self, control: Arc<MetricsControl>, level: MetricsLevel) -> Result<Lease<'_>> {
        ensure!(
            self.busy
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok(),
            "operator measurement busy"
        );
        Ok(Lease {
            slot: self,
            level: Some(LevelGuard::new(control, level)),
        })
    }
}
impl Drop for Lease<'_> {
    fn drop(&mut self) {
        // Restore before publishing availability to the next connection.
        drop(self.level.take());
        self.slot.busy.store(false, Ordering::Release);
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct WireSnapshot {
    schema_version: u32,
    run_id: String,
    build: String,
    process: ProcessIdentity,
    previous: String,
    effective: String,
    capabilities: Capabilities,
    snapshot: Snapshot,
}

fn packet(source: &Source, run_id: [u8; 16], previous: MetricsLevel) -> Result<WireSnapshot> {
    let (snapshot, limitation) = source.capture()?;
    Ok(WireSnapshot {
        schema_version: 1,
        run_id: format!("{:032x}", u128::from_be_bytes(run_id)),
        build: build().into(),
        process: identity(),
        previous: level_name(previous).into(),
        effective: level_name(source.control.level()).into(),
        capabilities: capabilities(&snapshot, limitation),
        snapshot,
    })
}

async fn send_snapshot(
    stream: &mut (impl AsyncWrite + Unpin),
    phase: u8,
    snapshot: &WireSnapshot,
) -> Result<()> {
    let bytes = serde_json::to_vec(snapshot)?;
    ensure!(
        bytes.len() <= MAX_SNAPSHOT,
        "measurement snapshot exceeds 16 MiB"
    );
    let count = bytes.len().div_ceil(MAX_MEASUREMENT_CHUNK);
    for (index, bytes) in bytes.chunks(MAX_MEASUREMENT_CHUNK).enumerate() {
        write_frame(
            stream,
            &Frame::MeasureSnapshotChunk {
                phase,
                index: index as u32,
                final_chunk: index + 1 == count,
                bytes: bytes.to_vec(),
            },
        )
        .await?;
    }
    Ok(())
}

async fn receive_snapshot(
    stream: &mut (impl AsyncRead + Unpin),
    phase: u8,
) -> Result<WireSnapshot> {
    let mut bytes = Vec::new();
    let mut expected = 0;
    loop {
        match read_frame(stream)
            .await?
            .context("operator disconnected during measurement")?
        {
            Frame::MeasureSnapshotChunk {
                phase: actual,
                index,
                final_chunk,
                bytes: chunk,
            } => {
                ensure!(
                    actual == phase && index == expected,
                    "out-of-order measurement chunk"
                );
                ensure!(
                    bytes.len() + chunk.len() <= MAX_SNAPSHOT,
                    "measurement snapshot exceeds 16 MiB"
                );
                bytes.extend_from_slice(&chunk);
                if final_chunk {
                    return serde_json::from_slice(&bytes)
                        .context("invalid measurement snapshot JSON");
                }
                expected += 1;
            }
            Frame::Error(error) => bail!("operator measurement: {error}"),
            _ => bail!("unexpected measurement response"),
        }
    }
}

pub(crate) async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
    source: &Source,
    slot: &LeaseSlot,
    described: bool,
    stream: &mut S,
    run_id: [u8; 16],
    level: u8,
) -> Result<()> {
    ensure!(described, "measurement requires the build handshake");
    let lease = slot.acquire(Arc::clone(&source.control), decode_level(level)?)?;
    let previous = lease
        .level
        .as_ref()
        .expect("live measurement lease")
        .previous;
    send_snapshot(stream, 0, &packet(source, run_id, previous)?).await?;
    match read_frame(stream)
        .await?
        .context("measurement connection closed")?
    {
        Frame::MeasureEnd { run_id: end } if end == run_id => {}
        _ => bail!("expected matching measurement end"),
    }
    send_snapshot(stream, 1, &packet(source, run_id, previous)?).await?;
    drop(lease);
    write_frame(stream, &Frame::MeasureReleased { run_id }).await
}

#[cfg(not(test))]
pub(crate) struct Session {
    stream: Option<crate::local_control::LocalStream>,
    run_id: [u8; 16],
    before: WireSnapshot,
}

#[cfg(not(test))]
impl Session {
    pub(crate) async fn begin(id: &str, level: MetricsLevel) -> Result<Self> {
        let run_id = wire_id(id)?;
        let bootstrap =
            crate::bootstrap::Bootstrap::load(&crate::bootstrap::Bootstrap::default_path()?)?;
        let mut stream = crate::local_control::connect(bootstrap.operator_public_key).await?;
        // Any failure drops the owned socket immediately, releasing the server lease.
        crate::shell_cli::handshake(&mut stream).await?;
        write_frame(
            &mut stream,
            &Frame::MeasureBegin {
                run_id,
                level: match level {
                    MetricsLevel::Off => 0,
                    MetricsLevel::Basic => 1,
                    MetricsLevel::Detailed => 2,
                },
            },
        )
        .await?;
        let before = receive_snapshot(&mut stream, 0).await?;
        validate_packet(&before, id, level)?;
        Ok(Self {
            stream: Some(stream),
            run_id,
            before,
        })
    }

    pub(crate) async fn finish(mut self, request_origin: &str) -> Result<Value> {
        let mut stream = self
            .stream
            .take()
            .context("measurement connection closed")?;
        write_frame(
            &mut stream,
            &Frame::MeasureEnd {
                run_id: self.run_id,
            },
        )
        .await?;
        let after = receive_snapshot(&mut stream, 1).await?;
        match read_frame(&mut stream).await? {
            Some(Frame::MeasureReleased { run_id }) if run_id == self.run_id => {}
            Some(Frame::Error(error)) => bail!("operator measurement release: {error}"),
            _ => bail!("operator did not acknowledge measurement release"),
        }
        drop(stream);
        combine(self.before, after, "operator", request_origin)
    }
}

fn validate_packet(packet: &WireSnapshot, id: &str, level: MetricsLevel) -> Result<()> {
    ensure!(
        packet.schema_version == 1 && packet.run_id == id && packet.build == build(),
        "measurement identity/build mismatch"
    );
    ensure!(
        packet.effective == level_name(level),
        "operator applied incorrect metrics level"
    );
    ensure!(
        packet.snapshot.capture_start_ns <= packet.snapshot.capture_end_ns,
        "invalid measurement capture ordering"
    );
    Ok(())
}

fn combine(
    mut before: WireSnapshot,
    mut after: WireSnapshot,
    role: &str,
    origin: &str,
) -> Result<Value> {
    ensure!(
        before.schema_version == 1
            && after.schema_version == 1
            && before.run_id == after.run_id
            && before.build == after.build
            && before.process == after.process,
        "measurement process identity changed"
    );
    ensure!(
        before.effective == after.effective
            && before.previous == after.previous
            && before.snapshot.metrics_generation == after.snapshot.metrics_generation,
        "metrics recording interval changed"
    );
    ensure!(
        before.snapshot.capture_start_ns <= before.snapshot.capture_end_ns
            && before.snapshot.capture_end_ns <= after.snapshot.capture_start_ns
            && after.snapshot.capture_start_ns <= after.snapshot.capture_end_ns,
        "invalid measurement interval ordering"
    );
    let caps = &mut before.capabilities;
    caps.process_cpu &= after.capabilities.process_cpu;
    caps.rss &= after.capabilities.rss;
    caps.threads &= after.capabilities.threads;
    caps.backend &= after.capabilities.backend;
    for limitation in after.capabilities.limitations {
        if !caps.limitations.contains(&limitation) {
            caps.limitations.push(limitation);
        }
    }
    for snapshot in [&mut before.snapshot, &mut after.snapshot] {
        if !caps.process_cpu {
            snapshot.process.cpu_user_ns = None;
            snapshot.process.cpu_system_ns = None;
        }
        if !caps.rss {
            snapshot.process.rss_bytes = None;
        }
        if !caps.threads {
            snapshot.process.threads = None;
        }
        if !caps.backend {
            snapshot.backend = None;
        }
    }
    Ok(
        json!({"schema_version":1,"run_id":before.run_id,"role":role,"build":before.build,"process":before.process,
        "metrics":{"requested":before.effective,"request_origin":origin,"previous":before.previous,"effective":after.effective},
        "capabilities":before.capabilities,"before":before.snapshot,"after":after.snapshot}),
    )
}

pub(crate) struct ClientCapture {
    source: Source,
    guard: LevelGuard,
    before: WireSnapshot,
}
impl ClientCapture {
    pub(crate) fn begin(source: Source, id: &str, level: MetricsLevel) -> Result<Self> {
        let guard = LevelGuard::new(Arc::clone(&source.control), level);
        let before = packet(&source, wire_id(id)?, guard.previous)?;
        validate_packet(&before, id, level)?;
        Ok(Self {
            source,
            guard,
            before,
        })
    }
    pub(crate) fn finish(self, origin: &str) -> Result<Value> {
        let after = packet(
            &self.source,
            wire_id(&self.before.run_id)?,
            self.guard.previous,
        )?;
        combine(self.before, after, "client", origin)
    }
}

#[cfg(not(test))]
pub(crate) fn write_sidecar(path: &std::path::Path, value: &Value) -> Result<()> {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .with_context(|| format!("create metrics sidecar {}", path.display()))?;
    serde_json::to_writer(&mut file, value)?;
    file.write_all(b"\n")?;
    file.flush()
        .with_context(|| format!("flush metrics sidecar {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use swactor::runtime::RuntimeParts;
    use swactor_engine::{TokioBackend, TokioConfig};
    use tokio::io::AsyncWriteExt;

    fn source() -> (Engine, Source) {
        let parts = RuntimeParts::new(Default::default());
        let runtime = parts.runtime().clone();
        let engine = Engine::new(
            parts,
            TokioBackend::new(TokioConfig {
                worker_threads: 1,
                ..Default::default()
            })
            .unwrap(),
        )
        .unwrap();
        let source = Source::new(runtime, &engine);
        (engine, source)
    }

    #[test]
    fn lease_is_exclusive_and_restores_on_drop() {
        let control = Arc::new(MetricsControl::default());
        let slot = LeaseSlot::default();
        let lease = slot
            .acquire(control.clone(), MetricsLevel::Detailed)
            .unwrap();
        assert_eq!(control.level(), MetricsLevel::Detailed);
        assert!(slot.acquire(control.clone(), MetricsLevel::Off).is_err());
        drop(lease);
        assert_eq!(control.level(), MetricsLevel::Basic);
        drop(slot.acquire(control.clone(), MetricsLevel::Off).unwrap());
        assert_eq!(control.level(), MetricsLevel::Basic);
    }

    #[test]
    fn snapshots_follow_level_and_preserve_process_identity() {
        let (_engine, source) = source();
        for level in [
            MetricsLevel::Off,
            MetricsLevel::Basic,
            MetricsLevel::Detailed,
        ] {
            let capture = ClientCapture::begin(source.clone(), &run_id(), level).unwrap();
            let value = capture.finish("explicit").unwrap();
            assert_eq!(value["schema_version"], 1);
            assert_eq!(value["metrics"]["effective"], level_name(level));
            assert_eq!(source.control.level(), MetricsLevel::Basic);
            if level == MetricsLevel::Off {
                assert_eq!(value["before"]["engine"], json!({}));
            } else {
                assert_eq!(
                    value["before"]["engine"]["blocking"]["queue_histogram"].is_object(),
                    level == MetricsLevel::Detailed
                );
            }
        }
    }

    #[test]
    fn local_protocol_chunks_release_and_rejects_missing_handshake() {
        let (engine, source) = source();
        crate::test_support::run(engine.task_spawner(), async move {
            let slot = LeaseSlot::default();
            let (mut server, mut client) = tokio::io::duplex(16384);
            assert!(
                serve(&source, &slot, false, &mut server, [1; 16], 2)
                    .await
                    .is_err()
            );
            let server_run = serve(&source, &slot, true, &mut server, [1; 16], 2);
            let client_run = async {
                let before = receive_snapshot(&mut client, 0).await.unwrap();
                assert_eq!(before.effective, "detailed");
                write_frame(&mut client, &Frame::MeasureEnd { run_id: [1; 16] })
                    .await
                    .unwrap();
                let after = receive_snapshot(&mut client, 1).await.unwrap();
                assert!(combine(before, after, "operator", "default").is_ok());
                assert_eq!(
                    read_frame(&mut client).await.unwrap(),
                    Some(Frame::MeasureReleased { run_id: [1; 16] })
                );
            };
            let (result, ()) = tokio::join!(server_run, client_run);
            result.unwrap();
            assert_eq!(source.control.level(), MetricsLevel::Basic);
        });
    }

    #[test]
    fn eof_malformed_end_and_send_failure_restore() {
        let (engine, source) = source();
        crate::test_support::run(engine.task_spawner(), async move {
            for malformed in [false, true] {
                let slot = LeaseSlot::default();
                let (mut server, mut client) = tokio::io::duplex(16384);
                let server_run = serve(&source, &slot, true, &mut server, [1; 16], 2);
                let client_run = async {
                    receive_snapshot(&mut client, 0).await.unwrap();
                    if malformed {
                        write_frame(&mut client, &Frame::MeasureEnd { run_id: [2; 16] })
                            .await
                            .unwrap();
                    }
                    client.shutdown().await.unwrap();
                };
                let (result, ()) = tokio::join!(server_run, client_run);
                assert!(result.is_err());
                assert_eq!(source.control.level(), MetricsLevel::Basic);
                assert!(!slot.busy.load(Ordering::Acquire));
            }
            let slot = LeaseSlot::default();
            let (mut server, client) = tokio::io::duplex(1);
            drop(client);
            assert!(
                serve(&source, &slot, true, &mut server, [1; 16], 2)
                    .await
                    .is_err()
            );
            assert_eq!(source.control.level(), MetricsLevel::Basic);
        });
    }

    #[test]
    fn cancelling_handler_restores_lease_before_reuse() {
        let (engine, source) = source();
        crate::test_support::run(engine.task_spawner(), async move {
            let slot = LeaseSlot::default();
            let (mut server, mut client) = tokio::io::duplex(16384);
            let mut handler = Box::pin(serve(&source, &slot, true, &mut server, [1; 16], 2));
            tokio::select! {
                result = &mut handler => panic!("handler unexpectedly stopped: {result:?}"),
                before = receive_snapshot(&mut client, 0) => { before.unwrap(); }
            }
            assert_eq!(source.control.level(), MetricsLevel::Detailed);
            drop(handler);
            assert_eq!(source.control.level(), MetricsLevel::Basic);
            let replacement = slot
                .acquire(source.control.clone(), MetricsLevel::Off)
                .unwrap();
            assert_eq!(source.control.level(), MetricsLevel::Off);
            drop(replacement);
            assert_eq!(source.control.level(), MetricsLevel::Basic);
        });
    }

    #[test]
    fn generation_and_identity_changes_fail_sidecar_assembly() {
        let (_engine, source) = source();
        let before = packet(&source, [3; 16], MetricsLevel::Basic).unwrap();
        let mut after = packet(&source, [3; 16], MetricsLevel::Basic).unwrap();
        after.process.instance_id = run_id();
        assert!(combine(before.clone(), after, "operator", "default").is_err());
        let capture =
            ClientCapture::begin(source.clone(), &run_id(), MetricsLevel::Detailed).unwrap();
        source.control.set_level(MetricsLevel::Basic);
        source.control.set_level(MetricsLevel::Detailed);
        assert!(capture.finish("default").is_err());
        assert_eq!(source.control.level(), MetricsLevel::Basic);
    }

    #[test]
    fn unavailable_resources_are_omitted_at_both_endpoints() {
        let (_engine, source) = source();
        let before = packet(&source, [3; 16], MetricsLevel::Basic).unwrap();
        let mut after = packet(&source, [3; 16], MetricsLevel::Basic).unwrap();
        after.capabilities.process_cpu = false;
        after.capabilities.rss = false;
        after.capabilities.threads = false;
        after
            .capabilities
            .limitations
            .push("Process sampling unavailable: denied".into());
        after.snapshot.process = ProcessSample::default();
        let value = combine(before, after, "client", "explicit").unwrap();
        assert_eq!(value["before"]["process"], json!({}));
        assert_eq!(value["after"]["process"], json!({}));
        assert_eq!(value["capabilities"]["process_cpu"], false);
    }

    #[test]
    fn multiple_chunks_roundtrip_and_duplicate_final_is_rejected() {
        let (engine, source) = source();
        crate::test_support::run(engine.task_spawner(), async move {
            let mut snapshot = packet(&source, [4; 16], MetricsLevel::Basic).unwrap();
            snapshot
                .capabilities
                .limitations
                .push("x".repeat(MAX_MEASUREMENT_CHUNK * 3));
            let mut bytes = Vec::new();
            send_snapshot(&mut bytes, 0, &snapshot).await.unwrap();
            // A second final response cannot masquerade as the after snapshot.
            send_snapshot(&mut bytes, 0, &snapshot).await.unwrap();
            let mut reader = bytes.as_slice();
            let received = receive_snapshot(&mut reader, 0).await.unwrap();
            assert_eq!(received.capabilities, snapshot.capabilities);
            assert!(receive_snapshot(&mut reader, 1).await.is_err());
        });
    }

    #[test]
    fn malformed_chunks_and_oversize_are_rejected() {
        engine_test!({
            for frame in [
                Frame::MeasureSnapshotChunk {
                    phase: 1,
                    index: 0,
                    final_chunk: true,
                    bytes: b"{}".to_vec(),
                },
                Frame::MeasureSnapshotChunk {
                    phase: 0,
                    index: 1,
                    final_chunk: true,
                    bytes: b"{}".to_vec(),
                },
                Frame::MeasureSnapshotChunk {
                    phase: 0,
                    index: 0,
                    final_chunk: true,
                    bytes: vec![255],
                },
            ] {
                let mut bytes = Vec::new();
                write_frame(&mut bytes, &frame).await.unwrap();
                assert!(receive_snapshot(&mut bytes.as_slice(), 0).await.is_err());
            }
            let (mut writer, mut reader) = tokio::io::duplex(16384);
            let send = async {
                for index in 0..=(MAX_SNAPSHOT / MAX_MEASUREMENT_CHUNK) {
                    if write_frame(
                        &mut writer,
                        &Frame::MeasureSnapshotChunk {
                            phase: 0,
                            index: index as u32,
                            final_chunk: false,
                            bytes: vec![b' '; MAX_MEASUREMENT_CHUNK],
                        },
                    )
                    .await
                    .is_err()
                    {
                        break;
                    }
                }
            };
            let receive = async {
                assert!(receive_snapshot(&mut reader, 0).await.is_err());
                drop(reader);
            };
            tokio::join!(send, receive);
        });
    }
}
