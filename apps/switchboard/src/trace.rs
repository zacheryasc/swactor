//! Session-owned, bounded tracing. Producers never serialize, allocate, or wait.
//! Only explicit successful completion writes a reliable footer; Drop aborts.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};
use crossbeam_queue::ArrayQueue;
use serde::Serialize;
use swactor_engine::{BlockingWorkSender, OwnedIoThread};

const CAPACITY: usize = 65_536;
const RUNNING: u8 = 0;
const FINISH: u8 = 1;
const ABORT: u8 = 2;

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Handshake,
    Open,
    Ready,
    Read,
    Sent,
    Eof,
    Closed,
    Recv,
    Written,
    Exit,
    Error,
    ProbeSent,
    ProbeRecv,
    ProbeMissed,
}

#[derive(Clone, Copy)]
pub(crate) enum Stream {
    Control,
    Stdin,
    Stdout,
    Stderr,
    Resize,
}

impl Stream {
    fn name(self) -> &'static str {
        match self {
            Self::Control => "control",
            Self::Stdin => "stdin",
            Self::Stdout => "stdout",
            Self::Stderr => "stderr",
            Self::Resize => "resize",
        }
    }
}

#[derive(Clone, Copy)]
struct Event {
    t_ns: u64,
    event_id: u64,
    kind: Kind,
    stream: Stream,
    bytes: u64,
    chunk_id: Option<u64>,
    status: Option<i32>,
    seq: Option<u64>,
}

struct Shared {
    queue: ArrayQueue<Event>,
    start: Instant,
    state: AtomicU8,
    sleeping: AtomicBool,
    worker: OnceLock<std::thread::Thread>,
    attempted: AtomicU64,
    dropped: AtomicU64,
    high_water: AtomicUsize,
    stdin: AtomicU64,
    stdout: AtomicU64,
    stderr: AtomicU64,
    chunks: [AtomicU64; 3],
    elapsed_ns: AtomicU64,
    detached: AtomicBool,
    created: AtomicBool,
}

impl Shared {
    fn new(capacity: usize) -> Self {
        Self {
            queue: ArrayQueue::new(capacity),
            start: Instant::now(),
            state: AtomicU8::new(RUNNING),
            sleeping: AtomicBool::new(false),
            worker: OnceLock::new(),
            attempted: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            high_water: AtomicUsize::new(0),
            stdin: AtomicU64::new(0),
            stdout: AtomicU64::new(0),
            stderr: AtomicU64::new(0),
            chunks: std::array::from_fn(|_| AtomicU64::new(0)),
            elapsed_ns: AtomicU64::new(0),
            detached: AtomicBool::new(false),
            created: AtomicBool::new(false),
        }
    }

    fn wake(&self) {
        if self.sleeping.swap(false, Ordering::AcqRel)
            && let Some(worker) = self.worker.get()
        {
            worker.unpark();
        }
    }

    fn elapsed(&self) -> u64 {
        self.start.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }
}

/// Borrowed by session pumps. The owner cannot finish while a pump borrows it.
pub(crate) struct Sink {
    shared: Arc<Shared>,
}

impl Sink {
    fn push(&self, mut event: Event) {
        let shared = &self.shared;
        event.t_ns = shared.elapsed();
        event.event_id = shared.attempted.fetch_add(1, Ordering::Relaxed);
        if shared.queue.push(event).is_err() {
            shared.dropped.fetch_add(1, Ordering::Relaxed);
            shared
                .high_water
                .fetch_max(shared.queue.capacity(), Ordering::Relaxed);
        } else {
            // Include our admission even if the consumer immediately takes it.
            shared
                .high_water
                .fetch_max(shared.queue.len().max(1), Ordering::Relaxed);
        }
        shared.wake();
    }

    pub(crate) fn exit(&self, status: i32) {
        self.push(Event {
            t_ns: 0,
            event_id: 0,
            kind: Kind::Exit,
            stream: Stream::Control,
            bytes: 0,
            chunk_id: None,
            status: Some(status),
            seq: None,
        });
    }

    pub(crate) fn probe(&self, kind: Kind, seq: u64, bytes: usize) {
        self.push(Event {
            t_ns: 0,
            event_id: 0,
            kind,
            stream: Stream::Control,
            bytes: bytes as u64,
            chunk_id: None,
            status: None,
            seq: Some(seq),
        });
    }
}

/// Returns the per-stream chunk identity for a read/receive; pass it to sent/written.
pub(crate) fn record(
    sink: Option<&Sink>,
    kind: Kind,
    stream: Stream,
    bytes: usize,
    chunk: Option<u64>,
) -> u64 {
    let Some(sink) = sink else {
        return 0;
    };
    let shared = &sink.shared;
    let index = match stream {
        Stream::Stdin => Some(0),
        Stream::Stdout => Some(1),
        Stream::Stderr => Some(2),
        _ => None,
    };
    let chunk_id = chunk.or_else(|| {
        if matches!(kind, Kind::Read | Kind::Recv) {
            index.map(|i| shared.chunks[i].fetch_add(1, Ordering::Relaxed))
        } else {
            None
        }
    });
    let total = match (kind, stream) {
        (Kind::Sent, Stream::Stdin) => Some(&shared.stdin),
        (Kind::Recv, Stream::Stdout) => Some(&shared.stdout),
        (Kind::Recv, Stream::Stderr) => Some(&shared.stderr),
        _ => None,
    };
    if let Some(total) = total {
        total.fetch_add(bytes as u64, Ordering::Relaxed);
    }
    if matches!(kind, Kind::Closed) {
        shared.detached.store(true, Ordering::Relaxed);
    }
    sink.push(Event {
        t_ns: 0,
        event_id: 0,
        kind,
        stream,
        bytes: bytes as u64,
        chunk_id,
        status: None,
        seq: None,
    });
    chunk_id.unwrap_or(0)
}

pub(crate) struct Session {
    sink: Sink,
    worker: Option<OwnedIoThread<Result<()>>>,
    path: PathBuf,
    publish: Option<PathBuf>,
}

impl Session {
    /// Explicit paths are already staged by the caller. Raw environment traces
    /// stage beside their destination and publish without replacing existing files.
    pub(crate) fn start(
        blocking: &BlockingWorkSender,
        path: PathBuf,
        info: Option<String>,
        progress: bool,
        raw: bool,
    ) -> Result<Self> {
        let publish = raw.then(|| path.clone());
        let path = if raw {
            ensure!(
                !path.exists(),
                "trace destination already exists: {}",
                path.display()
            );
            let name = path
                .file_name()
                .context("trace destination has no filename")?
                .to_string_lossy();
            path.with_file_name(format!(".{name}.{:032x}.staging", rand::random::<u128>()))
        } else {
            path
        };
        let shared = Arc::new(Shared::new(CAPACITY));
        let wall_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .context("system clock predates Unix epoch")?
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        let writer_shared = shared.clone();
        let writer_path = path.clone();
        let worker = blocking
            .diagnostic()
            .spawn_owned_thread("switchboard-trace", move || {
                let _ = writer_shared.worker.set(std::thread::current());
                let result = write_trace(
                    &writer_shared,
                    &writer_path,
                    info.as_deref(),
                    wall_ns,
                    progress,
                );
                if progress {
                    eprint!("\r\x1b[2K");
                }
                result
            })
            .context("starting trace writer")?;
        Ok(Self {
            sink: Sink { shared },
            worker: Some(worker),
            path,
            publish,
        })
    }

    pub(crate) fn sink(&self) -> &Sink {
        &self.sink
    }

    /// End the session clock before after-snapshots and writer completion.
    pub(crate) fn end_window(&self) {
        let _ = self.sink.shared.elapsed_ns.compare_exchange(
            0,
            self.sink.shared.elapsed().max(1),
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
    }

    pub(crate) fn finish(mut self) -> Result<()> {
        self.close(FINISH);
        let result = self.join();
        if let Err(error) = result {
            return self.failure(error);
        }
        if let Some(destination) = &self.publish {
            // Linking creates the completion marker atomically and refuses a collision.
            if let Err(error) = std::fs::hard_link(&self.path, destination)
                .with_context(|| format!("publishing raw trace {}", destination.display()))
            {
                return self.failure(error);
            }
            if let Err(error) = self.remove_staging() {
                let rollback = std::fs::remove_file(destination);
                return Err(match rollback {
                    Ok(()) => error,
                    Err(cleanup) => {
                        error.context(format!("removing published trace failed: {cleanup}"))
                    }
                });
            }
        }
        self.sink.shared.created.store(false, Ordering::Relaxed);
        Ok(())
    }

    pub(crate) fn abort(mut self) -> Result<()> {
        self.close(ABORT);
        let joined = self.join();
        let removed = self.remove_staging();
        match (joined, removed) {
            (Err(error), Err(cleanup)) => {
                Err(error.context(format!("removing trace staging failed: {cleanup:#}")))
            }
            (Err(error), _) | (_, Err(error)) => Err(error),
            _ => Ok(()),
        }
    }

    fn close(&self, state: u8) {
        self.end_window();
        self.sink.shared.state.store(state, Ordering::Release);
        self.sink.shared.wake();
    }

    fn join(&mut self) -> Result<()> {
        if let Some(worker) = self.worker.take() {
            worker.join().map_err(|panic| {
                let reason = panic
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| panic.downcast_ref::<&str>().copied())
                    .unwrap_or("unknown panic");
                anyhow::anyhow!("trace writer panicked: {reason}")
            })??;
        }
        Ok(())
    }

    fn remove_staging(&self) -> Result<()> {
        if self.sink.shared.created.load(Ordering::Relaxed) {
            std::fs::remove_file(&self.path)
                .with_context(|| format!("removing trace staging {}", self.path.display()))?;
            self.sink.shared.created.store(false, Ordering::Relaxed);
        }
        Ok(())
    }

    fn failure(&self, error: anyhow::Error) -> Result<()> {
        match self.remove_staging() {
            Ok(()) => Err(error),
            Err(cleanup) => Err(error.context(format!("trace cleanup failed: {cleanup:#}"))),
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if self.worker.is_some() {
            self.close(ABORT);
            if let Err(error) = self.join() {
                eprintln!("switchboard trace abort: {error:#}");
            }
        }
        if let Err(error) = self.remove_staging() {
            eprintln!("switchboard trace abort: {error:#}");
        }
    }
}

#[derive(Serialize)]
struct EventLine {
    t_ns: u64,
    event_id: u64,
    dir: &'static str,
    phase: &'static str,
    bytes: u64,
    kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    chunk_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    seq: Option<u64>,
}

fn line(writer: &mut impl Write, value: &impl Serialize) -> Result<()> {
    serde_json::to_writer(&mut *writer, value).context("serializing trace event")?;
    writer.write_all(b"\n").context("writing trace event")
}

fn event_line(event: Event) -> EventLine {
    let (dir, phase) = match event.kind {
        Kind::Handshake => ("meta", "handshake"),
        Kind::Open => ("out", "open"),
        Kind::Ready => ("in", "ready"),
        Kind::Read => ("in", "read"),
        Kind::Sent => ("in", "sent"),
        Kind::Eof => ("in", "eof"),
        Kind::Closed => ("in", "closed"),
        Kind::Recv => ("out", "recv"),
        Kind::Written => ("out", "written"),
        Kind::Exit => ("out", "exit"),
        Kind::Error => ("out", "error"),
        Kind::ProbeSent => ("probe", "sent"),
        Kind::ProbeRecv => ("probe", "recv"),
        Kind::ProbeMissed => ("probe", "missed"),
    };
    EventLine {
        t_ns: event.t_ns,
        event_id: event.event_id,
        dir,
        phase,
        bytes: event.bytes,
        kind: event.stream.name(),
        chunk_id: event.chunk_id,
        status: event.status,
        seq: event.seq,
    }
}

fn write_trace(
    shared: &Shared,
    path: &Path,
    info: Option<&str>,
    wall_ns: u64,
    progress: bool,
) -> Result<()> {
    let mut writer: Option<BufWriter<File>> = None;
    let mut handshake = None;
    let mut written = 0u64;
    let mut last_progress = 0;
    loop {
        if shared.state.load(Ordering::Acquire) == ABORT {
            return Ok(());
        }
        if let Some(event) = shared.queue.pop() {
            if writer.is_none() && matches!(event.kind, Kind::Handshake) {
                ensure!(
                    handshake.replace(event).is_none(),
                    "trace recorded duplicate handshake metadata"
                );
                continue;
            }
            if writer.is_none() {
                let file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(path)
                    .with_context(|| format!("creating trace staging {}", path.display()))?;
                shared.created.store(true, Ordering::Relaxed);
                let mut output = BufWriter::new(file);
                let mut header = serde_json::json!({"schema_version": 2, "t_ns": 0, "dir": "meta", "phase": "start", "bytes": 0, "kind": "control", "wall_ns": wall_ns, "info": info});
                if let Some(metadata) =
                    info.and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
                {
                    for key in [
                        "run_id",
                        "client_metrics",
                        "operator_metrics",
                        "client_metrics_level",
                        "operator_metrics_level",
                    ] {
                        if let Some(value) = metadata.get(key) {
                            header[key] = value.clone();
                        }
                    }
                    if let Some(build) = metadata.get("client_build") {
                        header["build"] = build.clone();
                    }
                }
                line(&mut output, &header)?;
                if let Some(event) = handshake.take() {
                    line(&mut output, &event_line(event))?;
                    written += 1;
                }
                writer = Some(output);
            }
            line(
                writer.as_mut().expect("created on first event"),
                &event_line(event),
            )?;
            written += 1;
            if progress && event.t_ns.saturating_sub(last_progress) >= 250_000_000 {
                last_progress = event.t_ns;
                let bytes = shared.stdin.load(Ordering::Relaxed)
                    + shared.stdout.load(Ordering::Relaxed)
                    + shared.stderr.load(Ordering::Relaxed);
                let seconds = shared.start.elapsed().as_secs_f64();
                eprint!(
                    "\r\x1b[2K  trace {seconds:.1}s  {:.1} MiB  {:.1} MiB/s",
                    bytes as f64 / 1_048_576.0,
                    bytes as f64 / 1_048_576.0 / seconds.max(0.001)
                );
            }
            continue;
        }
        match shared.state.load(Ordering::Acquire) {
            ABORT => return Ok(()),
            FINISH => {
                // State is published only after all borrowed producers have ended.
                // Recheck after acquiring it: the first empty observation may predate
                // the producer's final admission.
                if !shared.queue.is_empty() {
                    continue;
                }
                let Some(mut writer) = writer else {
                    bail!("trace session produced no non-metadata events");
                };
                let elapsed = shared.elapsed_ns.load(Ordering::Relaxed);
                line(
                    &mut writer,
                    &serde_json::json!({
                        "schema_version": 2, "dir": "meta", "phase": "finish", "kind": "control", "bytes": 0,
                        "t_ns": elapsed, "elapsed_ns": elapsed, "status": 0,
                        "outcome": if shared.detached.load(Ordering::Relaxed) { "detached" } else { "success" },
                        "stdin_bytes": shared.stdin.load(Ordering::Relaxed),
                        "stdout_bytes": shared.stdout.load(Ordering::Relaxed),
                        "stderr_bytes": shared.stderr.load(Ordering::Relaxed),
                        "attempted_events": shared.attempted.load(Ordering::Relaxed),
                        "written_events": written, "dropped_events": shared.dropped.load(Ordering::Relaxed),
                        "queue_capacity": shared.queue.capacity(), "queue_high_water": shared.high_water.load(Ordering::Relaxed),
                    }),
                )?;
                return writer.flush().context("flushing trace writer");
            }
            _ => {
                // RMW also acquires an earlier producer's wake even when it
                // observed us awake, before rechecking that producer's queue push.
                shared.sleeping.swap(true, Ordering::AcqRel);
                if !shared.queue.is_empty() || shared.state.load(Ordering::Acquire) != RUNNING {
                    shared.sleeping.store(false, Ordering::Release);
                    continue;
                }
                std::thread::park();
                shared.sleeping.store(false, Ordering::Release);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Directory(PathBuf);

    impl Directory {
        fn new() -> Self {
            let path = std::env::temp_dir()
                .join(format!("switchboard-trace-{:032x}", rand::random::<u128>()));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn trace(&self) -> PathBuf {
            self.0.join("session.jsonl")
        }
    }

    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn sink(capacity: usize) -> Sink {
        Sink {
            shared: Arc::new(Shared::new(capacity)),
        }
    }

    fn finish(sink: &Sink, path: &Path) -> Result<()> {
        sink.shared
            .elapsed_ns
            .store(sink.shared.elapsed(), Ordering::Relaxed);
        sink.shared.state.store(FINISH, Ordering::Release);
        write_trace(&sink.shared, path, None, 123, false)
    }

    fn lines(path: &Path) -> Vec<serde_json::Value> {
        std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn engine() -> swactor_engine::Engine {
        swactor_engine::Engine::new(
            swactor::runtime::RuntimeParts::new(Default::default()),
            swactor_engine::TokioBackend::new(swactor_engine::TokioConfig {
                worker_threads: 1,
                ..Default::default()
            })
            .unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn overflow_keeps_exact_totals_and_reliable_footer_outside_queue() {
        let directory = Directory::new();
        let sink = sink(2);
        for _ in 0..10 {
            record(Some(&sink), Kind::Sent, Stream::Stdin, 3, None);
            record(Some(&sink), Kind::Recv, Stream::Stdout, 5, None);
            record(Some(&sink), Kind::Recv, Stream::Stderr, 7, None);
        }
        assert!(!directory.trace().exists());
        finish(&sink, &directory.trace()).unwrap();
        let events = lines(&directory.trace());
        assert_eq!(events.len(), 4);
        let footer = events.last().unwrap();
        assert_eq!(footer["phase"], "finish");
        assert_eq!(footer["stdin_bytes"], 30);
        assert_eq!(footer["stdout_bytes"], 50);
        assert_eq!(footer["stderr_bytes"], 70);
        assert_eq!(footer["attempted_events"], 30);
        assert_eq!(footer["written_events"], 2);
        assert_eq!(footer["dropped_events"], 28);
        assert_eq!(footer["queue_capacity"], 2);
        assert_eq!(footer["queue_high_water"], 2);
        assert_eq!(footer["outcome"], "success");
    }

    #[test]
    fn chunk_identity_cannot_shift_when_receive_is_dropped() {
        let sink = sink(1);
        let first = record(Some(&sink), Kind::Recv, Stream::Stdout, 1, None);
        let dropped = record(Some(&sink), Kind::Recv, Stream::Stdout, 2, None);
        assert_ne!(first, dropped);
        assert_eq!(sink.shared.queue.pop().unwrap().chunk_id, Some(first));
        record(Some(&sink), Kind::Written, Stream::Stdout, 2, Some(dropped));
        let written = sink.shared.queue.pop().unwrap();
        assert_eq!(written.chunk_id, Some(dropped));
        assert_eq!(written.event_id, 2);
        let stderr = record(Some(&sink), Kind::Recv, Stream::Stderr, 3, None);
        assert_eq!(stderr, 0, "chunk sequences are per stream");
    }

    #[test]
    fn empty_and_metadata_only_sessions_do_not_create_files() {
        let directory = Directory::new();
        for handshake in [false, true] {
            let sink = sink(2);
            if handshake {
                record(Some(&sink), Kind::Handshake, Stream::Control, 0, None);
            }
            let error = finish(&sink, &directory.trace()).unwrap_err();
            assert!(error.to_string().contains("non-metadata"));
            assert!(!directory.trace().exists());
        }
    }

    #[test]
    fn handshake_is_preserved_after_lazy_creation() {
        let directory = Directory::new();
        let sink = sink(2);
        record(Some(&sink), Kind::Handshake, Stream::Control, 0, None);
        record(Some(&sink), Kind::Open, Stream::Control, 0, None);
        finish(&sink, &directory.trace()).unwrap();
        let events = lines(&directory.trace());
        assert_eq!(events[0]["wall_ns"], 123);
        assert_eq!(events[1]["phase"], "handshake");
        assert_eq!(events[2]["phase"], "open");
        assert_eq!(events[3]["written_events"], 2);
    }

    #[test]
    fn owned_finish_drains_and_promotes_header_metadata() {
        let directory = Directory::new();
        let engine = engine();
        let info = serde_json::json!({
            "run_id": "a".repeat(32), "client_metrics": "session.client.metrics.json",
            "operator_metrics": "session.operator.metrics.json",
            "client_metrics_level": "detailed", "operator_metrics_level": "detailed",
            "client_build": "test-build",
        })
        .to_string();
        let session = Session::start(
            &engine.handle().blocking_work_sender(),
            directory.trace(),
            Some(info),
            false,
            false,
        )
        .unwrap();
        record(Some(session.sink()), Kind::Recv, Stream::Stdout, 9, None);
        record(Some(session.sink()), Kind::Closed, Stream::Control, 0, None);
        session.end_window();
        let elapsed = session.sink.shared.elapsed_ns.load(Ordering::Relaxed);
        session.finish().unwrap();
        let events = lines(&directory.trace());
        assert_eq!(events[0]["run_id"], "a".repeat(32));
        assert_eq!(events[0]["client_metrics"], "session.client.metrics.json");
        assert_eq!(events[0]["build"], "test-build");
        assert_eq!(events.last().unwrap()["stdout_bytes"], 9);
        assert_eq!(events.last().unwrap()["outcome"], "detached");
        assert_eq!(events.last().unwrap()["elapsed_ns"], elapsed);
    }

    #[test]
    fn abort_and_drop_never_publish_raw_traces() {
        let directory = Directory::new();
        let engine = engine();
        for explicit in [false, true] {
            let session = Session::start(
                &engine.handle().blocking_work_sender(),
                directory.trace(),
                None,
                false,
                true,
            )
            .unwrap();
            record(Some(session.sink()), Kind::Open, Stream::Control, 0, None);
            let staging = session.path.clone();
            if explicit {
                session.abort().unwrap();
            } else {
                drop(session);
            }
            assert!(!staging.exists());
            assert!(!directory.trace().exists());
        }
        assert_eq!(std::fs::read_dir(&directory.0).unwrap().count(), 0);
    }

    #[test]
    fn raw_finish_publishes_without_overwriting_collisions() {
        let directory = Directory::new();
        let engine = engine();
        let blocking = engine.handle().blocking_work_sender();
        let session = Session::start(&blocking, directory.trace(), None, false, true).unwrap();
        record(Some(session.sink()), Kind::Open, Stream::Control, 0, None);
        session.finish().unwrap();
        let saved = std::fs::read(directory.trace()).unwrap();
        assert!(Session::start(&blocking, directory.trace(), None, false, true).is_err());
        assert_eq!(std::fs::read(directory.trace()).unwrap(), saved);

        let collision = directory.0.join("collision.jsonl");
        let session = Session::start(&blocking, collision.clone(), None, false, true).unwrap();
        record(Some(session.sink()), Kind::Open, Stream::Control, 0, None);
        let staging = session.path.clone();
        std::fs::write(&collision, b"unrelated").unwrap();
        assert!(session.finish().is_err());
        assert_eq!(std::fs::read(&collision).unwrap(), b"unrelated");
        assert!(!staging.exists());
    }

    #[test]
    fn open_failures_surface_and_existing_files_are_not_removed() {
        let directory = Directory::new();
        let engine = engine();
        let blocking = engine.handle().blocking_work_sender();
        let session = Session::start(
            &blocking,
            directory.0.join("missing").join("trace.jsonl"),
            None,
            false,
            false,
        )
        .unwrap();
        record(Some(session.sink()), Kind::Open, Stream::Control, 0, None);
        assert!(
            session
                .finish()
                .unwrap_err()
                .to_string()
                .contains("creating trace")
        );
        std::fs::write(directory.trace(), b"unrelated").unwrap();
        let session = Session::start(&blocking, directory.trace(), None, false, false).unwrap();
        record(Some(session.sink()), Kind::Open, Stream::Control, 0, None);
        assert!(session.finish().is_err());
        assert_eq!(std::fs::read(directory.trace()).unwrap(), b"unrelated");
    }

    #[test]
    fn probe_events_preserve_sequence_identity() {
        let sink = sink(3);
        for kind in [Kind::ProbeSent, Kind::ProbeRecv, Kind::ProbeMissed] {
            sink.probe(kind, 42, 9);
        }
        for phase in ["sent", "recv", "missed"] {
            let event = event_line(sink.shared.queue.pop().unwrap());
            assert_eq!(event.dir, "probe");
            assert_eq!(event.phase, phase);
            assert_eq!(event.seq, Some(42));
        }
    }

    #[test]
    fn serialization_io_errors_are_returned() {
        struct Broken;
        impl Write for Broken {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::StorageFull.into())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let error = line(&mut Broken, &serde_json::json!({"event": "open"})).unwrap_err();
        assert!(error.to_string().contains("serializing trace"));
    }

    #[test]
    fn shell_pumps_attach_chunk_ids_and_count_each_stream_once() {
        let engine = engine();
        let blocking = engine.handle().blocking_work_sender();
        crate::test_support::run(engine.task_spawner(), async move {
            use crate::protocol::{Frame, read_frame, write_frame};
            let directory = Directory::new();
            let session = Session::start(&blocking, directory.trace(), None, false, false).unwrap();
            let (local, mut daemon) = tokio::io::duplex(4096);
            let (mut reader, mut writer) = tokio::io::split(local);
            let mut input = b"data".as_slice();
            let mut stdout = Vec::new();
            let mut stderr = Vec::new();
            let client = async {
                tokio::select! {
                    result = crate::shell_cli::forward_input(&mut input, &mut writer, false, Some(session.sink())) => {
                        panic!("input pump ended before remote exit: {result:?}")
                    }
                    result = crate::shell_cli::forward_output(&mut reader, &mut stdout, &mut stderr, Some(session.sink())) => {
                        assert_eq!(result.unwrap(), 0);
                    }
                }
            };
            let server = async {
                assert_eq!(
                    read_frame(&mut daemon).await.unwrap(),
                    Some(Frame::Stdin(b"data".to_vec()))
                );
                assert_eq!(
                    read_frame(&mut daemon).await.unwrap(),
                    Some(Frame::StdinClosed)
                );
                for frame in [
                    Frame::Stdout(vec![1, 2, 3]),
                    Frame::Stderr(vec![4, 5]),
                    Frame::Exit(0),
                ] {
                    write_frame(&mut daemon, &frame).await.unwrap();
                }
            };
            tokio::join!(client, server);
            session.end_window();
            session.finish().unwrap();
            assert_eq!(stdout, [1, 2, 3]);
            assert_eq!(stderr, [4, 5]);
            let events = lines(&directory.trace());
            let footer = events.last().unwrap();
            assert_eq!(footer["stdin_bytes"], 4);
            assert_eq!(footer["stdout_bytes"], 3);
            assert_eq!(footer["stderr_bytes"], 2);
            assert_eq!(footer["dropped_events"], 0);
            for stream in ["stdin", "stdout", "stderr"] {
                let pair: Vec<_> = events
                    .iter()
                    .filter(|event| event["kind"] == stream)
                    .collect();
                assert_eq!(pair.len(), 2);
                assert_eq!(pair[0]["chunk_id"], pair[1]["chunk_id"]);
                assert!(!pair[0]["chunk_id"].is_null());
                assert_ne!(pair[0]["event_id"], pair[1]["event_id"]);
            }
        });
    }
}
