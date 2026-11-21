//! Byte-stream client; only the daemon owns the node identity and remote process.

#[cfg(not(test))]
use std::io::IsTerminal;

use anyhow::{Context, Result, bail};
#[cfg(not(test))]
use swactor_engine::BlockingWorkSender;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[cfg(not(test))]
use crate::build_info;

#[cfg(not(test))]
use crate::bootstrap::Bootstrap;
use crate::cli_terminal::Event;
#[cfg(not(test))]
use crate::cli_terminal::Terminal;
#[cfg(not(test))]
use crate::local_control;
use crate::protocol::{Frame, MAX_DATA, read_frame, write_frame};

/// Optional JSONL trace of the real client's frame boundary timestamps.
///
/// `SWITCHBOARD_TRACE=/path/to/session.jsonl` enables one line per event.
/// Disabled by default: no clock read, no lock, no allocation.
mod trace {
    use std::fs::File;
    use std::io::{BufWriter, Write};
    #[cfg(not(test))]
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, LazyLock};
    #[cfg(not(test))]
    use std::time::{SystemTime, UNIX_EPOCH};

    use parking_lot::Mutex;
    use serde::Serialize;

    static TRACE: LazyLock<Mutex<Option<Arc<Trace>>>> = LazyLock::new(|| Mutex::new(None));
    static ENABLED: AtomicBool = AtomicBool::new(false);

    fn current() -> Option<Arc<Trace>> {
        if !ENABLED.load(Ordering::Acquire) {
            return None;
        }
        TRACE.lock().clone()
    }

    #[derive(Serialize)]
    struct Event {
        t_ns: u64,
        dir: &'static str,
        phase: &'static str,
        bytes: usize,
        kind: &'static str,
        #[serde(skip_serializing_if = "Option::is_none")]
        wall_ns: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        status: Option<i32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        seq: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        info: Option<String>,
    }

    #[cfg(not(test))]
    #[derive(Default)]
    struct Progress {
        received: AtomicU64,
        sent: AtomicU64,
    }

    struct Trace {
        start: std::time::Instant,
        writer: Mutex<BufWriter<File>>,
        #[cfg(not(test))]
        progress: Progress,
        #[cfg(not(test))]
        show_progress: bool,
        #[cfg(not(test))]
        last_print_ns: AtomicU64,
    }

    #[cfg(not(test))]
    pub(super) struct FlushOnDrop {
        progress: bool,
    }

    #[cfg(not(test))]
    impl Drop for FlushOnDrop {
        fn drop(&mut self) {
            stop();
            if self.progress {
                clear_progress();
            }
        }
    }

    #[cfg(not(test))]
    fn stop() {
        ENABLED.store(false, Ordering::Release);
        let trace = TRACE.lock().take();
        if let Some(trace) = trace {
            let _ = trace.writer.lock().flush();
        }
    }

    #[cfg(not(test))]
    pub(super) fn guard(
        path: Option<std::path::PathBuf>,
        allow_env: bool,
        show_progress: bool,
        info: Option<&str>,
    ) -> Option<FlushOnDrop> {
        let path = path.or_else(|| {
            allow_env
                .then(|| std::env::var_os("SWITCHBOARD_TRACE").map(std::path::PathBuf::from))
                .flatten()
        })?;
        if path.as_os_str().is_empty() {
            return None;
        }
        let file = match File::create(&path) {
            Ok(file) => file,
            Err(error) => {
                eprintln!(
                    "switchboard trace: cannot create {}: {error}",
                    path.display()
                );
                return None;
            }
        };
        stop();
        let trace = Arc::new(Trace {
            start: std::time::Instant::now(),
            writer: Mutex::new(BufWriter::new(file)),
            progress: Progress::default(),
            show_progress,
            last_print_ns: AtomicU64::new(0),
        });
        *TRACE.lock() = Some(trace.clone());
        ENABLED.store(true, Ordering::Release);
        let wall_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_nanos() as u64);
        let mut event = base_event(&trace, "meta", "start", 0, "control");
        event.wall_ns = Some(wall_ns);
        event.info = info.map(str::to_owned);
        write_event(&trace, event);
        Some(FlushOnDrop {
            progress: show_progress,
        })
    }

    fn base_event(
        trace: &Trace,
        dir: &'static str,
        phase: &'static str,
        bytes: usize,
        kind: &'static str,
    ) -> Event {
        Event {
            t_ns: trace.start.elapsed().as_nanos() as u64,
            dir,
            phase,
            bytes,
            kind,
            wall_ns: None,
            status: None,
            seq: None,
            info: None,
        }
    }

    fn write_event(trace: &Trace, event: Event) {
        let mut writer = trace.writer.lock();
        if serde_json::to_writer(&mut *writer, &event).is_ok() {
            let _ = writer.write_all(b"\n");
        }
    }

    pub(super) fn record(dir: &'static str, phase: &'static str, bytes: usize, kind: &'static str) {
        if let Some(trace) = current() {
            #[cfg(not(test))]
            {
                match (dir, phase) {
                    ("out", "recv") => {
                        trace
                            .progress
                            .received
                            .fetch_add(bytes as u64, Ordering::Relaxed);
                    }
                    ("in", "sent") => {
                        trace
                            .progress
                            .sent
                            .fetch_add(bytes as u64, Ordering::Relaxed);
                    }
                    _ => {}
                }
                write_event(&trace, base_event(&trace, dir, phase, bytes, kind));
                if bytes > 0 && matches!((dir, phase), ("out", "recv") | ("in", "sent")) {
                    maybe_print_progress(&trace);
                }
            }
            #[cfg(test)]
            write_event(&trace, base_event(&trace, dir, phase, bytes, kind));
        }
    }

    pub(super) fn record_exit(status: i32) {
        if let Some(trace) = current() {
            let mut event = base_event(&trace, "out", "exit", 0, "control");
            event.status = Some(status);
            write_event(&trace, event);
        }
    }

    #[cfg(not(test))]
    pub(super) fn record_probe(phase: &'static str, seq: u64, bytes: usize) {
        if let Some(trace) = current() {
            let mut event = base_event(&trace, "probe", phase, bytes, "control");
            event.seq = Some(seq);
            write_event(&trace, event);
        }
    }

    #[cfg(not(test))]
    fn maybe_print_progress(trace: &Trace) {
        if !trace.show_progress {
            return;
        }
        let elapsed = trace.start.elapsed();
        let now = elapsed.as_nanos().min(u64::MAX as u128) as u64;
        let last = trace.last_print_ns.load(Ordering::Relaxed);
        if last != 0 && now.saturating_sub(last) < 250_000_000 {
            return;
        }
        trace.last_print_ns.store(now, Ordering::Relaxed);
        let received = trace.progress.received.load(Ordering::Relaxed);
        let sent = trace.progress.sent.load(Ordering::Relaxed);
        let bytes = received.saturating_add(sent);
        let rate = bytes as f64 / elapsed.as_secs_f64().max(0.001);
        print_progress(elapsed.as_secs_f64(), bytes, rate);
    }

    #[cfg(not(test))]
    fn print_progress(elapsed: f64, bytes: u64, rate: f64) {
        let spinner = ['|', '/', '-', '\\'][((elapsed * 4.0) as usize) % 4];
        let (dim, cyan, yellow, reset) = if std::env::var_os("NO_COLOR").is_none() {
            ("\x1b[2m", "\x1b[36m", "\x1b[33m", "\x1b[0m")
        } else {
            ("", "", "", "")
        };
        eprint!(
            "\r\x1b[2K  {dim}trace{reset} {:>6}  {cyan}{}{reset}  {yellow}{}{reset}  {spinner}",
            progress_duration(elapsed),
            progress_bytes(bytes as f64),
            progress_rate(rate),
        );
        let _ = std::io::stderr().flush();
    }

    #[cfg(not(test))]
    fn clear_progress() {
        eprint!("\r\x1b[2K");
        let _ = std::io::stderr().flush();
    }

    #[cfg(not(test))]
    fn progress_duration(seconds: f64) -> String {
        if seconds < 60.0 {
            format!("{seconds:.1}s")
        } else {
            format!("{}m{:02}s", (seconds / 60.0).floor(), seconds % 60.0)
        }
    }

    #[cfg(not(test))]
    fn progress_bytes(value: f64) -> String {
        const KIB: f64 = 1024.0;
        if value < KIB {
            format!("{value:.0} B")
        } else if value < KIB * KIB {
            format!("{:.1} KiB", value / KIB)
        } else if value < KIB * KIB * KIB {
            format!("{:.1} MiB", value / (KIB * KIB))
        } else {
            format!("{:.2} GiB", value / (KIB * KIB * KIB))
        }
    }

    #[cfg(not(test))]
    fn progress_rate(value: f64) -> String {
        const KIB: f64 = 1024.0;
        if value < KIB {
            format!("{value:.0} B/s")
        } else if value < KIB * KIB {
            format!("{:.1} KiB/s", value / KIB)
        } else {
            format!("{:.1} MiB/s", value / (KIB * KIB))
        }
    }
}

/// Where a trace should be written. Explicit paths never consult the
/// environment, so workloads can run an untraced setup step.
#[cfg(not(test))]
#[derive(Default)]
pub(crate) struct TraceOptions {
    pub path: Option<std::path::PathBuf>,
    pub env: bool,
    pub info: Option<String>,
}

#[cfg(not(test))]
pub(crate) struct ProbeConfig {
    pub trace_path: std::path::PathBuf,
}

#[cfg(not(test))]
const CLIENT_BUILD: &str = build_info::VERSION;
#[cfg(test)]
const CLIENT_BUILD: &str = "switchboard-test-build";

#[cfg(not(test))]
pub(crate) fn client_build() -> &'static str {
    CLIENT_BUILD
}
struct PayloadReader {
    remaining: u64,
}

impl PayloadReader {
    fn new(remaining: u64) -> Self {
        Self { remaining }
    }
}

impl AsyncRead for PayloadReader {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let want = (buf.remaining() as u64).min(self.remaining) as usize;
        if want > 0 {
            let unfilled = buf.initialize_unfilled();
            unfilled[..want].fill(0);
            buf.advance(want);
            self.remaining -= want as u64;
        }
        std::task::Poll::Ready(Ok(()))
    }
}

#[cfg(not(test))]
pub(crate) async fn probe(target: String, config: ProbeConfig) -> Result<()> {
    use std::io::Write;
    use tokio::io::{AsyncBufReadExt, BufReader};

    let info = serde_json::json!({
        "v": 1,
        "role": "probe",
        "target": target,
        "client_build": CLIENT_BUILD,
        "cadence": "daemon ping",
    })
    .to_string();
    let _trace = trace::guard(Some(config.trace_path.clone()), false, false, Some(&info));
    let bootstrap = Bootstrap::load(&Bootstrap::default_path()?)?;
    let mut stream = local_control::connect(bootstrap.operator_public_key).await?;
    handshake(&mut stream).await?;
    trace::record("meta", "handshake", 0, "control");
    write_frame(
        &mut stream,
        &Frame::Exec {
            target: target.clone(),
            program: "cat".to_owned(),
            args: Vec::new(),
        },
    )
    .await?;
    trace::record("out", "open", 0, "control");
    let (mut reader, mut writer) = tokio::io::split(stream);
    await_ready(&mut reader).await?;

    let mut control = BufReader::new(tokio::io::stdin());
    let mut control_line = String::new();
    let mut remote = String::new();
    let mut sequence = 0u64;

    // The daemon pings an idle `cat` once per second. Each ping is the probe
    // schedule; no local timer is needed or permitted here.
    println!("ready");
    std::io::stdout().flush()?;
    let first = sequence;
    let line = format!("probe {first}\n");
    write_frame(&mut writer, &Frame::Stdin(line.clone().into_bytes())).await?;
    trace::record_probe("sent", first, line.len());
    let mut outstanding: Option<u64> = Some(first);
    sequence += 1;

    loop {
        tokio::select! {
            frame = read_frame(&mut reader) => {
                match frame? {
                    Some(Frame::Stdout(bytes)) => {
                        remote.push_str(&String::from_utf8_lossy(&bytes));
                        while let Some(position) = remote.find('\n') {
                            let line = remote[..position].trim().to_owned();
                            remote.drain(..=position);
                            let Some(value) = line.strip_prefix("probe ") else {
                                continue;
                            };
                            let Ok(received) = value.parse::<u64>() else {
                                continue;
                            };
                            if outstanding == Some(received) {
                                trace::record_probe("recv", received, line.len());
                                outstanding = None;
                            }
                        }
                    }
                    Some(Frame::Ping) => {
                        if outstanding.take().is_some() {
                            trace::record_probe("missed", sequence.saturating_sub(1), 0);
                        }
                        let line = format!("probe {sequence}\n");
                        write_frame(&mut writer, &Frame::Stdin(line.clone().into_bytes())).await?;
                        trace::record_probe("sent", sequence, line.len());
                        outstanding = Some(sequence);
                        sequence += 1;
                    }
                    Some(Frame::Exit(_)) => break,
                    Some(Frame::Error(error)) => bail!("{error}"),
                    Some(_) => {}
                    None => bail!("probe session disconnected"),
                }
            }
            line = control.read_line(&mut control_line) => {
                line?;
                let stop = control_line.trim().is_empty() || control_line.trim() == "stop";
                control_line.clear();
                if stop {
                    break;
                }
            }
        }
    }
    Ok(())
}

/// Refuse to speak to a daemon built from different sources.
///
/// Frames carry no version, so before the handshake a stale daemon and new
/// client would meet as protocol errors. `Describe` is understood by every
/// released daemon; pre-handshake builds answer with an error frame, which
/// this maps to an explicit restart instruction.
pub(crate) async fn handshake<S>(stream: &mut S) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    write_frame(stream, &Frame::Describe).await?;
    let response = read_frame(stream).await?;
    match response {
        Some(Frame::Version(daemon)) => {
            if daemon != CLIENT_BUILD {
                bail!(
                    "operator daemon is build {daemon}, this client is build {CLIENT_BUILD}; \
                     restart the daemon from the installed binary"
                );
            }
            Ok(())
        }
        Some(Frame::Error(error)) => bail!(
            "operator daemon predates the build handshake ({error}); \
             restart the daemon from the installed binary"
        ),
        Some(_) => bail!("operator daemon sent an unexpected build handshake response"),
        None => bail!("operator daemon disconnected during the build handshake"),
    }
}

#[cfg(not(test))]
pub async fn run(
    target: String,
    exec: Option<(String, Vec<String>)>,
    blocking: &BlockingWorkSender,
    trace: TraceOptions,
    discard_stdout: bool,
    input_bytes: Option<u64>,
) -> Result<i32> {
    // Only shell connections complete the final command and opt into a terminal.
    let shell = exec.is_none();
    let interactive = shell
        && std::io::stdin().is_terminal()
        && std::io::stdout().is_terminal()
        && std::io::stderr().is_terminal();
    let _trace = trace::guard(
        trace.path,
        trace.env,
        !interactive
            && std::io::stderr().is_terminal()
            && (discard_stdout || !std::io::stdout().is_terminal()),
        trace.info.as_deref(),
    );
    let bootstrap = Bootstrap::load(&Bootstrap::default_path()?)?;
    let mut stream = local_control::connect(bootstrap.operator_public_key).await?;
    handshake(&mut stream).await?;
    trace::record("meta", "handshake", 0, "control");
    let mut terminal = if interactive {
        Some(Terminal::open(blocking)?)
    } else {
        None
    };
    let open = match (exec, &terminal) {
        (Some((program, args)), _) => Frame::Exec {
            target: target.clone(),
            program,
            args,
        },
        (None, Some(terminal)) => Frame::OpenTerminal {
            target: target.clone(),
            size: terminal.size,
        },
        (None, None) => Frame::Open {
            target: target.clone(),
        },
    };
    write_frame(&mut stream, &open).await?;
    trace::record("out", "open", 0, "control");
    let (mut reader, mut writer) = tokio::io::split(stream);
    let mut output: Box<dyn AsyncWrite + Unpin + Send> = if discard_stdout {
        Box::new(tokio::io::sink())
    } else {
        Box::new(tokio::io::stdout())
    };
    let mut error = tokio::io::stderr();
    let mut input: Box<dyn AsyncRead + Unpin + Send> = match input_bytes {
        Some(total) => Box::new(PayloadReader::new(total)),
        None => Box::new(tokio::io::stdin()),
    };
    let send = async {
        match &mut terminal {
            Some(terminal) => forward_terminal(terminal, &mut writer).await,
            None => forward_input(&mut *input, &mut writer, shell)
                .await
                .map(|()| 1),
        }
    };
    let receive = async {
        await_ready(&mut reader).await?;
        if interactive {
            error
                .write_all(format!("Connected to {target:?}. Ctrl-] disconnects.\r\n").as_bytes())
                .await?;
            error.flush().await?;
        }
        forward_output(&mut reader, &mut *output, &mut error).await
    };
    let result = tokio::select! {
        result = send => result,
        result = receive => result,
    };
    // End remote ownership before a local stdout/stderr flush can block.
    drop(reader);
    drop(writer);
    // Restore the console before any potentially blocked local output flush.
    drop(terminal);
    output.flush().await?;
    error.flush().await?;
    result
}

#[cfg(not(test))]
pub async fn forget_name(name: String) -> Result<()> {
    let bootstrap = Bootstrap::load(&Bootstrap::default_path()?)?;
    let mut stream = local_control::connect(bootstrap.operator_public_key).await?;
    handshake(&mut stream).await?;
    write_frame(&mut stream, &Frame::ForgetName { name }).await?;
    match read_frame(&mut stream).await? {
        Some(Frame::Ready) => Ok(()),
        Some(Frame::Error(error)) => bail!("{error}"),
        _ => bail!("invalid forget-name response from operator daemon"),
    }
}

pub(crate) async fn await_ready(reader: &mut (impl AsyncRead + Unpin)) -> Result<()> {
    loop {
        match read_frame(reader).await? {
            Some(Frame::Ready) => {
                trace::record("in", "ready", 0, "control");
                return Ok(());
            }
            Some(Frame::Ping) => {}
            Some(Frame::Error(error)) => bail!("{error}"),
            None => bail!("operator daemon disconnected before opening the shell"),
            _ => bail!("operator daemon sent an unexpected shell opening response"),
        }
    }
}

fn is_broken_pipe(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<std::io::Error>()
        .is_some_and(|error| error.kind() == std::io::ErrorKind::BrokenPipe)
}

pub(crate) async fn forward_input<R: AsyncRead + Unpin + ?Sized, W: AsyncWrite + Unpin>(
    input: &mut R,
    writer: &mut W,
    complete_shell_line: bool,
) -> Result<()> {
    let mut data = Vec::with_capacity(MAX_DATA);
    let mut needs_newline = false;
    loop {
        data.clear();
        let count = input.take(MAX_DATA as u64).read_buf(&mut data).await?;
        let eof = count == 0;
        if eof && needs_newline {
            data.push(b'\n');
        }
        if !data.is_empty() {
            needs_newline = complete_shell_line && data.last() != Some(&b'\n');
            let bytes = data.len();
            let frame = Frame::Stdin(data);
            trace::record("in", "read", bytes, "stdin");
            if let Err(error) = write_frame(writer, &frame).await {
                if is_broken_pipe(&error) {
                    // The remote process may have exited after consuming the
                    // command; its real exit status is authoritative. Keep the
                    // receive half alive instead of replacing it with a local
                    // broken-pipe error.
                    return std::future::pending().await;
                }
                return Err(error);
            }
            trace::record("in", "sent", bytes, "stdin");
            data = match frame {
                Frame::Stdin(data) => data,
                _ => unreachable!(),
            };
        }
        if eof {
            if let Err(error) = write_frame(writer, &Frame::StdinClosed).await {
                if is_broken_pipe(&error) {
                    return std::future::pending().await;
                }
                return Err(error);
            }
            trace::record("in", "eof", 0, "control");
            // EOF closes only remote stdin. Output owns normal session completion.
            return std::future::pending().await;
        }
    }
}

#[cfg(not(test))]
async fn forward_terminal<W: AsyncWrite + Unpin>(
    terminal: &mut Terminal,
    writer: &mut W,
) -> Result<i32> {
    let completion = terminal.take_completion();
    forward_terminal_events(terminal.events(), completion, writer).await
}

async fn forward_terminal_events<W: AsyncWrite + Unpin>(
    events: &mut tokio::sync::mpsc::Receiver<Event>,
    completion: tokio::sync::oneshot::Receiver<std::io::Result<()>>,
    writer: &mut W,
) -> Result<i32> {
    let send = async {
        while let Some(event) = events.recv().await {
            let (frame, kind, bytes) = match event {
                Event::Resize(size) => (Frame::Resize(size), "resize", 0),
                Event::Input(bytes) => {
                    let bytes_len = bytes.len();
                    (Frame::Stdin(bytes), "stdin", bytes_len)
                }
            };
            trace::record("in", "read", bytes, kind);
            write_frame(writer, &frame).await?;
            trace::record("in", "sent", bytes, kind);
        }
        // Completion owns EOF, cancellation, and explicit overload errors.
        std::future::pending::<Result<i32>>().await
    };
    tokio::select! {
        biased;
        result = completion => {
            trace::record("in", "closed", 0, "control");
            result.context("terminal input worker disappeared")??;
            Ok(0)
        }
        result = send => result,
    }
}

pub(crate) async fn forward_output<
    R: AsyncRead + Unpin,
    O: AsyncWrite + Unpin + ?Sized,
    E: AsyncWrite + Unpin,
>(
    reader: &mut R,
    output: &mut O,
    error: &mut E,
) -> Result<i32> {
    loop {
        // This future remains inside the independent output pump across input
        // progress; a partially received frame is never restarted.
        match read_frame(reader)
            .await?
            .context("operator daemon disconnected before the shell exited")?
        {
            Frame::Ping => {}
            Frame::Stdout(bytes) => {
                trace::record("out", "recv", bytes.len(), "stdout");
                output.write_all(&bytes).await?;
                output.flush().await?;
                trace::record("out", "written", bytes.len(), "stdout");
            }
            Frame::Stderr(bytes) => {
                trace::record("out", "recv", bytes.len(), "stderr");
                error.write_all(&bytes).await?;
                error.flush().await?;
                trace::record("out", "written", bytes.len(), "stderr");
            }
            Frame::Exit(status) => {
                trace::record_exit(status);
                return Ok(status);
            }
            Frame::Error(error) => {
                trace::record("out", "error", error.len(), "control");
                bail!("{error}")
            }
            _ => bail!("operator daemon sent an unexpected shell frame"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payload_reader_yields_exact_bytes_then_eof() {
        engine_test!({
            let mut reader = PayloadReader::new(5);
            let mut data = Vec::new();
            reader.read_to_end(&mut data).await.unwrap();
            assert_eq!(data, vec![0; 5]);
            let mut empty = Vec::new();
            reader.read_to_end(&mut empty).await.unwrap();
            assert!(empty.is_empty());
        });
    }

    #[test]
    fn build_handshake_accepts_matching_daemons_and_rejects_stale_ones() {
        engine_test!({
            let (mut client, mut daemon) = tokio::io::duplex(256);
            let server = async {
                assert_eq!(
                    read_frame(&mut daemon).await.unwrap(),
                    Some(Frame::Describe)
                );
                write_frame(&mut daemon, &Frame::Version(CLIENT_BUILD.to_owned()))
                    .await
                    .unwrap();
            };
            let (result, ()) = tokio::join!(handshake(&mut client), server);
            result.unwrap();

            let (mut client, mut daemon) = tokio::io::duplex(256);
            let server = async {
                assert_eq!(
                    read_frame(&mut daemon).await.unwrap(),
                    Some(Frame::Describe)
                );
                write_frame(&mut daemon, &Frame::Version("01".repeat(32)))
                    .await
                    .unwrap();
            };
            let (result, ()) = tokio::join!(handshake(&mut client), server);
            let error = result.unwrap_err().to_string();
            assert!(error.contains(CLIENT_BUILD), "{error}");
            assert!(error.contains("restart the daemon"), "{error}");

            let (mut client, mut daemon) = tokio::io::duplex(256);
            let server = async {
                assert_eq!(
                    read_frame(&mut daemon).await.unwrap(),
                    Some(Frame::Describe)
                );
                write_frame(
                    &mut daemon,
                    &Frame::Error("expected a shell or exec open request".to_owned()),
                )
                .await
                .unwrap();
            };
            let (result, ()) = tokio::join!(handshake(&mut client), server);
            let error = result.unwrap_err().to_string();
            assert!(error.contains("predates the build handshake"), "{error}");
            assert!(error.contains("restart the daemon"), "{error}");
        });
    }

    #[test]
    fn eof_completes_shell_commands_but_preserves_exec_input_exactly() {
        engine_test!({
            let binary: Vec<_> = (0..MAX_DATA * 2 + 1).map(|i| i as u8).collect();
            for (script, shell) in [b"".as_slice(), b"last", b"last\n", b"a\nb", &binary]
                .into_iter()
                .flat_map(|input| [(input, true), (input, false)])
            {
                let (mut writer, mut reader) = tokio::io::duplex(32);
                let mut input = script;
                let receive = async {
                    let mut bytes = Vec::new();
                    loop {
                        match read_frame(&mut reader).await.unwrap().unwrap() {
                            Frame::Stdin(data) => bytes.extend(data),
                            Frame::StdinClosed => return bytes,
                            frame => panic!("unexpected input {frame:?}"),
                        }
                    }
                };
                let bytes = tokio::select! {
                    result = forward_input(&mut input, &mut writer, shell) => panic!("EOF ended the session: {result:?}"),
                    bytes = receive => bytes,
                };
                let mut expected = script.to_vec();
                if shell && !expected.is_empty() && !expected.ends_with(b"\n") {
                    expected.push(b'\n');
                }
                assert_eq!(bytes, expected);
            }
        });
    }

    #[test]
    fn output_streams_stay_separate_and_exit_does_not_wait_for_stdin() {
        engine_test!({
            let (mut remote, local) = tokio::io::duplex(1);
            let (mut reader, mut writer) = tokio::io::split(local);
            let mut input = b"input whose frame is backpressured".as_slice();
            let mut stdout = Vec::new();
            let mut stderr = Vec::new();
            let client = async {
                await_ready(&mut reader).await.unwrap();
                tokio::select! {
                    result = forward_input(&mut input, &mut writer, true) => panic!("input ended: {result:?}"),
                    result = forward_output(&mut reader, &mut stdout, &mut stderr) => result.unwrap(),
                }
            };
            let server = async {
                for frame in [
                    Frame::Ping,
                    Frame::Ready,
                    Frame::Stdout(vec![0, 255]),
                    Frame::Ping,
                    Frame::Stderr(b"ordinary error".to_vec()),
                    Frame::Stdout(b"after stderr".to_vec()),
                    Frame::Exit(23),
                ] {
                    write_frame(&mut remote, &frame).await.unwrap();
                }
            };
            let (status, ()) = tokio::join!(client, server);
            assert_eq!(status, 23);
            assert_eq!(stdout, [b"\0\xff".as_slice(), b"after stderr"].concat());
            assert_eq!(stderr, b"ordinary error");
        });
    }

    #[test]
    fn terminal_disconnect_bypasses_a_backpressured_byte_writer() {
        engine_test!({
            for failed in [false, true] {
                let (events, mut input) = tokio::sync::mpsc::channel(1);
                let (done, completion) = tokio::sync::oneshot::channel();
                let (mut writer, _reader) = tokio::io::duplex(1);
                events
                    .send(Event::Input(vec![b'x'; MAX_DATA]))
                    .await
                    .unwrap();
                let pump = forward_terminal_events(&mut input, completion, &mut writer);
                tokio::pin!(pump);
                assert!(
                    std::future::poll_fn(|cx| std::task::Poll::Ready(pump.as_mut().poll(cx)))
                        .await
                        .is_pending()
                );
                done.send(if failed {
                    Err(std::io::ErrorKind::WouldBlock.into())
                } else {
                    Ok(())
                })
                .unwrap();
                let result = pump.await;
                if failed {
                    assert!(result.is_err());
                } else {
                    assert_eq!(result.unwrap(), 0);
                }
            }
        });
    }
}
