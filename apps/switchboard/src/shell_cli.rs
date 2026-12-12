//! Byte-stream client; only the daemon owns the node identity and remote process.

#[cfg(not(test))]
use std::io::IsTerminal;

use anyhow::{Context, Result, bail};
#[cfg(not(test))]
use swactor_engine::BlockingWorkSender;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[cfg(not(test))]
use crate::build_info;

use crate::cli_terminal::Event;
#[cfg(not(test))]
use crate::cli_terminal::Terminal;
#[cfg(not(test))]
use crate::local_control;
use crate::protocol::{Frame, MAX_DATA, SessionKind, SessionReader, read_frame, write_frame};

use crate::trace::{self, Kind, Sink, Stream};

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
pub(crate) async fn probe(
    target: String,
    config: ProbeConfig,
    blocking: &BlockingWorkSender,
) -> Result<()> {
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
    let recording = trace::Session::start(blocking, config.trace_path, Some(info), false, false)?;
    let sink = Some(recording.sink());
    let result = async {
    let mut stream = local_control::connect().await?;
    handshake(&mut stream).await?;
    trace::record(sink, Kind::Handshake, Stream::Control, 0, None);
    write_frame(
        &mut stream,
        &Frame::Exec {
            target: target.clone(),
            program: "cat".to_owned(),
            args: Vec::new(),
        },
    )
    .await?;
    trace::record(sink, Kind::Open, Stream::Control, 0, None);
    let (mut reader, mut writer) = local_control::split(&mut stream);
    await_ready(&mut reader, sink).await?;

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
    recording.sink().probe(Kind::ProbeSent, first, line.len());
    trace::record(sink, Kind::Sent, Stream::Stdin, line.len(), None);
    let mut outstanding: Option<u64> = Some(first);
    sequence += 1;

    loop {
        tokio::select! {
            frame = read_frame(&mut reader) => {
                match frame? {
                    Some(Frame::Stdout(bytes)) => {
                        let chunk = trace::record(sink, Kind::Recv, Stream::Stdout, bytes.len(), None);
                        trace::record(sink, Kind::Written, Stream::Stdout, bytes.len(), Some(chunk));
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
                                recording.sink().probe(Kind::ProbeRecv, received, line.len());
                                outstanding = None;
                            }
                        }
                    }
                    Some(Frame::Ping) => {
                        if outstanding.take().is_some() {
                            recording.sink().probe(Kind::ProbeMissed, sequence.saturating_sub(1), 0);
                        }
                        let line = format!("probe {sequence}\n");
                        write_frame(&mut writer, &Frame::Stdin(line.clone().into_bytes())).await?;
                        recording.sink().probe(Kind::ProbeSent, sequence, line.len());
                        trace::record(sink, Kind::Sent, Stream::Stdin, line.len(), None);
                        outstanding = Some(sequence);
                        sequence += 1;
                    }
                    Some(Frame::Exit(0)) => break,
                    Some(Frame::Exit(status)) => bail!("probe exited with status {status}"),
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
    }.await;
    recording.end_window();
    match result {
        Ok(()) => recording.finish(),
        Err(error) => match recording.abort() {
            Ok(()) => Err(error),
            Err(cleanup) => Err(error.context(format!("aborting probe trace: {cleanup:#}"))),
        },
    }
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
                    "local daemon is build {daemon}, this client is build {CLIENT_BUILD}; \
                     restart the daemon from the installed binary"
                );
            }
            Ok(())
        }
        Some(Frame::Error(error)) => bail!(
            "local daemon predates the build handshake ({error}); \
             restart the daemon from the installed binary"
        ),
        Some(_) => bail!("local daemon sent an unexpected build handshake response"),
        None => bail!("local daemon disconnected during the build handshake"),
    }
}

#[cfg(not(test))]
fn input_stream() -> Box<dyn AsyncRead + Unpin + Send> {
    #[cfg(target_os = "linux")]
    if plain_pipe(&std::io::stdin(), rustix::fs::OFlags::RDONLY)
        && let Ok(pipe) =
            tokio::net::unix::pipe::OpenOptions::new().open_receiver("/proc/self/fd/0")
    {
        return Box::new(pipe);
    }
    Box::new(tokio::io::stdin())
}

#[cfg(not(test))]
fn output_stream(stderr: bool, _interactive: bool) -> Box<dyn AsyncWrite + Unpin + Send> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsFd;

        let stdout = std::io::stdout();
        let errors = std::io::stderr();
        let (fd, path) = if stderr {
            (errors.as_fd(), "/proc/self/fd/2")
        } else {
            (stdout.as_fd(), "/proc/self/fd/1")
        };
        if _interactive {
            if let Some(pty) = pty_output::Writer::open(fd, path) {
                return Box::new(pty);
            }
        } else if plain_pipe(&fd, rustix::fs::OFlags::WRONLY)
            && let Ok(pipe) = tokio::net::unix::pipe::OpenOptions::new().open_sender(path)
        {
            return Box::new(pipe);
        }
    }
    if stderr {
        Box::new(tokio::io::stderr())
    } else {
        Box::new(tokio::io::stdout())
    }
}

// Reopen ordinary anonymous pipes with an independent nonblocking file
// description. Changing flags on dup(2) would also change the parent's pipe.
// Keep inherited file offsets, packet mode and terminal semantics untouched.
#[cfg(all(target_os = "linux", not(test)))]
fn plain_pipe(fd: &impl std::os::fd::AsFd, mode: rustix::fs::OFlags) -> bool {
    use rustix::fs::{fcntl_getfl, fstatfs};
    const PIPEFS_MAGIC: u32 = 0x5049_5045; // linux/magic.h
    fstatfs(fd).is_ok_and(|stat| stat.f_type as u32 == PIPEFS_MAGIC)
        && fcntl_getfl(fd).is_ok_and(|flags| flags == mode)
}

#[cfg(target_os = "linux")]
mod pty_output {
    use std::io;
    use std::os::fd::{BorrowedFd, OwnedFd};
    use std::pin::Pin;
    use std::task::{Context, Poll, ready};

    use rustix::fs::{Mode, OFlags, fcntl_getfl, fstat, fstatfs, major, open};
    use tokio::io::{AsyncWrite, Interest, unix::AsyncFd};

    pub(super) struct Writer(AsyncFd<OwnedFd>);

    impl Writer {
        pub(super) fn open(fd: BorrowedFd<'_>, path: &str) -> Option<Self> {
            // Only devpts slaves: reopening ptmx would allocate a different PTY;
            // reopening /dev/tty or a serial device can also have side effects.
            const UNIX98_PTY_SLAVE_MAJOR: u32 = 136;
            let slave = fstat(fd).ok()?;
            if major(slave.st_rdev) != UNIX98_PTY_SLAVE_MAJOR
                || fstatfs(fd).ok()?.f_type as u32 != libc::DEVPTS_SUPER_MAGIC as u32
            {
                return None;
            }
            // Do not upgrade a read-only stdout/stderr or shed special status flags.
            // TIOCGPTPEER may report CLOEXEC via GETFL as well as GETFD.
            let mode = fcntl_getfl(fd).ok()? - (OFlags::LARGEFILE | OFlags::CLOEXEC);
            if mode != OFlags::WRONLY && mode != OFlags::RDWR {
                return None;
            }
            // A fresh open file description leaves the caller's flags alone.
            let flags = OFlags::WRONLY | OFlags::NONBLOCK | OFlags::NOCTTY | OFlags::CLOEXEC;
            let output = open(path, flags, Mode::empty()).ok()?;
            let reopened = fstat(&output).ok()?;
            if (reopened.st_dev, reopened.st_ino) != (slave.st_dev, slave.st_ino) {
                return None;
            }
            // SAFETY: AsyncFd exclusively owns this stable descriptor until drop.
            unsafe { AsyncFd::register_with_interest(output, Interest::WRITABLE) }
                .ok()
                .map(Self)
        }
    }

    impl AsyncWrite for Writer {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            loop {
                let mut ready = ready!(self.0.poll_write_ready(cx))?;
                match ready.try_io(|fd| rustix::io::write(fd.get_ref(), bytes).map_err(Into::into))
                {
                    Ok(Err(e)) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Ok(result) => return Poll::Ready(result),
                    Err(_) => continue, // WouldBlock cleared readiness.
                }
            }
        }

        // No userspace buffer: every accepted byte is already in the PTY.
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.poll_flush(cx)
        }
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
    recording: &mut Option<trace::Session>,
) -> Result<i32> {
    // Only shell connections complete the final command and opt into a terminal.
    let shell = exec.is_none();
    let interactive = shell
        && std::io::stdin().is_terminal()
        && std::io::stdout().is_terminal()
        && std::io::stderr().is_terminal();
    let raw = trace.path.is_none() && trace.env;
    let path = trace.path.or_else(|| {
        trace
            .env
            .then(|| std::env::var_os("SWITCHBOARD_TRACE").map(std::path::PathBuf::from))
            .flatten()
    });
    if let Some(path) = path.filter(|path| !path.as_os_str().is_empty()) {
        *recording = Some(trace::Session::start(
            blocking,
            path,
            trace.info,
            !interactive
                && std::io::stderr().is_terminal()
                && (discard_stdout || !std::io::stdout().is_terminal()),
            raw,
        )?);
    }
    let sink = recording.as_ref().map(trace::Session::sink);
    let mut stream = local_control::connect().await?;
    handshake(&mut stream).await?;
    trace::record(sink, Kind::Handshake, Stream::Control, 0, None);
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
    trace::record(sink, Kind::Open, Stream::Control, 0, None);
    let (mut reader, mut writer) = local_control::split(&mut stream);
    let mut output: Box<dyn AsyncWrite + Unpin + Send> = if discard_stdout {
        Box::new(tokio::io::sink())
    } else {
        output_stream(false, interactive)
    };
    let mut error = output_stream(true, interactive);
    let mut input: Box<dyn AsyncRead + Unpin + Send> = match input_bytes {
        Some(total) => Box::new(PayloadReader::new(total)),
        None => input_stream(),
    };
    let send = async {
        match &mut terminal {
            Some(terminal) => forward_terminal(terminal, &mut writer, sink).await,
            None => forward_input(&mut *input, &mut writer, shell, sink)
                .await
                .map(|()| 1),
        }
    };
    let receive = async {
        await_ready(&mut reader, sink).await?;
        if interactive {
            error
                .write_all(format!("Connected to {target:?}. Ctrl-] disconnects.\r\n").as_bytes())
                .await?;
            error.flush().await?;
        }
        forward_output(&mut reader, &mut *output, &mut error, sink).await
    };
    let result = tokio::select! {
        result = send => result,
        result = receive => result,
    };
    // End remote ownership before a local stdout/stderr flush can block.
    drop(reader);
    drop(writer);
    drop(stream);
    // Restore the console before any potentially blocked local output flush.
    drop(terminal);
    let flush = async {
        output.flush().await?;
        error.flush().await?;
        Ok::<(), anyhow::Error>(())
    }
    .await;
    if let Some(recording) = recording.as_ref() {
        recording.end_window();
    }
    match (result, flush) {
        (Err(error), Err(cleanup)) => {
            Err(error.context(format!("flushing shell output: {cleanup:#}")))
        }
        (Err(error), _) => Err(error),
        (Ok(status), Err(error)) if status != 0 => {
            eprintln!("switchboard: flushing output after exit {status}: {error:#}");
            Ok(status)
        }
        (Ok(_), Err(error)) => Err(error),
        (Ok(status), Ok(())) => Ok(status),
    }
}

#[cfg(not(test))]
pub(crate) async fn admin(request: crate::admin::Request) -> Result<()> {
    let mut stream = local_control::connect().await?;
    handshake(&mut stream).await?;
    write_frame(&mut stream, &Frame::Admin(serde_json::to_vec(&request)?)).await?;
    match read_frame(&mut stream).await? {
        Some(Frame::AdminResult(bytes)) => {
            let value: serde_json::Value = serde_json::from_slice(&bytes)?;
            println!("{}", serde_json::to_string_pretty(&value)?);
            Ok(())
        }
        Some(Frame::Error(error)) => bail!(error),
        Some(_) => bail!("unexpected admin response from local daemon"),
        None => bail!("local daemon disconnected before admin response"),
    }
}

#[cfg(not(test))]
pub async fn forget_name(name: String) -> Result<()> {
    let mut stream = local_control::connect().await?;
    handshake(&mut stream).await?;
    write_frame(&mut stream, &Frame::ForgetName { name }).await?;
    match read_frame(&mut stream).await? {
        Some(Frame::Ready) => Ok(()),
        Some(Frame::Error(error)) => bail!("{error}"),
        _ => bail!("invalid forget-name response from local daemon"),
    }
}

pub(crate) async fn await_ready(
    reader: &mut (impl AsyncRead + Unpin),
    sink: Option<&Sink>,
) -> Result<()> {
    loop {
        match read_frame(reader).await? {
            Some(Frame::Ready) => {
                trace::record(sink, Kind::Ready, Stream::Control, 0, None);
                return Ok(());
            }
            Some(Frame::Ping) => {}
            Some(Frame::Error(error)) => bail!("{error}"),
            None => bail!("local daemon disconnected before opening the shell"),
            _ => bail!("local daemon sent an unexpected shell opening response"),
        }
    }
}

/// After admission the daemon can queue Exit and close before the last
/// input frame is written. Only the output pump can distinguish that from
/// a real disconnect; it reports an error if Exit is missing.
pub(crate) async fn write_input_frame(
    writer: &mut (impl AsyncWrite + Unpin),
    frame: &Frame,
) -> Result<()> {
    match write_frame(writer, frame).await {
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::BrokenPipe) =>
        {
            std::future::pending().await
        }
        result => result,
    }
}

pub(crate) async fn forward_input<R: AsyncRead + Unpin + ?Sized, W: AsyncWrite + Unpin>(
    input: &mut R,
    writer: &mut W,
    complete_shell_line: bool,
    sink: Option<&Sink>,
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
            let chunk = trace::record(sink, Kind::Read, Stream::Stdin, bytes, None);
            write_input_frame(writer, &frame).await?;
            trace::record(sink, Kind::Sent, Stream::Stdin, bytes, Some(chunk));
            data = match frame {
                Frame::Stdin(data) => data,
                _ => unreachable!(),
            };
        }
        if eof {
            write_input_frame(writer, &Frame::StdinClosed).await?;
            trace::record(sink, Kind::Eof, Stream::Control, 0, None);
            // EOF closes only remote stdin. Output owns normal session completion.
            return std::future::pending().await;
        }
    }
}

#[cfg(not(test))]
async fn forward_terminal<W: AsyncWrite + Unpin>(
    terminal: &mut Terminal,
    writer: &mut W,
    sink: Option<&Sink>,
) -> Result<i32> {
    let completion = terminal.take_completion();
    forward_terminal_events(terminal.events(), completion, writer, sink).await
}

async fn forward_terminal_events<W: AsyncWrite + Unpin>(
    events: &mut tokio::sync::mpsc::Receiver<Event>,
    completion: tokio::sync::oneshot::Receiver<std::io::Result<()>>,
    writer: &mut W,
    sink: Option<&Sink>,
) -> Result<i32> {
    let send = async {
        while let Some(event) = events.recv().await {
            let (frame, kind, bytes) = match event {
                Event::Resize(size) => (Frame::Resize(size), Stream::Resize, 0),
                Event::Input(bytes) => {
                    let bytes_len = bytes.len();
                    (Frame::Stdin(bytes), Stream::Stdin, bytes_len)
                }
            };
            let chunk = trace::record(sink, Kind::Read, kind, bytes, None);
            write_input_frame(writer, &frame).await?;
            trace::record(sink, Kind::Sent, kind, bytes, Some(chunk));
        }
        // Completion owns EOF, cancellation, and explicit overload errors.
        std::future::pending::<Result<i32>>().await
    };
    tokio::select! {
        biased;
        result = completion => {
            result.context("terminal input worker disappeared")??;
            trace::record(sink, Kind::Closed, Stream::Control, 0, None);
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
    sink: Option<&Sink>,
) -> Result<i32> {
    let mut reader = SessionReader::new(reader);
    loop {
        // This future remains inside the independent output pump across input
        // progress; a partially received frame is never restarted.
        let packet = reader
            .next()
            .await?
            .context("local daemon disconnected before the shell exited")?;
        let bytes = packet.payload();
        match &packet.kind {
            SessionKind::Control(Frame::Ping) => {}
            SessionKind::Stdout => {
                let chunk = trace::record(sink, Kind::Recv, Stream::Stdout, bytes.len(), None);
                output.write_all(bytes).await?;
                output.flush().await?;
                trace::record(
                    sink,
                    Kind::Written,
                    Stream::Stdout,
                    bytes.len(),
                    Some(chunk),
                );
            }
            SessionKind::Stderr => {
                let chunk = trace::record(sink, Kind::Recv, Stream::Stderr, bytes.len(), None);
                error.write_all(bytes).await?;
                error.flush().await?;
                trace::record(
                    sink,
                    Kind::Written,
                    Stream::Stderr,
                    bytes.len(),
                    Some(chunk),
                );
            }
            SessionKind::Control(Frame::Exit(status)) => {
                if let Some(sink) = sink {
                    sink.exit(*status);
                }
                return Ok(*status);
            }
            SessionKind::Control(Frame::Error(error)) => {
                trace::record(sink, Kind::Error, Stream::Control, error.len(), None);
                bail!("{error}")
            }
            _ => bail!("local daemon sent an unexpected shell frame"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn interactive_output_reaches_the_same_pty_without_changing_inherited_flags() {
        use std::io::Read;
        use std::os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd};

        use rustix::fs::{Mode, OFlags, fcntl_getfl, open};

        engine_test!({
            let flags = OFlags::RDWR | OFlags::NOCTTY | OFlags::CLOEXEC;
            let master = open("/dev/ptmx", flags, Mode::empty()).unwrap();
            let fd = master.as_raw_fd();
            // SAFETY: master is an open PTY master throughout these calls.
            let slave = unsafe {
                assert_eq!(libc::grantpt(fd), 0);
                assert_eq!(libc::unlockpt(fd), 0);
                let raw = libc::ioctl(fd, libc::TIOCGPTPEER, flags.bits());
                assert!(raw >= 0, "{}", std::io::Error::last_os_error());
                OwnedFd::from_raw_fd(raw)
            };
            let master_path = format!("/proc/self/fd/{fd}");
            assert!(pty_output::Writer::open(master.as_fd(), &master_path).is_none());
            let path = format!("/proc/self/fd/{}", slave.as_raw_fd());
            let before = fcntl_getfl(&slave).unwrap();
            let mut writer = pty_output::Writer::open(slave.as_fd(), &path).unwrap();
            writer.write_all(b">").await.unwrap();
            let mut prompt = [0; 1];
            let mut poll = libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            };
            // A wrong endpoint must fail this test rather than hang on read.
            assert_eq!(unsafe { libc::poll(&mut poll, 1, 2000) }, 1);
            let mut master = std::fs::File::from(master);
            master.read_exact(&mut prompt).unwrap();
            assert_eq!(&prompt, b">");
            assert_eq!(fcntl_getfl(&slave).unwrap(), before);

            let read_only = open(
                path.as_str(),
                OFlags::RDONLY | OFlags::NOCTTY | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .unwrap();
            let path = format!("/proc/self/fd/{}", read_only.as_raw_fd());
            assert!(pty_output::Writer::open(read_only.as_fd(), &path).is_none());
        });
    }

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
                    result = forward_input(&mut input, &mut writer, shell, None) => panic!("EOF ended the session: {result:?}"),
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
    fn late_stdin_close_preserves_queued_exit_but_does_not_invent_one() {
        engine_test!({
            for exited in [true, false] {
                let (mut daemon, client) = tokio::io::duplex(64);
                write_frame(&mut daemon, &Frame::Stdout(b"ran".to_vec()))
                    .await
                    .unwrap();
                if exited {
                    write_frame(&mut daemon, &Frame::Exit(127)).await.unwrap();
                }
                drop(daemon);
                let (mut read, mut write) = tokio::io::split(client);
                let (mut out, mut err) = (Vec::new(), Vec::new());
                let status = tokio::select! {
                    biased;
                    result = write_input_frame(&mut write, &Frame::StdinClosed) => {
                        panic!("stdin preempted queued output: {result:?}")
                    }
                    result = forward_output(&mut read, &mut out, &mut err, None) => result,
                };
                assert_eq!(out, b"ran");
                assert!(err.is_empty());
                if exited {
                    assert_eq!(status.unwrap(), 127);
                } else {
                    assert!(status.unwrap_err().to_string().contains("disconnected"));
                }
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
                await_ready(&mut reader, None).await.unwrap();
                tokio::select! {
                    result = forward_input(&mut input, &mut writer, true, None) => panic!("input ended: {result:?}"),
                    result = forward_output(&mut reader, &mut stdout, &mut stderr, None) => result.unwrap(),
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
    fn coalesced_maximum_frame_survives_compaction_but_truncated_tail_is_not_forwarded() {
        engine_test!({
            let expected: Vec<_> = (0..MAX_DATA).map(|i| i as u8).collect();
            let mut wire = Vec::new();
            for frame in [
                Frame::Stdout(vec![0xff]),
                Frame::Stderr(expected.clone()),
                Frame::Stdout(vec![1, 2]),
            ] {
                write_frame(&mut wire, &frame).await.unwrap();
            }
            wire.pop();
            let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
            let error = forward_output(&mut wire.as_slice(), &mut stdout, &mut stderr, None)
                .await
                .unwrap_err();
            assert_eq!(
                error.downcast_ref::<std::io::Error>().unwrap().kind(),
                std::io::ErrorKind::UnexpectedEof
            );
            assert_eq!(stdout, [0xff]);
            assert_eq!(stderr, expected);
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
                let pump = forward_terminal_events(&mut input, completion, &mut writer, None);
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
