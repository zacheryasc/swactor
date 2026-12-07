use super::*;
use crate::types::ExitStatus;
use std::io::{self, Read, Write};
use std::pin::Pin;
use std::sync::mpsc;
use std::task::{Context, Poll, Waker};
use std::time::Instant;
use swactor::runtime::RuntimeParts;
use swactor_engine::{Engine, OwnedIoThread, SteppingBackend};

const ROLE: &str = "SWACTOR_ORDERED_STREAM_TEST_ROLE";
const READY: &[u8] = b"ORDERED_STREAM_READY\n";
const DEADLINE: Duration = Duration::from_secs(20);

fn random(seed: &mut u32) -> u32 {
    *seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
    *seed
}

fn poll<F: Future + ?Sized>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

fn complete<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Poll::Ready(result) = poll(future.as_mut()) {
            return result;
        }
        assert!(
            Instant::now() < deadline,
            "ordered process operation stalled"
        );
        std::thread::yield_now();
    }
}

fn until(mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + DEADLINE;
    while !ready() {
        assert!(
            Instant::now() < deadline,
            "ordered process condition stalled"
        );
        std::thread::yield_now();
    }
}

struct Fixture {
    stop_fuse: Option<mpsc::Sender<()>>,
    fuse: Option<OwnedIoThread<()>>,
    engine: Engine,
}

impl Fixture {
    fn new() -> Self {
        let engine = Engine::new(
            RuntimeParts::new(Default::default()),
            SteppingBackend::new(),
        )
        .unwrap();
        let (stop, wait) = mpsc::channel();
        let fuse = engine
            .handle()
            .blocking_work_sender()
            .spawn_owned_thread("output-test-fuse", move || {
                // Also bound regressions in synchronous owner drop/reader joins.
                if matches!(
                    wait.recv_timeout(Duration::from_secs(60)),
                    Err(mpsc::RecvTimeoutError::Timeout)
                ) {
                    eprintln!("ordered process ownership exceeded hard test deadline");
                    std::process::abort();
                }
            })
            .unwrap();
        Self {
            stop_fuse: Some(stop),
            fuse: Some(fuse),
            engine,
        }
    }

    fn spawn(&self, role: &str, terminal: bool) -> (ProcessOutputStream, Input) {
        let blocking = self.engine.handle().blocking_work_sender();
        if terminal {
            let (output, input) =
                spawn_terminal_stream(&blocking, spec(role), TerminalSize { rows: 25, cols: 90 })
                    .unwrap();
            (output, Input::Terminal(input))
        } else {
            let (output, input) = spawn_process_stream(&blocking, spec(role)).unwrap();
            (output, Input::Pipe(input))
        }
    }

    fn joined(&self) {
        until(|| self.engine.handle().ownership_snapshot().blocking == 1);
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop_fuse.take();
        if let Some(fuse) = self.fuse.take() {
            let _ = fuse.join();
        }
    }
}

enum Input {
    Pipe(ProcessStdin),
    Terminal(TerminalInput),
}
impl Input {
    async fn write(&mut self, bytes: Vec<u8>) -> io::Result<()> {
        match self {
            Self::Pipe(input) => input.write_all(bytes).await,
            Self::Terminal(input) => input.write_all(bytes).await,
        }
    }
    fn close(&mut self) {
        if let Self::Pipe(input) = self {
            complete(input.close()).unwrap();
        }
    }
}

fn spec(role: &str) -> ProcessSpec {
    ProcessSpec {
        command: std::env::current_exe()
            .unwrap()
            .to_string_lossy()
            .into_owned(),
        args: vec![
            "--exact".to_owned(),
            "output::process_tests::stream_child".to_owned(),
            "--nocapture".to_owned(),
        ],
        env: [(ROLE.to_owned(), role.to_owned())].into(),
        working_dir: None,
        label: None,
    }
}

#[test]
fn stream_child() {
    let Ok(role) = std::env::var(ROLE) else {
        return;
    };
    #[cfg(target_os = "linux")]
    if role == "raw-echo" {
        let mut settings: libc::termios = unsafe { std::mem::zeroed() };
        assert_eq!(unsafe { libc::tcgetattr(0, &mut settings) }, 0);
        unsafe {
            libc::cfmakeraw(&mut settings);
        }
        assert_eq!(unsafe { libc::tcsetattr(0, libc::TCSANOW, &settings) }, 0);
    }
    if role == "burst" {
        let mut output = io::stdout().lock();
        loop {
            if output.write_all(&[b'x'; OUTPUT_CHUNK_BYTES]).is_err() {
                std::process::exit(19);
            }
        }
    }
    if role == "idle" {
        loop {
            std::thread::park();
        }
    }
    #[cfg(target_os = "linux")]
    if role == "owner" {
        let fixture = Fixture::new();
        let (mut output, _input) = fixture.spawn("idle", false);
        let ProcessOutput::Started { pid } = complete(output.recv()).unwrap() else {
            panic!("nested child failed");
        };
        writeln!(io::stdout(), "OWNED_CHILD={pid}").unwrap();
        io::stdout().flush().unwrap();
        loop {
            std::thread::park();
        }
    }
    assert!(matches!(role.as_str(), "echo" | "raw-echo"));
    io::stdout().write_all(READY).unwrap();
    io::stdout().flush().unwrap();
    let mut input = io::stdin().lock();
    let mut length = [0; 4];
    input.read_exact(&mut length).unwrap();
    let mut bytes = vec![0; u32::from_le_bytes(length) as usize];
    input.read_exact(&mut bytes).unwrap();
    if role == "echo" {
        assert_eq!(
            input.read(&mut [0]).unwrap(),
            0,
            "pipe EOF must follow writes"
        );
    }
    let mut seed = 0x7374_726d;
    let mut output = io::stdout().lock();
    let mut offset = 0;
    while offset < bytes.len() {
        let end = (offset + 1 + random(&mut seed) as usize % 13007).min(bytes.len());
        output.write_all(&bytes[offset..end]).unwrap();
        offset = end;
    }
    output.flush().unwrap();
    io::stderr().write_all(&bytes).unwrap();
    io::stderr().flush().unwrap();
    std::process::exit(23);
}

struct Identity {
    #[cfg(target_os = "linux")]
    handle: std::os::fd::OwnedFd,
    #[cfg(windows)]
    handle: std::os::windows::io::OwnedHandle,
}
impl Identity {
    fn open(pid: u32) -> Self {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::FromRawFd;
            let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
            assert!(fd >= 0, "pidfd_open: {}", io::Error::last_os_error());
            Self {
                handle: unsafe { std::os::fd::OwnedFd::from_raw_fd(fd as i32) },
            }
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::FromRawHandle;
            use windows_sys::Win32::System::Threading::{OpenProcess, PROCESS_SYNCHRONIZE};
            let handle = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
            assert!(
                !handle.is_null(),
                "OpenProcess: {}",
                io::Error::last_os_error()
            );
            Self {
                handle: unsafe { std::os::windows::io::OwnedHandle::from_raw_handle(handle) },
            }
        }
    }
    fn exited(&self) -> bool {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            let mut fd = libc::pollfd {
                fd: self.handle.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            unsafe { libc::poll(&mut fd, 1, 0) > 0 }
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            use windows_sys::Win32::{
                Foundation::WAIT_OBJECT_0, System::Threading::WaitForSingleObject,
            };
            unsafe { WaitForSingleObject(self.handle.as_raw_handle(), 0) == WAIT_OBJECT_0 }
        }
    }
}

fn started(output: &mut ProcessOutputStream) -> Identity {
    let ProcessOutput::Started { pid } = complete(output.recv()).expect("startup event") else {
        panic!("startup must precede bytes");
    };
    Identity::open(pid)
}

fn ready(output: &mut ProcessOutputStream) {
    let mut bytes = Vec::new();
    loop {
        match complete(output.recv()).unwrap() {
            ProcessOutput::Stdout(chunk) => bytes.extend(chunk),
            event => panic!("unexpected event before readiness: {event:?}"),
        }
        if bytes.ends_with(READY) {
            return;
        }
    }
}

fn full(output: &ProcessOutputStream) {
    until(|| output.buffer.state.lock().unwrap().chunks.len() == OUTPUT_CHUNKS);
    let state = output.buffer.state.lock().unwrap();
    let bytes: usize = state
        .chunks
        .iter()
        .map(|chunk| match chunk {
            ProcessOutput::Stdout(bytes) | ProcessOutput::Stderr(bytes) => bytes.len(),
            _ => panic!("lifecycle must not occupy data admission"),
        })
        .sum();
    assert!(bytes <= OUTPUT_CHUNKS * OUTPUT_CHUNK_BYTES);
    assert!(
        !state.finished,
        "full burst must backpressure a live producer"
    );
}

fn payload(seed: &mut u32) -> Vec<u8> {
    (0..(OUTPUT_CHUNKS * OUTPUT_CHUNK_BYTES * 4 + 137))
        .map(|_| (random(seed) >> 24) as u8)
        .collect()
}

fn send_payload(input: &mut Input, bytes: &[u8], seed: &mut u32) {
    complete(input.write((bytes.len() as u32).to_le_bytes().to_vec())).unwrap();
    let mut offset = 0;
    while offset < bytes.len() {
        let end = (offset + 1 + random(seed) as usize % (16 * 1024)).min(bytes.len());
        complete(input.write(bytes[offset..end].to_vec())).unwrap();
        offset = end;
    }
    input.close();
}

fn drain(output: &mut ProcessOutputStream, seed: &mut u32) -> (Vec<u8>, Vec<u8>, ExitStatus) {
    let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
    loop {
        if random(seed).is_multiple_of(4) {
            std::thread::yield_now();
        }
        match complete(output.recv()).expect("terminal status before EOF") {
            ProcessOutput::Stdout(bytes) => stdout.extend(bytes),
            ProcessOutput::Stderr(bytes) => stderr.extend(bytes),
            ProcessOutput::Exited { status } => {
                assert_eq!(
                    complete(output.recv()),
                    None,
                    "no bytes after terminal status"
                );
                return (stdout, stderr, status);
            }
            event => panic!("unexpected stream event: {event:?}"),
        }
    }
}

#[test]
fn randomized_pipe_bytes_exceed_bound_and_exit_only_after_drain() {
    for mut seed in [1, 17, 0xfeed_cafe] {
        let fixture = Fixture::new();
        let (mut output, mut input) = fixture.spawn("echo", false);
        let identity = started(&mut output);
        ready(&mut output);
        let bytes = payload(&mut seed);
        send_payload(&mut input, &bytes, &mut seed);
        full(&output);
        let (stdout, stderr, status) = drain(&mut output, &mut seed);
        assert_eq!(stdout, bytes);
        assert_eq!(stderr, bytes);
        assert_eq!(status, ExitStatus::Code(23));
        assert!(identity.exited());
        fixture.joined();
    }
}

#[cfg(target_os = "linux")]
#[test]
fn raw_native_terminal_bytes_exceed_bound_and_remain_merged() {
    let fixture = Fixture::new();
    let (mut output, mut input) = fixture.spawn("raw-echo", true);
    let identity = started(&mut output);
    ready(&mut output);
    let mut seed = 0x1742;
    let bytes = payload(&mut seed);
    send_payload(&mut input, &bytes, &mut seed);
    full(&output);
    let (stdout, stderr, status) = drain(&mut output, &mut seed);
    assert_eq!(stdout.len(), bytes.len() * 2);
    assert_eq!(&stdout[..bytes.len()], bytes);
    assert_eq!(&stdout[bytes.len()..], bytes);
    assert!(stderr.is_empty());
    assert_eq!(status, ExitStatus::Code(23));
    assert!(identity.exited());
    fixture.joined();
}

#[test]
fn full_pipe_and_native_terminal_cancel_without_consumer_or_input_progress() {
    for terminal in [false, true] {
        for mut seed in [11, 29, 83] {
            let fixture = Fixture::new();
            let (mut output, mut input) = fixture.spawn("burst", terminal);
            let identity = started(&mut output);
            full(&output);
            // Deterministic alternate draining/refilling/cancelling schedules.
            for _ in 0..random(&mut seed) % 31 {
                assert!(matches!(
                    complete(output.recv()),
                    Some(ProcessOutput::Stdout(_))
                ));
            }
            full(&output);
            let pending = input.write(vec![b'z'; 16 * 1024]);
            let mut pending = std::pin::pin!(pending);
            let first = poll(pending.as_mut());
            output.cancel().unwrap();
            // Deliberately no recv: producer and supervisor must finish anyway.
            until(|| output.buffer.state.lock().unwrap().finished);
            match first {
                Poll::Ready(result) => result.unwrap(), // Delivered before cancellation.
                Poll::Pending => {
                    let _ = complete(pending); // Delivery can race cancellation.
                }
            }
            assert!(identity.exited());
            let (_, _, status) = drain(&mut output, &mut seed);
            assert_ne!(status, ExitStatus::Code(23));
            fixture.joined();
        }
    }
}

#[test]
fn full_pipe_and_native_terminal_owner_drop_joins_with_held_input() {
    for terminal in [false, true] {
        let fixture = Fixture::new();
        let (mut output, mut input) = fixture.spawn("burst", terminal);
        let identity = started(&mut output);
        full(&output);
        drop(output);
        assert!(identity.exited());
        assert_eq!(
            complete(input.write(b"late".to_vec())).unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        fixture.joined();
    }
}

#[test]
fn blocked_stream_cannot_starve_an_independent_session() {
    let fixture = Fixture::new();
    let (mut blocked, _held_input) = fixture.spawn("burst", false);
    let blocked_identity = started(&mut blocked);
    full(&blocked);
    let (mut output, mut input) = fixture.spawn("echo", false);
    let identity = started(&mut output);
    ready(&mut output);
    let mut seed = 239;
    let bytes = payload(&mut seed);
    send_payload(&mut input, &bytes, &mut seed);
    let (stdout, stderr, status) = drain(&mut output, &mut seed);
    assert_eq!((stdout, stderr), (bytes.clone(), bytes));
    assert_eq!(status, ExitStatus::Code(23));
    assert!(identity.exited());
    assert!(!blocked_identity.exited());
    drop(blocked);
    assert!(blocked_identity.exited());
    fixture.joined();
}

#[cfg(target_os = "linux")]
#[test]
fn abrupt_daemon_death_kills_its_direct_owned_child() {
    // Adopt only to reap this exact crash-orphaned child, never by PID lookup.
    assert_eq!(
        unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
        0
    );
    let fixture = Fixture::new();
    let (mut output, _input) = fixture.spawn("owner", false);
    let owner = started(&mut output);
    let mut bytes = Vec::new();
    let child = loop {
        let Some(ProcessOutput::Stdout(chunk)) = complete(output.recv()) else {
            panic!("owner must report nested child");
        };
        bytes.extend(chunk);
        let pid = bytes
            .split(|byte| *byte == b'\n')
            .filter_map(|line| std::str::from_utf8(line).ok())
            .find_map(|line| {
                line.strip_prefix("OWNED_CHILD=")
                    .and_then(|pid| pid.parse::<u32>().ok())
            });
        if bytes.ends_with(b"\n")
            && let Some(pid) = pid
        {
            break Identity::open(pid);
        }
    };
    drop(output); // Kills the daemon process without unwinding its inner owner.
    assert!(owner.exited());
    until(|| child.exited());
    use std::os::fd::AsRawFd;
    let mut status: libc::siginfo_t = unsafe { std::mem::zeroed() };
    loop {
        let result = unsafe {
            libc::waitid(
                libc::P_PIDFD,
                child.handle.as_raw_fd() as u32,
                &mut status,
                libc::WEXITED,
            )
        };
        if result == 0 {
            break;
        }
        assert_eq!(
            io::Error::last_os_error().kind(),
            io::ErrorKind::Interrupted
        );
    }
    fixture.joined();
}

#[test]
fn spawn_failure_is_a_single_terminal_and_closes_held_input() {
    let fixture = Fixture::new();
    let mut spec = spec("idle");
    spec.command.push_str(".nonexistent-ordered-stream-child");
    let (mut output, mut input) =
        spawn_process_stream(&fixture.engine.handle().blocking_work_sender(), spec).unwrap();
    assert!(matches!(
        complete(output.recv()),
        Some(ProcessOutput::SpawnFailed { .. })
    ));
    assert_eq!(complete(output.recv()), None);
    assert_eq!(
        complete(input.write_all(b"late".to_vec()))
            .unwrap_err()
            .kind(),
        io::ErrorKind::BrokenPipe
    );
    fixture.joined();
}

#[test]
fn cancellation_before_startup_observation_does_not_regress_lifecycle() {
    let fixture = Fixture::new();
    let (mut output, _input) = fixture.spawn("idle", false);
    output.cancel().unwrap();
    assert!(matches!(
        complete(output.recv()),
        Some(ProcessOutput::Started { .. })
    ));
    // Cancellation reports the real OS status; closing a Windows Job can return
    // zero. The idle child never exits itself: bounded terminal + EOF proves stop.
    let _ = drain(&mut output, &mut 42);
    fixture.joined();
}
