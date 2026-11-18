//! Linux process-level fleet regression and replayable chaos campaign.
//! Run: cargo test -p switchboard --test fleet -- --nocapture
//! Replay: SWITCHBOARD_FLEET_SEED=123 SWITCHBOARD_FLEET_STEPS=12 <same command>.
//! All commands and signals address disposable, harness-owned processes only.
//! Requires Linux 5.3+ (/proc and pidfds), /bin/sh, /bin/sleep, and /usr/bin/yes.
#![cfg(target_os = "linux")]

use std::fs::{self, File};
use std::future::Future;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use swactor::runtime::RuntimeParts;
use swactor_engine::{Engine, TokioBackend, TokioConfig};
use swactor_process::{
    ProcessOutput, ProcessSpec, TerminalSize, child_kill, child_try_wait, child_wait,
    command_spawn, spawn_terminal_stream,
};

// The driver bounds authenticated peer silence to 30s, sampled every 5s.
// Include teardown and scheduling headroom without timing out quiet commands.
const WAIT: Duration = Duration::from_secs(45);
const MAX_OUTPUT: usize = 8 * 1024 * 1024;

fn tick() {
    // Poll pacing only: every oracle checks a real process, byte stream, or /proc.
    std::thread::sleep(Duration::from_millis(10));
}

fn complete<T>(future: impl Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let end = Instant::now() + WAIT;
    loop {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        if let std::task::Poll::Ready(value) = future.as_mut().poll(&mut context) {
            return value;
        }
        assert!(Instant::now() < end, "owned native console operation stalled");
        tick();
    }
}

fn nonblocking(fd: &impl AsRawFd) {
    // SAFETY: fcntl changes only the flags of this live, owned descriptor.
    let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
    assert!(flags >= 0);
    assert_eq!(unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) }, 0);
}

fn drain(reader: &mut impl Read, bytes: &mut Vec<u8>) {
    let mut buffer = [0; 8192];
    loop {
        match reader.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => {
                assert!(bytes.len() + n <= MAX_OUTPUT, "owned child exceeded output bound");
                bytes.extend_from_slice(&buffer[..n]);
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => panic!("read owned child: {error}"),
        }
    }
}

struct Process {
    child: Child,
    input: Option<ChildStdin>,
    out: Vec<u8>,
    err: Vec<u8>,
    status: Option<ExitStatus>,
    evidence: PathBuf,
    deadline: Instant,
}

impl Process {
    fn spawn(mut command: Command, evidence: PathBuf, deadline: Instant) -> Self {
        command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).process_group(0);
        let mut child = command_spawn(&mut command).expect("spawn owned Switchboard binary");
        let input = child.stdin.take();
        nonblocking(input.as_ref().unwrap());
        nonblocking(child.stdout.as_ref().unwrap());
        nonblocking(child.stderr.as_ref().unwrap());
        Self { child, input, out: Vec::new(), err: Vec::new(), status: None, evidence, deadline }
    }

    fn poll(&mut self) {
        drain(self.child.stdout.as_mut().unwrap(), &mut self.out);
        drain(self.child.stderr.as_mut().unwrap(), &mut self.err);
        if self.status.is_none() {
            self.status = child_try_wait(&mut self.child).expect("poll owned child");
        }
    }

    fn limit(&self) -> Instant {
        self.deadline.min(Instant::now() + WAIT)
    }

    fn send(&mut self, bytes: &[u8], chunk: usize) {
        let end = self.limit();
        let mut offset = 0;
        while offset < bytes.len() {
            self.poll();
            assert!(self.status.is_none(), "child exited before stdin delivery: {:?}; {}", self.status, String::from_utf8_lossy(&self.err));
            match self.input.as_mut().expect("stdin still open").write(&bytes[offset..bytes.len().min(offset + chunk)]) {
                Ok(0) => panic!("zero-length child stdin write"),
                Ok(n) => offset += n,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => tick(),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {},
                Err(error) => panic!("write owned child: {error}"),
            }
            assert!(Instant::now() < end, "stdin delivery deadline");
        }
    }

    fn eof(&mut self) { self.input.take(); }

    fn finish(&mut self) -> ExitStatus {
        let end = self.limit();
        loop {
            self.poll();
            if let Some(status) = self.status {
                // The producer has exited; collect its final kernel-buffered bytes.
                self.poll();
                return status;
            }
            assert!(Instant::now() < end, "child deadline: {}; stderr={}", self.evidence.display(), String::from_utf8_lossy(&self.err));
            tick();
        }
    }

    fn marker(&mut self, marker: &[u8], stderr: bool) {
        let end = self.limit();
        loop {
            self.poll();
            let bytes = if stderr { &self.err } else { &self.out };
            if bytes.windows(marker.len()).any(|window| window == marker) { return; }
            assert!(self.status.is_none(), "child exited before barrier: {:?}; {}", self.status, String::from_utf8_lossy(&self.err));
            assert!(Instant::now() < end, "missing byte barrier {:?}", String::from_utf8_lossy(marker));
            tick();
        }
    }

    fn signal(&mut self, signal: i32) {
        self.status = child_try_wait(&mut self.child).unwrap();
        assert!(self.status.is_none(), "signal target already exited");
        // SAFETY: this PID is retained as an unreaped owned Child, never looked up by name.
        assert_eq!(unsafe { libc::kill(self.child.id() as i32, signal) }, 0);
    }

    fn assert_output(&mut self, code: i32, out: &[u8], err: &[u8]) {
        assert_eq!(self.finish().code(), Some(code), "stderr={}", String::from_utf8_lossy(&self.err));
        assert_eq!(self.out, out, "stdout byte corruption");
        assert_eq!(self.err, err, "stderr byte corruption or stream merging");
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        // Never depend on the success path to reap direct children. SIGCONT also
        // makes cleanup work when an assertion fires during a paused-node fault.
        if self.status.is_none() {
            self.status = child_try_wait(&mut self.child).ok().flatten();
        }
        if self.status.is_none() {
            unsafe {
                libc::kill(self.child.id() as i32, libc::SIGCONT);
                libc::kill(-(self.child.id() as i32), libc::SIGKILL);
            }
            let _ = child_kill(&mut self.child);
            let _ = child_wait(&mut self.child);
        }
        // Capture bytes emitted since the last observation, including the failure
        // that triggered teardown. Cleanup must not panic or wait for more output.
        let outputs: [(&mut dyn Read, &mut Vec<u8>); 2] = [
            (self.child.stdout.as_mut().unwrap(), &mut self.out),
            (self.child.stderr.as_mut().unwrap(), &mut self.err),
        ];
        let mut buffer = [0; 8192];
        for (reader, bytes) in outputs {
            while bytes.len() < MAX_OUTPUT {
                let capacity = buffer.len().min(MAX_OUTPUT - bytes.len());
                match reader.read(&mut buffer[..capacity]) {
                    Ok(0) => break,
                    Ok(n) => bytes.extend_from_slice(&buffer[..n]),
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
        }
        let _ = fs::write(self.evidence.with_extension("stdout"), &self.out);
        let _ = fs::write(self.evidence.with_extension("stderr"), &self.err);
    }
}

struct Directory(PathBuf);
impl Directory {
    fn new(seed: u64) -> Self {
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        // Use a short TMPDIR when overriding it: Unix socket paths have 108 bytes.
        let path = std::env::temp_dir().join(format!("sbf-{}-{nonce:x}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        fs::create_dir(path.join("evidence")).unwrap();
        eprintln!("fleet seed={seed}; evidence={}", path.join("evidence").display());
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        // Evidence contains only public IDs, fixed probe output, and event traces.
        // Private keys, IPC sockets, bootstrap, and executables are never retained.
        let _ = fs::remove_dir_all(self.0.join("run"));
    }
}

struct Node {
    label: String,
    home: PathBuf,
    state: PathBuf,
    public: String,
    process: Option<Process>,
}

struct Fleet {
    nodes: Vec<Node>,
    binary: PathBuf,
    serial: usize,
    trace: File,
    deadline: Instant,
    directory: Directory,
}

impl Fleet {
    fn new(seed: u64, relay: &str) -> Self {
        let directory = Directory::new(seed);
        let run = directory.0.join("run");
        fs::create_dir(&run).unwrap();
        let binary = run.join("switchboard");
        fs::copy(env!("CARGO_BIN_EXE_switchboard"), &binary).unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        let trace = File::create(directory.0.join("evidence/actions.jsonl")).unwrap();
        let mut fleet = Self { nodes: Vec::new(), binary, serial: 0, trace, deadline: Instant::now() + Duration::from_secs(480), directory };
        fleet.record(serde_json::json!({"seed": seed, "version": 1}));
        for label in ["operator", "alpha", "beta"] {
            let home = run.join(fleet.nodes.len().to_string());
            fs::create_dir(&home).unwrap();
            for part in ["data", "runtime", "tmp"] { fs::create_dir(home.join(part)).unwrap(); }
            fs::DirBuilder::new().mode(0o700).create(home.join("data/switchboard")).unwrap();
            fs::set_permissions(home.join("runtime"), fs::Permissions::from_mode(0o700)).unwrap();
            let state = home.join("identity");
            let mut command = fleet.command(&home);
            command.arg("identity").arg("--state").arg(&state);
            let mut child = fleet.spawn(command, "identity");
            child.eof();
            assert_eq!(child.finish().code(), Some(0));
            assert!(child.err.is_empty());
            let public = String::from_utf8(child.out.clone()).unwrap().trim().to_owned();
            public.parse::<iroh::PublicKey>().expect("identity command prints a public key");
            fleet.nodes.push(Node { label: label.to_owned(), home, state, public, process: None });
        }
        fs::write(run.join("bootstrap.json"), serde_json::to_vec(&serde_json::json!({
            "relay_url": relay, "operator_public_key": fleet.nodes[0].public,
        })).unwrap()).unwrap();
        fleet
    }

    fn record(&mut self, event: serde_json::Value) {
        writeln!(self.trace, "{event}").unwrap();
        self.trace.flush().unwrap();
        eprintln!("fleet {event}");
    }

    fn command(&self, home: &Path) -> Command {
        let mut command = Command::new(&self.binary);
        // No inherited operator config, shell startup file, proxy, credentials,
        // or external relay setting; the copied executable owns its bootstrap.
        command.env_clear().env("PATH", "/usr/bin:/bin").env("HOME", home)
            .env("XDG_DATA_HOME", home.join("data"))
            .env("XDG_CONFIG_HOME", home.join("config"))
            .env("XDG_RUNTIME_DIR", home.join("runtime"))
            .env("TMPDIR", home.join("tmp")).env("SHELL", "/bin/sh")
            .env("LANG", "C").current_dir(home);
        command
    }

    fn spawn(&mut self, command: Command, kind: &str) -> Process {
        assert!(Instant::now() < self.deadline, "fleet overall deadline");
        self.serial += 1;
        let evidence = self.directory.0.join(format!("evidence/{:04}-{kind}", self.serial));
        Process::spawn(command, evidence, self.deadline)
    }

    fn start(&mut self, index: usize) {
        assert!(self.nodes[index].process.is_none());
        self.record(serde_json::json!({"action": "start", "node": index, "label": self.nodes[index].label}));
        let node = &self.nodes[index];
        let mut command = self.command(&node.home);
        command.arg("--state").arg(&node.state).arg("--name").arg(&node.label)
            .args(["--dashboard-port", "0", "--shell", "/bin/sh"]);
        let mut process = self.spawn(command, "daemon");
        process.marker(b"Dashboard: http://", false);
        self.nodes[index].process = Some(process);
    }

    fn stop(&mut self, index: usize, abrupt: bool) {
        self.record(serde_json::json!({"action": if abrupt { "kill" } else { "graceful_close" }, "node": index}));
        let mut process = self.nodes[index].process.take().unwrap();
        process.signal(if abrupt { libc::SIGKILL } else { libc::SIGTERM });
        let status = process.finish();
        if abrupt { assert_eq!(status.signal(), Some(libc::SIGKILL)); }
        else { assert_eq!(status.code(), Some(0), "graceful node shutdown failed"); }
    }

    fn session(&mut self, target: &str) -> Process {
        let mut command = self.command(&self.nodes[0].home);
        command.args(["connect", target]);
        self.spawn(command, "connect")
    }

    fn probe(&mut self, target: &str) -> Process {
        let mut session = self.session(target);
        // Rejection may close stdin before the first write. Preserve its real
        // status and diagnostic rather than turning that race into a panic.
        match session.input.as_mut().unwrap().write_all(b"printf 'fleet-ready\\n'\n") {
            Ok(()) => {},
            Err(error) if error.kind() == io::ErrorKind::BrokenPipe => {},
            Err(error) => panic!("write readiness probe: {error}"),
        }
        session.eof();
        session.finish();
        session
    }

    fn ready(&mut self, index: usize) {
        let target = self.nodes[index].public.clone();
        let end = self.deadline.min(Instant::now() + WAIT);
        loop {
            self.alive();
            let session = self.probe(&target);
            if session.status.unwrap().success() {
                assert_eq!(session.out, b"fleet-ready\n");
                assert!(session.err.is_empty());
                return;
            }
            assert!(Instant::now() < end, "member never became shell-ready: {}", String::from_utf8_lossy(&session.err));
            tick();
        }
    }

    fn alive(&mut self) {
        for node in &mut self.nodes {
            if let Some(process) = &mut node.process {
                process.poll();
                assert!(process.status.is_none(), "daemon {} exited: {:?}: {}", node.label, process.status, String::from_utf8_lossy(&process.err));
            }
        }
    }

    fn identity_unchanged(&mut self, index: usize) {
        let node = &self.nodes[index];
        let mut command = self.command(&node.home);
        command.arg("identity").arg("--state").arg(&node.state);
        let expected = format!("{}\n", node.public);
        let mut child = self.spawn(command, "retained-identity");
        child.eof();
        child.assert_output(0, expected.as_bytes(), b"");
    }

    fn named_identity(&mut self, target: &str, index: usize) {
        let expected = format!("{}\n", self.nodes[index].home.display());
        let mut session = self.session(target);
        session.send(b"printf '%s\\n' \"$PWD\"\n", 4096);
        session.eof();
        session.assert_output(0, expected.as_bytes(), b"");
    }

    fn membership_ready(&mut self) {
        let end = self.deadline.min(Instant::now() + WAIT);
        loop {
            self.alive();
            let output = String::from_utf8_lossy(&self.nodes[0].process.as_ref().unwrap().out);
            let address: SocketAddr = output.lines().find_map(|line|
                line.strip_prefix("Dashboard: http://")?.strip_suffix('/')?.parse().ok()
            ).expect("daemon advertises its loopback dashboard address");
            assert!(address.ip().is_loopback());
            if let Ok(snapshot) = dashboard_snapshot(address) {
                let latest = snapshot["frames"].as_array().and_then(|frames| frames.iter()
                    .filter(|frame| frame["decoded_payload"]["node_id"].as_str() == Some(self.nodes[0].public.as_str()))
                    .max_by_key(|frame| (frame["stream"]["life"].as_u64().unwrap_or(0), frame["position"].as_u64().unwrap_or(0))));
                if let Some(peers) = latest.and_then(|frame| frame["decoded_payload"]["peers"].as_array()) {
                    if self.nodes.iter().skip(1).filter(|node| node.process.is_some()).all(|node|
                        peers.iter().any(|peer| peer["node_id"].as_str() == Some(node.public.as_str())
                            && peer["membership"] == "alive" && peer["connected"] == true)
                    ) { return; }
                }
            }
            assert!(Instant::now() < end, "operator membership did not converge in live dashboard telemetry");
            tick();
        }
    }

    fn held(&mut self, index: usize, workload: &str) -> (Process, RemoteProcess) {
        let target = self.nodes[index].public.clone();
        let mut session = self.session(&target);
        session.send(format!("printf 'REMOTE:%s\\n' \"$$\" >&2; {workload}\n").as_bytes(), 4096);
        session.marker(b"\n", true);
        let line = String::from_utf8(session.err.clone()).unwrap();
        let pid: u32 = line.trim().strip_prefix("REMOTE:").expect("remote PID barrier").parse().unwrap();
        let remote = RemoteProcess::capture(pid, self.nodes[index].process.as_ref().unwrap().child.id());
        (session, remote)
    }

    fn exact(&mut self, index: usize, chunk: usize, value: u8, code: u8) {
        let target = self.nodes[index].public.clone();
        let mut session = self.session(&target);
        let (script, out, err) = payload(value, code);
        session.send(&script, chunk);
        session.eof();
        session.assert_output(i32::from(code), &out, &err);
    }
}

impl Drop for Fleet {
    fn drop(&mut self) {
        // Managed shells use separate process groups. On assertion failure,
        // capture owned descendants before dropping their daemon parents.
        let mut owned: Vec<_> = self.nodes.iter().filter_map(|node| node.process.as_ref())
            .filter(|process| process.status.is_none()).map(|process| process.child.id()).collect();
        let mut descendants = Vec::new();
        if let Ok(entries) = fs::read_dir("/proc") {
            let candidates: Vec<_> = entries.filter_map(Result::ok)
                .filter_map(|entry| entry.file_name().to_str()?.parse::<u32>().ok())
                .filter_map(|pid| proc_identity(pid).map(|identity| (pid, identity))).collect();
            loop {
                let before = owned.len();
                for (pid, (parent, started, state)) in &candidates {
                    if *state != 'Z' && owned.contains(parent) && !owned.contains(pid) {
                        owned.push(*pid);
                        if let Some(process) = RemoteProcess::track(*pid, started.clone()) {
                            descendants.push(process);
                        }
                    }
                }
                if owned.len() == before { break; }
            }
        }
        drop(descendants);
        // Fields drop normally: direct children before the secret directory.
    }
}

fn dashboard_snapshot(address: SocketAddr) -> io::Result<serde_json::Value> {
    let mut socket = TcpStream::connect_timeout(&address, Duration::from_secs(1))?;
    socket.set_read_timeout(Some(Duration::from_secs(1)))?;
    socket.set_write_timeout(Some(Duration::from_secs(1)))?;
    socket.write_all(b"GET /api/view/telemetry/live HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
    let mut response = Vec::new();
    socket.take(2 * 1024 * 1024).read_to_end(&mut response)?;
    let split = response.windows(4).position(|part| part == b"\r\n\r\n")
        .ok_or_else(|| io::Error::other("dashboard HTTP header missing"))?;
    if !response.starts_with(b"HTTP/1.0 200") && !response.starts_with(b"HTTP/1.1 200") {
        return Err(io::Error::other("dashboard did not return HTTP 200"));
    }
    serde_json::from_slice(&response[split + 4..]).map_err(io::Error::other)
}

// A remote shell has its own process group. Track PID + Linux start time rather
// than assuming daemon process-group cleanup includes it, or killing by name.
struct RemoteProcess { pid: u32, started: String, pidfd: OwnedFd }
fn proc_identity(pid: u32) -> Option<(u32, String, char)> {
    let text = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let fields: Vec<_> = text.rsplit_once(") ")?.1.split_whitespace().collect();
    Some((fields.get(1)?.parse().ok()?, fields.get(19)?.to_string(), fields.first()?.chars().next()?))
}
impl RemoteProcess {
    fn track(pid: u32, started: String) -> Option<Self> {
        // pidfds keep cleanup tied to this process even if its numeric PID is
        // recycled between an observation and the subsequent cleanup syscall.
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
        if fd < 0 { return None; }
        let pidfd = unsafe { OwnedFd::from_raw_fd(fd as i32) };
        if !proc_identity(pid).is_some_and(|(_, current, _)| current == started) { return None; }
        Some(Self { pid, started, pidfd })
    }
    fn capture(pid: u32, daemon: u32) -> Self {
        let (parent, started, state) = proc_identity(pid).expect("remote process exists at barrier");
        assert_eq!(parent, daemon, "remote PID must belong to the owned daemon");
        assert_ne!(state, 'Z');
        Self::track(pid, started).expect("retain owned remote shell pidfd (Linux 5.3+)")
    }
    fn running(&self) -> bool {
        proc_identity(self.pid).is_some_and(|(_, start, state)| start == self.started && state != 'Z')
    }
    fn gone(&self) {
        let end = Instant::now() + WAIT;
        while self.running() {
            assert!(Instant::now() < end, "owned remote shell {} leaked after cancellation/fault", self.pid);
            tick();
        }
    }
}
impl Drop for RemoteProcess {
    fn drop(&mut self) {
        if self.running() {
            unsafe {
                libc::syscall(libc::SYS_pidfd_send_signal, self.pidfd.as_raw_fd(), libc::SIGCONT, std::ptr::null::<libc::siginfo_t>(), 0);
                libc::syscall(libc::SYS_pidfd_send_signal, self.pidfd.as_raw_fd(), libc::SIGKILL, std::ptr::null::<libc::siginfo_t>(), 0);
            }
        }
    }
}

fn payload(value: u8, code: u8) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    // POSIX printf octal escapes produce every byte including NUL and invalid
    // UTF-8; the transport must not normalize CR/LF or conflate stderr/stdout.
    let out: Vec<u8> = (0..=255).cycle().take(4096).map(|byte: u8| byte.wrapping_add(value)).collect();
    let err: Vec<u8> = out.iter().rev().copied().collect();
    let escaped = |bytes: &[u8]| bytes.iter().map(|byte| format!("\\{byte:03o}")).collect::<String>();
    let script = format!("printf '{}'\nprintf '{}' >&2\nexit {code}\n", escaped(&out), escaped(&err)).into_bytes();
    (script, out, err)
}

struct Random(u64);
impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        self.0
    }
}

#[test]
fn production_fleet_and_seeded_chaos() {
    let seed = std::env::var("SWITCHBOARD_FLEET_SEED").map(|value| value.parse().expect("decimal u64 seed")).unwrap_or(0x5b04_2026);
    let steps: usize = std::env::var("SWITCHBOARD_FLEET_STEPS").map(|value| value.parse().expect("integer campaign length")).unwrap_or(12);
    assert!((1..=64).contains(&steps), "campaign bound is 1..=64 actions");
    // The composition root owns the only asynchronous execution capability.
    // No ambient Runtime::new, tokio::spawn, or hidden per-fixture runtime.
    let engine = Engine::new(RuntimeParts::new(Default::default()), TokioBackend::new(TokioConfig {
        worker_threads: 2, ..Default::default()
    }).unwrap()).unwrap();
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    engine.task_spawner().spawn(async move {
        let mut relay = iroh_relay::server::RelayConfig::new((std::net::Ipv4Addr::LOCALHOST, 0));
        relay.key_cache_capacity = Some(256);
        let mut config = iroh_relay::server::ServerConfig::default();
        config.relay = Some(relay);
        let server = iroh_relay::server::Server::spawn(config).await.unwrap();
        let url = server.http_url().expect("local relay HTTP URL");
        let _ = sender.send((server, url));
    });
    let (relay, url) = receiver.recv_timeout(WAIT).expect("owned relay startup");
    let mut fleet = Fleet::new(seed, url.as_str());
    fleet.record(serde_json::json!({"scenario": "member-before-operator"}));
    fleet.start(1);
    fleet.start(0);
    fleet.start(2);
    fleet.ready(1);
    fleet.ready(2);

    fleet.record(serde_json::json!({"scenario": "exact-bytes-eof-simultaneous"}));
    let mut first = fleet.session(&fleet.nodes[1].public.clone());
    let mut second = fleet.session(&fleet.nodes[2].public.clone());
    // Both sessions are admitted and running before either receives EOF.
    first.send(b"printf 'first\\n'\n", 1);
    second.send(b"printf 'second\\n' >&2\n", 3);
    first.marker(b"first\n", false);
    second.marker(b"second\n", true);
    first.send(b"exit 23\n", 2);
    second.send(b"exit 41\n", 5);
    first.eof(); second.eof();
    first.assert_output(23, b"first\n", b"");
    second.assert_output(41, b"", b"second\n");
    fleet.exact(1, 1, 0, 73);
    fleet.exact(2, 997, 17, 0);

    fleet.record(serde_json::json!({"scenario": "native-cli-disconnect-restores-terminal"}));
    let command = fleet.command(&fleet.nodes[0].home);
    let spec = ProcessSpec {
        command: "/bin/sh".to_owned(),
        args: vec![
            "-c".to_owned(),
            "before=$(stty -g); \"$1\" connect \"$2\"; status=$?; after=$(stty -g); [ \"$before\" = \"$after\" ] || exit 125; exit \"$status\"".to_owned(),
            "switchboard-console-proof".to_owned(),
            fleet.binary.to_string_lossy().into_owned(),
            fleet.nodes[1].public.clone(),
        ],
        env: command.get_envs().map(|(key, value)| (
            key.to_string_lossy().into_owned(),
            value.unwrap().to_string_lossy().into_owned(),
        )).collect(),
        working_dir: command.get_current_dir().map(Path::to_path_buf),
        label: None,
    };
    let (mut console, mut input) = spawn_terminal_stream(
        &engine.handle().blocking_work_sender(), spec, TerminalSize { rows: 24, cols: 80 },
    ).unwrap();
    assert!(matches!(complete(console.recv()), Some(ProcessOutput::Started { .. })));
    complete(input.write_all(b"stty -echo; printf '\\nCLI_REMOTE:%s\\n' \"$$\"; exec /bin/sleep 120\n".to_vec())).unwrap();
    let mut transcript = Vec::new();
    let end = Instant::now() + WAIT;
    let remote = loop {
        assert!(Instant::now() < end && transcript.len() < MAX_OUTPUT, "native CLI admission stalled");
        match complete(console.recv()) {
            Some(ProcessOutput::Stdout(bytes)) => transcript.extend(bytes),
            other => panic!("native CLI ended before remote readiness: {other:?}; {}", String::from_utf8_lossy(&transcript)),
        }
        if let Some(pid) = String::from_utf8_lossy(&transcript).lines()
            .find_map(|line| line.strip_prefix("CLI_REMOTE:").and_then(|pid| pid.parse().ok()))
        {
            break RemoteProcess::capture(pid, fleet.nodes[1].process.as_ref().unwrap().child.id());
        }
    };
    complete(input.write_all(vec![0x1d])).unwrap();
    loop {
        match complete(console.recv()) {
            Some(ProcessOutput::Stdout(_)) => {}
            Some(ProcessOutput::Exited { status }) => {
                assert_eq!(status, swactor_process::ExitStatus::Code(0), "CLI disconnect or terminal restoration failed");
                break;
            }
            other => panic!("native CLI teardown failed: {other:?}"),
        }
    }
    remote.gone();
    drop(console);
    drop(input);

    fleet.record(serde_json::json!({"scenario": "eof-is-not-disconnect"}));
    let mut eof = fleet.session(&fleet.nodes[1].public.clone());
    eof.send(b"printf 'before\\n'; cat >/dev/null; printf 'after\\n'; exit 29\n", 4096);
    eof.marker(b"before\n", false);
    eof.eof();
    eof.assert_output(29, b"before\nafter\n", b"");

    fleet.record(serde_json::json!({"scenario": "abrupt-client-death"}));
    let (mut killed, remote) = fleet.held(1, "exec /bin/sleep 120");
    killed.signal(libc::SIGKILL);
    assert_eq!(killed.finish().signal(), Some(libc::SIGKILL));
    remote.gone();
    fleet.ready(1);

    fleet.record(serde_json::json!({"scenario": "blocked-input-independent-cancel"}));
    let (mut blocked, remote) = fleet.held(1, "exec /bin/sleep 120");
    let end = blocked.limit();
    let data = [b'x'; 16384];
    let mut delivered = 0;
    loop {
        match blocked.input.as_mut().unwrap().write(&data) {
            Ok(n) => { delivered += n; assert!(delivered < 32 * 1024 * 1024, "stdin buffering is unbounded"); }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {},
            result => panic!("blocked-input write: {result:?}"),
        }
        assert!(Instant::now() < end);
    }
    fleet.ready(2);
    blocked.signal(libc::SIGTERM);
    assert_eq!(blocked.finish().code(), Some(130));
    remote.gone();
    fleet.ready(1);

    fleet.record(serde_json::json!({"scenario": "blocked-output-independent-cancel"}));
    let (mut blocked, remote) = fleet.held(1, "read answer; exec /usr/bin/yes fleet-output");
    blocked.send(b"go\n", 4096);
    // Observe the CLI's stdout pipe filling without consuming it. Backpressure
    // is real; elapsed time alone is never accepted as proof of blocking.
    let fd = blocked.child.stdout.as_ref().unwrap().as_raw_fd();
    let writer = fs::OpenOptions::new().write(true).custom_flags(libc::O_NONBLOCK)
        .open(format!("/proc/{}/fd/1", blocked.child.id())).unwrap();
    let end = blocked.limit();
    loop {
        let mut available: libc::c_int = 0;
        assert_eq!(unsafe { libc::ioctl(fd, libc::FIONREAD, &mut available) }, 0);
        // Pipe slots can fill with partially used pages: FIONREAD need not equal
        // F_GETPIPE_SZ even when a writer is blocked. Ask the kernel for readiness.
        let mut ready = libc::pollfd { fd: writer.as_raw_fd(), events: libc::POLLOUT, revents: 0 };
        let writable = unsafe { libc::poll(&mut ready, 1, 0) };
        assert!(writable >= 0);
        if available > 0 && writable == 0 { break; }
        assert!(blocked.child.try_wait().unwrap().is_none());
        assert!(Instant::now() < end, "stdout never reached backpressure: {available} queued bytes");
        tick();
    }
    fleet.ready(2);
    blocked.signal(libc::SIGTERM);
    // Do not drain output to make cancellation succeed.
    let end = blocked.limit();
    loop {
        if let Some(status) = blocked.child.try_wait().unwrap() {
            blocked.status = Some(status);
            assert_eq!(status.code(), Some(130));
            break;
        }
        assert!(Instant::now() < end, "blocked output prevented cancellation");
        tick();
    }
    remote.gone();
    fleet.ready(1);

    fleet.record(serde_json::json!({"scenario": "paused-node-not-relay-partition"}));
    let (mut paused_session, remote) = fleet.held(1, "read answer; exit 0");
    fleet.nodes[1].process.as_mut().unwrap().signal(libc::SIGSTOP);
    let paused_pid = fleet.nodes[1].process.as_ref().unwrap().child.id();
    let pause_deadline = Instant::now() + WAIT;
    while !proc_identity(paused_pid).is_some_and(|(_, _, state)| state == 'T') {
        assert!(Instant::now() < pause_deadline, "owned node did not enter stopped state");
        tick();
    }
    fleet.ready(2);
    paused_session.signal(libc::SIGTERM);
    assert_eq!(paused_session.finish().code(), Some(130));
    fleet.nodes[1].process.as_mut().unwrap().signal(libc::SIGCONT);
    remote.gone();
    fleet.ready(1);

    for (index, abrupt) in [(1, false), (1, true), (0, false), (0, true)] {
        fleet.record(serde_json::json!({"scenario": "active-session-node-fault", "node": index, "abrupt": abrupt}));
        // This healthy session stays application-idle beyond the failed peer's
        // receive deadline. Transport keepalives, not shell output, preserve it.
        let healthy = if index == 1 && abrupt {
            Some(fleet.held(2, "read answer; printf '%s\\n' \"$answer\"; exit 37"))
        } else {
            None
        };
        let (mut session, remote) = fleet.held(1, "exec /bin/sleep 120");
        fleet.stop(index, abrupt);
        assert_eq!(session.finish().code(), Some(1), "lost transport must fail, not invent a remote shell exit");
        remote.gone();
        if let Some((mut healthy, healthy_remote)) = healthy {
            healthy.send(b"quiet-survived\n", 4096);
            healthy.eof();
            assert_eq!(healthy.finish().code(), Some(37));
            assert_eq!(healthy.out, b"quiet-survived\n");
            healthy_remote.gone();
        }
        fleet.identity_unchanged(index);
        fleet.start(index);
        fleet.ready(1);
        fleet.ready(2);
    }

    fleet.record(serde_json::json!({"scenario": "persistent-familiar-name-does-not-rebind"}));
    fleet.membership_ready();
    fleet.named_identity("alpha", 1);
    fleet.stop(1, false);
    fleet.stop(2, false);
    fleet.nodes[2].label = "alpha".to_owned();
    fleet.start(2);
    fleet.ready(2);
    let mut substitute = fleet.probe("alpha");
    assert_eq!(substitute.finish().code(), Some(1));
    assert!(substitute.out.is_empty(), "familiar name reached a different key");
    fleet.stop(0, false);
    fleet.start(0);
    fleet.ready(2);
    let mut substitute = fleet.probe("alpha");
    assert_eq!(substitute.finish().code(), Some(1));
    assert!(substitute.out.is_empty(), "restart forgot familiar name binding");
    fleet.start(1);
    fleet.ready(1);
    fleet.named_identity("alpha", 1);

    fleet.record(serde_json::json!({"scenario": "explicit-name-reset-allows-replacement"}));
    fleet.stop(1, false);
    fleet.membership_ready();
    let mut command = fleet.command(&fleet.nodes[0].home);
    command.args(["forget-name", "alpha"]);
    let mut reset = fleet.spawn(command, "forget-name");
    reset.eof();
    reset.assert_output(0, b"", b"");
    fleet.named_identity("alpha", 2);
    fleet.start(1);
    fleet.ready(1);
    fleet.named_identity("alpha", 2);

    fleet.record(serde_json::json!({"scenario": "first-use-duplicate-name"}));
    for index in [1, 2] {
        fleet.stop(index, false);
        fleet.nodes[index].label = "duplicate".to_owned();
        fleet.start(index);
        fleet.ready(index);
    }
    // Public-key readiness bypasses membership: wait for the operator's live
    // membership telemetry before resolving this previously unused name.
    fleet.membership_ready();
    let mut duplicate = fleet.probe("duplicate");
    assert_eq!(duplicate.finish().code(), Some(1));
    assert!(duplicate.out.is_empty());
    assert!(String::from_utf8_lossy(&duplicate.err).contains("multiple nodes named"), "duplicate label must report ambiguity: {}", String::from_utf8_lossy(&duplicate.err));

    let mut random = Random(seed);
    for step in 0..steps {
        let action = random.next() % 6;
        let index = (random.next() % 2 + 1) as usize;
        let chunk = (random.next() % 1024 + 1) as usize;
        let value = random.next() as u8;
        let code = (random.next() % 100) as u8;
        fleet.record(serde_json::json!({"step": step, "action": action, "node": index, "chunk": chunk, "byte": value, "exit": code}));
        match action {
            0 | 1 => fleet.exact(index, chunk, value, code),
            2 => {
                let (mut session, remote) = fleet.held(index, "exec /bin/sleep 120");
                if value & 1 == 0 { session.eof(); }
                session.signal(if value & 2 == 0 { libc::SIGTERM } else { libc::SIGKILL });
                let status = session.finish();
                if value & 2 == 0 { assert_eq!(status.code(), Some(130)); }
                else { assert_eq!(status.signal(), Some(libc::SIGKILL)); }
                remote.gone();
            }
            3 | 4 => {
                fleet.stop(index, action == 4);
                fleet.identity_unchanged(index);
                fleet.start(index);
            }
            5 => {
                fleet.stop(0, value & 1 == 0);
                fleet.identity_unchanged(0);
                fleet.start(0);
            }
            _ => unreachable!(),
        }
        fleet.ready(1);
        fleet.ready(2);
        fleet.alive();
    }
    for index in [2, 1, 0] { fleet.stop(index, false); fleet.identity_unchanged(index); }
    fleet.record(serde_json::json!({"result": "passed", "steps": steps}));
    drop(fleet);
    drop(relay);
    drop(engine);
}
