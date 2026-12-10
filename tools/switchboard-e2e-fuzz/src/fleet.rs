//! Private Linux production-binary fixture and independent OS observations.
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::UnixStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use swactor::runtime::RuntimeParts;
use swactor_engine::{Engine, TokioBackend, TokioConfig};

use crate::case::{
    Expected, Failure, FailureClass, Inputs, Limits, Node as NodeSpec, Recipe, Stream,
};
use crate::evidence::Evidence;

pub(crate) type Result<T, E = Failure> = std::result::Result<T, E>;
pub(crate) fn fail(invariant: &str, role: &str, detail: impl Into<String>) -> Failure {
    Failure::new(FailureClass::Product, invariant, role, detail)
}
pub(crate) fn io_fail(role: &str, error: impl std::fmt::Display) -> Failure {
    Failure::new(FailureClass::Setup, "os-operation", role, error.to_string())
}
pub(crate) fn check(
    ok: bool,
    invariant: &str,
    role: &str,
    detail: impl Into<String>,
) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(fail(invariant, role, detail))
    }
}
fn tick() {
    std::thread::sleep(Duration::from_millis(5));
}
fn nonblocking(fd: &impl AsRawFd) -> Result<()> {
    let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
    if flags < 0
        || unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0
    {
        return Err(io_fail("nonblocking", io::Error::last_os_error()));
    }
    Ok(())
}
pub(crate) fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}
pub(crate) fn pattern(length: usize, offset: u8, reverse: bool) -> Vec<u8> {
    let mut bytes: Vec<_> = (0..length)
        .map(|i| (i as u8).wrapping_add(offset))
        .collect();
    if reverse {
        bytes.reverse();
    }
    bytes
}
pub(crate) fn recipe(recipe: &Recipe) -> Vec<u8> {
    let source = match recipe {
        Recipe::Binary {
            length,
            offset,
            exit,
        } => {
            let escaped = |reverse| {
                pattern(*length, *offset, reverse)
                    .iter()
                    .map(|b| format!("\\{b:03o}"))
                    .collect::<String>()
            };
            format!(
                "printf '{}'\nprintf '{}' >&2\nexit {exit}\n",
                escaped(false),
                escaped(true)
            )
        }
        Recipe::Print {
            text,
            stderr,
            exit,
            newline,
        } => {
            let mut source = format!(
                "printf '%s{}' {}{}",
                if *newline { "\\n" } else { "" },
                quote(text),
                if *stderr { " >&2" } else { "" }
            );
            if let Some(exit) = exit {
                source.push_str(&format!("; exit {exit}"));
            }
            source.push('\n');
            source
        }
        Recipe::Hold { marker } => format!("printf '%s\\n' {}; read answer\n", quote(marker)),
        Recipe::Release { text, exit } => format!("{text}\nexit {exit}\n"),
        Recipe::Quiet { marker, seconds } => {
            format!("printf '%s\\n' {}; /bin/sleep {seconds}\n", quote(marker))
        }
        Recipe::SetState { value } => format!(
            "E2E_STATE={}; export E2E_STATE; cd \"$HOME/tmp\"\n",
            quote(value)
        ),
        Recipe::CheckState { .. } => "printf '%s\\n' \"${E2E_STATE-}\"; pwd\n".to_owned(),
        Recipe::OutputFlood { marker } => format!(
            "printf '%s\\n' {}; exec /usr/bin/yes e2e-output\n",
            quote(marker)
        ),
        Recipe::SideEffect { marker } => format!(
            "printf '%s\\n' {} >> e2e-side-effect; printf '%s\\n' {}\n",
            quote(marker),
            quote(marker)
        ),
    };
    source.into_bytes()
}

pub(crate) struct Process {
    pub child: Child,
    input: Option<Box<dyn Write>>,
    output: Box<dyn Read>,
    error: Box<dyn Read>,
    pub out: Vec<u8>,
    pub err: Vec<u8>,
    pub status: Option<ExitStatus>,
    pub withheld: Option<Stream>,
    label: String,
    pub stdout_fd: i32,
}
impl Process {
    fn spawn(mut command: Command, label: String) -> Result<Self> {
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0);
        let mut child = command.spawn().map_err(|e| io_fail(&label, e))?;
        let input = child
            .stdin
            .take()
            .ok_or_else(|| io_fail(&label, "missing stdin"))?;
        let output = child
            .stdout
            .take()
            .ok_or_else(|| io_fail(&label, "missing stdout"))?;
        let error = child
            .stderr
            .take()
            .ok_or_else(|| io_fail(&label, "missing stderr"))?;
        nonblocking(&input)?;
        nonblocking(&output)?;
        nonblocking(&error)?;
        let stdout_fd = output.as_raw_fd();
        Ok(Self {
            child,
            input: Some(Box::new(input)),
            output: Box::new(output),
            error: Box::new(error),
            out: Vec::new(),
            err: Vec::new(),
            status: None,
            withheld: None,
            label,
            stdout_fd,
        })
    }
    fn poll(&mut self, evidence: &mut Evidence, bound: usize) -> Result<()> {
        for (stream, reader, capture, suffix) in [
            (Stream::Stdout, &mut self.output, &mut self.out, "stdout"),
            (Stream::Stderr, &mut self.error, &mut self.err, "stderr"),
        ] {
            if self.withheld == Some(stream) {
                continue;
            }
            // Round-robin bounded reads prevent a flood starving siblings or stderr.
            let mut buffer = [0; 8192];
            for _ in 0..8 {
                match reader.read(&mut buffer) {
                    Ok(0) => break,
                    Ok(n) => {
                        if capture.len().saturating_add(n) > bound {
                            return Err(Failure::new(
                                FailureClass::Harness,
                                "stream-budget",
                                &self.label,
                                format!("{suffix} exceeds {bound} bytes"),
                            ));
                        }
                        evidence.bytes(&format!("{}-{suffix}.bin", self.label), &buffer[..n])?;
                        capture.extend_from_slice(&buffer[..n]);
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e)
                        if e.kind() == io::ErrorKind::WouldBlock
                            || e.raw_os_error() == Some(libc::EIO) =>
                    {
                        break;
                    }
                    Err(e) => return Err(io_fail(&self.label, e)),
                }
            }
        }
        if self.status.is_none() {
            self.status = self.child.try_wait().map_err(|e| io_fail(&self.label, e))?;
        }
        Ok(())
    }
    pub fn signal(&mut self, signal: i32) -> Result<()> {
        self.status = self.child.try_wait().map_err(|e| io_fail(&self.label, e))?;
        check(
            self.status.is_none(),
            "live-signal-target",
            &self.label,
            "owned child already exited",
        )?;
        if unsafe { libc::kill(self.child.id() as i32, signal) } != 0 {
            return Err(io_fail(&self.label, io::Error::last_os_error()));
        }
        Ok(())
    }
}
impl Drop for Process {
    fn drop(&mut self) {
        if self.status.is_none() {
            self.status = self.child.try_wait().ok().flatten();
        }
        if self.status.is_none() {
            unsafe {
                libc::kill(self.child.id() as i32, libc::SIGCONT);
                libc::kill(-(self.child.id() as i32), libc::SIGKILL);
            }
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

pub(crate) fn proc_identity(pid: u32) -> Option<(u32, String, char)> {
    let text = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let fields: Vec<_> = text.rsplit_once(") ")?.1.split_whitespace().collect();
    Some((
        fields.get(1)?.parse().ok()?,
        fields.get(19)?.to_string(),
        fields.first()?.chars().next()?,
    ))
}

fn proc_ids() -> Result<impl Iterator<Item = u32>> {
    Ok(fs::read_dir("/proc")
        .map_err(|e| io_fail("process-observation", e))?
        .filter_map(std::result::Result::ok)
        .filter_map(|e| e.file_name().to_str()?.parse().ok()))
}

pub(crate) fn pid_namespace(pid: u32) -> io::Result<PathBuf> {
    fs::read_link(format!("/proc/{pid}/ns/pid"))
}

fn namespace_pid(host: u32, namespace: &OsStr) -> Option<u32> {
    let status = fs::read_to_string(format!("/proc/{host}/status")).ok()?;
    let pid = status
        .lines()
        .find_map(|line| line.strip_prefix("NSpid:"))?
        .split_ascii_whitespace()
        .next_back()?
        .parse()
        .ok()?;
    (pid_namespace(host).ok()?.as_os_str() == namespace).then_some(pid)
}

fn child_below(mut pid: u32, ancestor: u32) -> Option<u32> {
    while pid > 1 && pid != ancestor {
        let (parent, _, state) = proc_identity(pid)?;
        if state == 'Z' {
            return None;
        }
        if parent == ancestor {
            return Some(pid);
        }
        pid = parent;
    }
    None
}

fn is_namespace_guard(pid: u32) -> bool {
    fs::read(format!("/proc/{pid}/cmdline"))
        .is_ok_and(|argv| argv.splitn(2, |&b| b == 0).nth(1) == Some(b"__shell_namespace_guard\0"))
}

pub(crate) const REMOTE_ID_COMMAND: &str =
    "printf 'E2E_REMOTE:%s:%s\\n' \"$$\" \"$(/usr/bin/readlink /proc/$$/ns/pid)\"";

pub(crate) struct Remote {
    pub pid: u32,
    started: String,
    pidfd: OwnedFd,
}
impl Remote {
    pub fn find(owns: impl Fn(u32) -> bool) -> Result<Option<Self>> {
        let Some(pid) = proc_ids()?.find(|&pid| owns(pid)) else {
            return Ok(None);
        };
        Self::capture(pid, owns).map(Some)
    }

    pub fn child(&self, pid: u32) -> Result<Self> {
        let namespace = pid_namespace(self.pid).map_err(|e| io_fail("remote-shell", e))?;
        Self::find(|host| {
            proc_identity(host).is_some_and(|(parent, _, state)| parent == self.pid && state != 'Z')
                && namespace_pid(host, namespace.as_os_str()) == Some(pid)
        })?
        .ok_or_else(|| {
            fail(
                "owned-process",
                "remote-shell",
                "child not found in owned PID namespace",
            )
        })
    }

    fn capture(pid: u32, owns: impl Fn(u32) -> bool) -> Result<Self> {
        let (_, started, state) = proc_identity(pid)
            .ok_or_else(|| fail("owned-process", "remote-shell", "PID barrier vanished"))?;
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
        if fd < 0 {
            return Err(io_fail("pidfd", io::Error::last_os_error()));
        }
        let pidfd = unsafe { OwnedFd::from_raw_fd(fd as i32) };
        check(
            state != 'Z'
                && owns(pid)
                && proc_identity(pid).is_some_and(|(_, s, state)| s == started && state != 'Z'),
            "owned-process",
            "remote-shell",
            "process identity changed during pidfd capture",
        )?;
        Ok(Self {
            pid,
            started,
            pidfd,
        })
    }
    pub fn running(&self) -> bool {
        proc_identity(self.pid)
            .is_some_and(|(_, start, state)| start == self.started && state != 'Z')
    }
}
impl Drop for Remote {
    fn drop(&mut self) {
        if self.running() {
            unsafe {
                libc::syscall(
                    libc::SYS_pidfd_send_signal,
                    self.pidfd.as_raw_fd(),
                    libc::SIGCONT,
                    std::ptr::null::<libc::siginfo_t>(),
                    0,
                );
                libc::syscall(
                    libc::SYS_pidfd_send_signal,
                    self.pidfd.as_raw_fd(),
                    libc::SIGKILL,
                    std::ptr::null::<libc::siginfo_t>(),
                    0,
                );
            }
        }
    }
}
pub(crate) struct Node {
    pub name: String,
    pub home: PathBuf,
    pub state: PathBuf,
    pub public: String,
    pub process: Option<u64>,
    pub starts: u32,
    pub paused: bool,
}
pub(crate) struct Session {
    pub process: u64,
    pub node: u32,
    pub remote: Remote,
    pub named: bool,
    pub observed: bool,
    pub done: bool,
    pub cwd_changed: bool,
    pub pressure: bool,
    pub independent: bool,
}
pub(crate) struct Fleet<'a> {
    pub evidence: &'a mut Evidence,
    pub nodes: BTreeMap<u32, Node>,
    pub sessions: BTreeMap<u32, Session>,
    pub processes: BTreeMap<u64, Process>,
    pub limits: Limits,
    pub deadline: Instant,
    pub binary: PathBuf,
    pub root: PathBuf,
    pub relay_url: String,
    pins: BTreeMap<String, String>,
    engine: Engine,
    _relay: iroh_relay::server::Server,
    serial: u64,
    // Lexicographic telemetry producer lifetime and position, sampled before faults.
    cursor: Option<(u64, u64)>,
    required_cursor: Option<(u64, u64)>,
}
impl<'a> Fleet<'a> {
    pub fn supervised(
        inputs: &Inputs,
        specs: &[NodeSpec],
        limits: &Limits,
        evidence: &'a mut Evidence,
        serial: u32,
    ) -> Result<Self> {
        let base = std::env::var_os("SWITCHBOARD_E2E_ROOT")
            .ok_or_else(|| io_fail("supervisor", "private root not provided"))?;
        Self::new(inputs, specs, limits, evidence, Path::new(&base), serial)
    }

    pub fn new(
        inputs: &Inputs,
        specs: &[NodeSpec],
        limits: &Limits,
        evidence: &'a mut Evidence,
        base: &Path,
        serial: u32,
    ) -> Result<Self> {
        if inputs
            .shell
            .as_deref()
            .is_some_and(|shell| shell != "/bin/sh")
        {
            return Err(Failure::new(
                FailureClass::Unsupported,
                "posix-shell",
                "linux",
                "native recipes currently require /bin/sh",
            ));
        }
        let root = base.join("private").join(format!("f{serial}"));
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&root)
            .map_err(|e| io_fail("fixture", e))?;
        let binary = root.join("switchboard");
        fs::copy(&inputs.binary, &binary).map_err(|e| io_fail("binary", e))?;
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700))
            .map_err(|e| io_fail("binary", e))?;
        let engine = Engine::new(
            RuntimeParts::new(Default::default()),
            TokioBackend::new(TokioConfig {
                worker_threads: 2,
                ..Default::default()
            })
            .map_err(|e| io_fail("runtime", e))?,
        )
        .map_err(|e| io_fail("runtime", e))?;
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        engine.task_spawner().spawn(async move {
            let mut relay =
                iroh_relay::server::RelayConfig::new((std::net::Ipv4Addr::LOCALHOST, 0));
            relay.key_cache_capacity = Some(256);
            let mut config = iroh_relay::server::ServerConfig::default();
            config.relay = Some(relay);
            let _ = tx.send(iroh_relay::server::Server::spawn(config).await);
        });
        let relay = rx
            .recv_timeout(Duration::from_secs(limits.operation_seconds))
            .map_err(|e| io_fail("relay", e))?
            .map_err(|e| io_fail("relay", e))?;
        let relay_url = relay
            .http_url()
            .ok_or_else(|| io_fail("relay", "missing local URL"))?
            .to_string();
        let mut fleet = Self {
            evidence,
            nodes: BTreeMap::new(),
            sessions: BTreeMap::new(),
            processes: BTreeMap::new(),
            limits: limits.clone(),
            deadline: Instant::now() + Duration::from_secs(limits.case_seconds),
            binary,
            root,
            relay_url,
            engine,
            _relay: relay,
            serial: 0,
            cursor: None,
            required_cursor: None,
            pins: BTreeMap::new(),
        };
        for spec in specs {
            let home = fleet.root.join(spec.id.to_string());
            fs::create_dir(&home).map_err(|e| io_fail("home", e))?;
            for part in ["data/switchboard", "runtime", "tmp", "config"] {
                fs::DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(home.join(part))
                    .map_err(|e| io_fail("home", e))?;
            }
            fleet.nodes.insert(
                spec.id,
                Node {
                    name: spec.name.clone(),
                    state: home.join("identity"),
                    home,
                    public: String::new(),
                    process: None,
                    starts: 0,
                    paused: false,
                },
            );
            let public = fleet.identity(spec.id)?;
            fleet.nodes.get_mut(&spec.id).unwrap().public = public;
        }
        fleet.bootstrap()?;
        fleet.access()?;
        fleet.evidence.record("fixture", serde_json::json!({"serial":serial,"relay":fleet.relay_url,"nodes":fleet.nodes.iter().map(|(id,n)|serde_json::json!({"node":id,"public":n.public})).collect::<Vec<_>>()}))?;
        Ok(fleet)
    }
    fn bootstrap(&self) -> Result<()> {
        let peers: Vec<_> = self
            .nodes
            .values()
            .map(|node| node.public.clone())
            .collect();
        fs::write(
            self.root.join("bootstrap.json"),
            serde_json::to_vec(&serde_json::json!({
                "version": 2,
                "relay_url": self.relay_url,
                "peers": peers,
            }))
            .map_err(|e| io_fail("bootstrap", e))?,
        )
        .map_err(|e| io_fail("bootstrap", e))
    }
    /// Keep the fixture's original one-admin shape while using per-node ACLs:
    /// node 0 may command every other node; other nodes only exchange the map
    /// and telemetry. Strangers remain unauthorized.
    fn access(&self) -> Result<()> {
        for (id, node) in &self.nodes {
            let mut peers = serde_json::Map::new();
            for (other_id, other) in &self.nodes {
                if other_id == id {
                    continue;
                }
                let caps = if *id == 0 {
                    serde_json::json!(["telemetry"])
                } else if *other_id == 0 {
                    serde_json::json!(["shell", "copy", "telemetry", "machine"])
                } else {
                    serde_json::json!(["telemetry"])
                };
                peers.insert(other.public.clone(), serde_json::json!({"caps": caps}));
            }
            let path = node.state.join("access.json");
            fs::write(
                &path,
                serde_json::to_vec(&serde_json::json!({
                    "version": 1,
                    "node": node.public,
                    "peers": peers,
                    "blocked": [],
                }))
                .map_err(|e| io_fail("access", e))?,
            )
            .map_err(|e| io_fail("access", e))?;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
                .map_err(|e| io_fail("access", e))?;
        }
        Ok(())
    }
    pub fn command(&self, node: u32) -> Command {
        self.command_with(node, Command::new(&self.binary))
    }

    pub(crate) fn command_with(&self, node: u32, mut command: Command) -> Command {
        let home = &self.nodes[&node].home;
        command
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", home)
            .env("XDG_DATA_HOME", home.join("data"))
            .env("XDG_CONFIG_HOME", home.join("config"))
            .env("XDG_RUNTIME_DIR", home.join("runtime"))
            .env("TMPDIR", home.join("tmp"))
            .env("SHELL", "/bin/sh")
            .env("LANG", "C")
            .current_dir(home);
        for key in ["SWITCHBOARD_E2E_ROOT", "SWITCHBOARD_E2E_NONCE"] {
            if let Some(value) = std::env::var_os(key) {
                command.env(key, value);
            }
        }
        command
    }
    pub fn spawn(&mut self, command: Command, role: &str) -> Result<u64> {
        let live = self
            .processes
            .values()
            .filter(|p| p.status.is_none())
            .count();
        if live >= self.limits.max_processes {
            return Err(Failure::new(
                FailureClass::Harness,
                "process-budget",
                "fixture",
                "too many live children",
            ));
        }
        self.serial += 1;
        let id = self.serial;
        let label = format!(
            "{}-{id}-{role}",
            self.root.file_name().unwrap().to_string_lossy()
        );
        let process = Process::spawn(command, label)?;
        self.evidence.record("process", serde_json::json!({"process":id,"role":role,"pid":process.child.id(),"birth":proc_identity(process.child.id()).map(|v|v.1)}))?;
        self.processes.insert(id, process);
        Ok(id)
    }
    pub fn limit(&self) -> Instant {
        self.deadline
            .min(Instant::now() + Duration::from_secs(self.limits.operation_seconds))
    }
    pub fn fixture_task<F>(&self, work: F) -> std::sync::mpsc::Receiver<Result<()>>
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let (done, completion) = std::sync::mpsc::sync_channel(1);
        self.engine.task_spawner().spawn(async move {
            let _ = done.send(work.await);
        });
        completion
    }
    pub fn fixture_join(
        &mut self,
        task: std::sync::mpsc::Receiver<Result<()>>,
        role: &str,
    ) -> Result<()> {
        let end = self.limit();
        loop {
            match task.try_recv() {
                Ok(result) => return result,
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    self.wait(end, "fixture-task", role)?;
                }
                Err(error) => return Err(io_fail(role, error)),
            }
        }
    }
    pub fn pump(&mut self) -> Result<()> {
        for process in self.processes.values_mut() {
            process.poll(self.evidence, self.limits.stream_bytes)?;
        }
        Ok(())
    }
    pub fn wait(&mut self, end: Instant, predicate: &str, role: &str) -> Result<()> {
        self.pump()?;
        if Instant::now() >= end {
            return Err(Failure::new(
                FailureClass::Deadline,
                predicate,
                role,
                "pending predicate exceeded operation/case deadline",
            ));
        }
        tick();
        Ok(())
    }
    pub fn send(&mut self, id: u64, bytes: &[u8], chunk: usize) -> Result<()> {
        let end = self.limit();
        let mut offset = 0;
        while offset < bytes.len() {
            self.pump()?;
            let process = self.processes.get_mut(&id).unwrap();
            let input = process
                .input
                .as_mut()
                .ok_or_else(|| fail("stdin-open", "client", "stdin already closed"))?;
            match input.write(&bytes[offset..bytes.len().min(offset + chunk.max(1))]) {
                Ok(0) => return Err(fail("stdin-progress", "client", "zero write")),
                Ok(n) => offset += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(fail("stdin-delivery", "client", e.to_string())),
            }
            if Instant::now() >= end {
                return Err(Failure::new(
                    FailureClass::Deadline,
                    "stdin-delivery",
                    "client",
                    "input deadline",
                ));
            }
        }
        Ok(())
    }
    pub fn eof(&mut self, id: u64) {
        self.processes.get_mut(&id).unwrap().input.take();
    }
    pub fn finish(&mut self, id: u64) -> Result<ExitStatus> {
        let end = self.limit();
        loop {
            self.pump()?;
            if let Some(status) = self.processes[&id].status {
                // Drain all finite kernel-buffered output after producer exit.
                for _ in 0..128 {
                    let before = (self.processes[&id].out.len(), self.processes[&id].err.len());
                    self.pump()?;
                    if before == (self.processes[&id].out.len(), self.processes[&id].err.len()) {
                        break;
                    }
                }
                return Ok(status);
            }
            self.wait(end, "client-exit", "client")?;
        }
    }
    pub fn marker(&mut self, id: u64, marker: &[u8], stderr: bool) -> Result<()> {
        check(
            !marker.is_empty(),
            "nonempty-barrier",
            "harness",
            "empty marker",
        )?;
        let end = self.limit();
        loop {
            self.pump()?;
            let p = &self.processes[&id];
            let bytes = if stderr { &p.err } else { &p.out };
            if bytes.windows(marker.len()).any(|part| part == marker) {
                return Ok(());
            }
            check(
                p.status.is_none(),
                "execution-barrier",
                "client",
                format!(
                    "exited {:?} before marker {:?}; stderr {}",
                    p.status,
                    String::from_utf8_lossy(marker),
                    String::from_utf8_lossy(&p.err)
                ),
            )?;
            self.wait(end, "execution-barrier", "client")?;
        }
    }
    pub fn expect(&mut self, id: u64, code: i32, out: &Expected, err: &Expected) -> Result<()> {
        let status = self.finish(id)?;
        let p = &self.processes[&id];
        check(
            status.code() == Some(code),
            "exit-status",
            "client",
            format!(
                "expected {code}, got {status}; stderr {}",
                String::from_utf8_lossy(&p.err)
            ),
        )?;
        for (bytes, expected, role) in [(&p.out, out, "stdout"), (&p.err, err, "stderr")] {
            let matched = match expected {
                Expected::Empty => bytes.is_empty(),
                Expected::Bytes(value) => bytes == value,
                Expected::Pattern {
                    length,
                    offset,
                    reverse,
                } => {
                    bytes.len() == *length
                        && bytes.iter().enumerate().all(|(i, b)| {
                            *b == ((if *reverse { length - i - 1 } else { i }) as u8)
                                .wrapping_add(*offset)
                        })
                }
                Expected::Contains(text) => {
                    text.is_empty() || bytes.windows(text.len()).any(|w| w == text.as_bytes())
                }
                Expected::Any => true,
            };
            check(
                matched,
                "exact-stream",
                role,
                format!("{} bytes disagree with {expected:?}", bytes.len()),
            )?;
        }
        Ok(())
    }
    pub fn discard(&mut self, id: u64) {
        self.processes.remove(&id);
    }
    pub fn identity(&mut self, node: u32) -> Result<String> {
        let mut command = self.command(node);
        command
            .arg("identity")
            .arg("--state")
            .arg(&self.nodes[&node].state);
        let id = self.spawn(command, "identity")?;
        self.eof(id);
        self.expect(id, 0, &Expected::Any, &Expected::Empty)?;
        let public = String::from_utf8(self.processes[&id].out.clone())
            .map_err(|e| io_fail("identity", e))?
            .trim()
            .to_owned();
        public
            .parse::<iroh::PublicKey>()
            .map_err(|e| io_fail("identity", e))?;
        self.discard(id);
        Ok(public)
    }
    pub fn start(&mut self, node: u32) -> Result<()> {
        self.start_configured(node, self.command(node), Path::new("/bin/sh"))
    }

    pub(crate) fn start_configured(
        &mut self,
        node: u32,
        mut command: Command,
        shell: &Path,
    ) -> Result<()> {
        check(
            self.nodes[&node].process.is_none(),
            "node-stopped",
            "daemon",
            "start of running node",
        )?;
        self.freshness_barrier()?;
        let n = &self.nodes[&node];
        command
            .arg("--state")
            .arg(&n.state)
            .arg("--name")
            .arg(&n.name)
            .args(["--dashboard-port", "0", "--shell"])
            .arg(shell);
        let id = self.spawn(command, "daemon")?;
        self.nodes.get_mut(&node).unwrap().process = Some(id);
        self.nodes.get_mut(&node).unwrap().starts += 1;
        self.marker(id, b"Dashboard: http://", false)?;
        Ok(())
    }
    pub fn stop(&mut self, node: u32, abrupt: bool) -> Result<()> {
        self.freshness_barrier()?;
        let id = self.nodes[&node]
            .process
            .ok_or_else(|| fail("node-running", "daemon", "stop of absent node"))?;
        if self.nodes[&node].paused {
            self.processes.get_mut(&id).unwrap().signal(libc::SIGCONT)?;
        }
        self.processes.get_mut(&id).unwrap().signal(if abrupt {
            libc::SIGKILL
        } else {
            libc::SIGTERM
        })?;
        let status = self.finish(id)?;
        check(
            if abrupt {
                status.signal() == Some(libc::SIGKILL)
            } else {
                status.code() == Some(0)
            },
            "daemon-shutdown",
            "daemon",
            status.to_string(),
        )?;
        self.nodes.get_mut(&node).unwrap().process = None;
        self.nodes.get_mut(&node).unwrap().paused = false;
        self.discard(id);
        let identity = self.identity(node)?;
        check(
            identity == self.nodes[&node].public,
            "identity-retained",
            "daemon",
            "restart identity changed",
        )
    }
    pub fn pause(&mut self, node: u32, pause: bool) -> Result<()> {
        self.freshness_barrier()?;
        let id = self.nodes[&node]
            .process
            .ok_or_else(|| fail("node-running", "daemon", "pause of absent node"))?;
        self.processes.get_mut(&id).unwrap().signal(if pause {
            libc::SIGSTOP
        } else {
            libc::SIGCONT
        })?;
        let end = self.limit();
        let pid = self.processes[&id].child.id();
        while proc_identity(pid).is_none_or(|(_, _, state)| (state == 'T') != pause) {
            self.wait(end, "node-pause-state", "daemon")?;
        }
        self.nodes.get_mut(&node).unwrap().paused = pause;
        Ok(())
    }
    pub fn alive(&mut self) -> Result<()> {
        self.pump()?;
        for (id, n) in &self.nodes {
            if let Some(p) = n.process {
                check(
                    self.processes[&p].status.is_none(),
                    "daemon-alive",
                    &format!("node-{id}"),
                    String::from_utf8_lossy(&self.processes[&p].err).into_owned(),
                )?;
            }
        }
        Ok(())
    }
    pub(super) fn snapshot(&mut self, view: &str) -> Result<Option<serde_json::Value>> {
        self.pump()?;
        let Some(id) = self.nodes[&0].process else {
            return Ok(None);
        };
        let output = String::from_utf8_lossy(&self.processes[&id].out);
        let Some(address) = output.lines().find_map(|l| {
            l.strip_prefix("Dashboard: http://")?
                .strip_suffix('/')?
                .parse::<SocketAddr>()
                .ok()
        }) else {
            return Ok(None);
        };
        check(
            address.ip().is_loopback(),
            "dashboard-private",
            "fixture",
            address.to_string(),
        )?;
        Ok(dashboard_snapshot(address, view).ok())
    }
    fn latest<'s>(
        &self,
        snapshot: &'s serde_json::Value,
    ) -> Option<(&'s serde_json::Value, (u64, u64))> {
        snapshot["frames"]
            .as_array()?
            .iter()
            .filter(|f| {
                f["decoded_payload"]["node_id"].as_str() == Some(self.nodes[&0].public.as_str())
            })
            .filter_map(|f| Some((f, (f["stream"]["life"].as_u64()?, f["position"].as_u64()?))))
            .max_by_key(|(_, cursor)| *cursor)
    }
    pub fn freshness_barrier(&mut self) -> Result<()> {
        if let Some(snapshot) = self.snapshot("telemetry/live")?
            && let Some((_, cursor)) = self.latest(&snapshot)
        {
            self.cursor = Some(cursor);
        }
        self.required_cursor = self.cursor;
        Ok(())
    }
    pub fn membership(&mut self, node: u32, alive: bool) -> Result<()> {
        let end = self.limit();
        loop {
            self.alive()?;
            if let Some(snapshot) = self.snapshot("telemetry/live")?
                && let Some((frame, cursor)) = self.latest(&snapshot)
            {
                let fresh = self.required_cursor.is_none_or(|old| cursor > old);
                let peers = frame["decoded_payload"]["peers"].as_array();
                let matched = if node == 0 {
                    alive && self.nodes[&0].process.is_some()
                } else {
                    let peer = peers.and_then(|peers| {
                        peers.iter().find(|p| {
                            p["node_id"].as_str() == Some(self.nodes[&node].public.as_str())
                        })
                    });
                    if alive {
                        peer.is_some_and(|p| p["membership"] == "alive" && p["connected"] == true)
                    } else {
                        peer.is_none_or(|p| p["membership"] != "alive" || p["connected"] != true)
                    }
                };
                if fresh && matched {
                    self.cursor = Some(cursor);
                    self.evidence.record("membership", serde_json::json!({"node":node,"alive":alive,"cursor":cursor,"before":self.required_cursor,"frame":frame}))?;
                    return Ok(());
                }
            }
            self.wait(end, "fresh-membership", &format!("node-{node}"))?;
        }
    }
    pub fn hardware(&mut self) -> Result<()> {
        let end = self.limit();
        let mut previous: Option<BTreeMap<(u32, &str), u64>> = None;
        loop {
            self.alive()?;
            if let Some(snapshot) = self.snapshot("fleet")?
                && let Some(live) = snapshot["live"].as_array()
            {
                let mut observed = BTreeMap::new();
                let mut expected = 0;
                for (id, node) in &self.nodes {
                    if node.process.is_none() {
                        continue;
                    }
                    expected += 5;
                    let Some(card) = live
                        .iter()
                        .find(|card| card["stream"]["node"].as_str() == Some(node.public.as_str()))
                    else {
                        continue;
                    };
                    let cpu = &card["cpu"];
                    let memory = &card["memory"];
                    let filesystem = &card["storage"]["filesystems"][0];
                    let valid = cpu["host"]["total_percent"]
                        .as_f64()
                        .is_some_and(|value| (0.0..=100.0).contains(&value))
                        && cpu["cores"]
                            .as_array()
                            .is_some_and(|cores| !cores.is_empty())
                        && memory["total_bytes"]
                            .as_u64()
                            .is_some_and(|bytes| bytes > 0)
                        && filesystem["total_bytes"]
                            .as_u64()
                            .is_some_and(|bytes| bytes > 0)
                        && card["net"]["interfaces"]
                            .as_array()
                            .is_some_and(|interfaces| {
                                interfaces.iter().any(|nic| nic["rx_bps"].is_number())
                            })
                        && card["roster"]
                            .as_array()
                            .is_some_and(|actors| !actors.is_empty());
                    if !valid {
                        continue;
                    }
                    // GPU-less machines still publish an explicit probe result.
                    for channel in ["cpu", "gpu", "memory", "net", "storage"] {
                        if let Some(seq) = card[channel]["seq"].as_u64() {
                            observed.insert((*id, channel), seq);
                        }
                    }
                }
                if expected > 0 && observed.len() == expected {
                    if previous.as_ref().is_some_and(|before| {
                        observed
                            .iter()
                            .all(|(key, seq)| before.get(key).is_some_and(|old| seq > old))
                    }) {
                        self.evidence.record("fleet-hardware", &snapshot)?;
                        return Ok(());
                    }
                    previous.get_or_insert(observed);
                }
            }
            self.wait(end, "live-local-and-remote-hardware", "operator")?;
        }
    }
    pub fn connect(&mut self, target: &str) -> Result<u64> {
        let mut command = self.command(0);
        command.args(["connect", target]);
        self.spawn(command, "client")
    }
    pub fn probe(&mut self, target: &str, code: i32) -> Result<()> {
        let id = self.connect(target)?;
        self.send(id, b"printf 'fleet-ready\\n'\n", 4096)?;
        self.eof(id);
        self.expect(
            id,
            code,
            &if code == 0 {
                Expected::Bytes(b"fleet-ready\n".to_vec())
            } else {
                Expected::Empty
            },
            &if code == 0 {
                Expected::Empty
            } else {
                Expected::Any
            },
        )?;
        self.discard(id);
        Ok(())
    }
    pub fn ready(&mut self, node: u32) -> Result<()> {
        self.membership(node, true)?;
        self.probe(&self.nodes[&node].public.clone(), 0)
    }
    pub fn remote_barrier(&mut self, process: u64, node: u32) -> Result<Remote> {
        self.send(
            process,
            format!("{REMOTE_ID_COMMAND} >&2\n").as_bytes(),
            4096,
        )?;
        let remote = self.observe_remote(process, node, true)?;
        // The harness barrier is saved raw but excluded from user recipe expectations.
        self.processes.get_mut(&process).unwrap().err.clear();
        Ok(remote)
    }

    pub(crate) fn observe_remote(
        &mut self,
        process: u64,
        node: u32,
        stderr: bool,
    ) -> Result<Remote> {
        self.marker(process, b"E2E_REMOTE:", stderr)?;
        let end = self.limit();
        let (pid, namespace) = loop {
            let p = &self.processes[&process];
            let stream = if stderr { &p.err } else { &p.out };
            if let Some((pid, namespace)) = String::from_utf8_lossy(stream)
                .split_inclusive('\n')
                .find_map(|line| {
                    let line = line.strip_suffix('\n')?.trim_end_matches('\r');
                    let (_, identity) = line.split_once("E2E_REMOTE:")?;
                    let (pid, namespace) = identity.split_once(':')?;
                    Some((pid.parse::<u32>().ok()?, namespace.to_owned()))
                })
            {
                break (pid, namespace);
            }
            self.wait(end, "remote-pid", "remote-shell")?;
        };
        let daemon = self.nodes[&node]
            .process
            .ok_or_else(|| fail("node-running", "daemon", "remote has no daemon"))?;
        let daemon = self.processes[&daemon].child.id();
        let remote = Remote::find(|host| {
            child_below(host, daemon).is_some()
                && namespace_pid(host, OsStr::new(&namespace)) == Some(pid)
        })?
        .ok_or_else(|| {
            fail(
                "owned-process",
                "remote-shell",
                format!("PID {pid} in {namespace} is not a descendant of daemon {daemon}"),
            )
        })?;
        self.evidence.record(
            "remote-process",
            serde_json::json!({"pid":remote.pid,"namespace_pid":pid,"birth":remote.started,"node":node,"process":process}),
        )?;
        Ok(remote)
    }
    pub fn open(&mut self, session: u32, node: u32, target: &str, named: bool) -> Result<()> {
        let process = self.connect(target)?;
        let remote = match self.remote_barrier(process, node) {
            Ok(remote) => remote,
            Err(error) => {
                // A rejected/timed-out opening is an owned client, not a session.
                if let Some(client) = self.processes.get_mut(&process)
                    && client.status.is_none()
                {
                    let _ = client.signal(libc::SIGKILL);
                }
                let _ = self.finish(process);
                self.discard(process);
                return Err(error);
            }
        };
        if named {
            self.pins
                .entry(target.to_owned())
                .or_insert_with(|| self.nodes[&node].public.clone());
        }
        self.sessions.insert(
            session,
            Session {
                process,
                node,
                remote,
                named,
                observed: false,
                done: false,
                cwd_changed: false,
                pressure: false,
                independent: false,
            },
        );
        Ok(())
    }
    pub fn gone(&mut self, remote: &Remote) -> Result<()> {
        let end = self.limit();
        while remote.running() {
            self.wait(end, "remote-terminated", "remote-shell")?;
        }
        Ok(())
    }
    pub fn session_gone(&mut self, session: u32) -> Result<()> {
        let end = self.limit();
        while self.sessions[&session].remote.running() {
            self.wait(end, "remote-terminated", "remote-shell")?;
        }
        self.sessions.get_mut(&session).unwrap().done = true;
        Ok(())
    }
    pub fn cancel(&mut self, session: u32, abrupt: bool) -> Result<()> {
        let id = self.sessions[&session].process;
        self.processes.get_mut(&id).unwrap().signal(if abrupt {
            libc::SIGKILL
        } else {
            libc::SIGTERM
        })?;
        let status = self.finish(id)?;
        check(
            if abrupt {
                status.signal() == Some(libc::SIGKILL)
            } else {
                status.code() == Some(130)
            },
            "client-cancel",
            "client",
            status.to_string(),
        )?;
        self.evidence.record("cancelled",serde_json::json!({"session":session,"withheld":self.processes[&id].withheld,"abrupt":abrupt}))?;
        // Only after observing exit may we consume the intentionally withheld pipe.
        self.processes.get_mut(&id).unwrap().withheld = None;
        self.finish(id)?;
        Ok(())
    }
    pub fn backpressure(&mut self, session: u32, direction: Stream) -> Result<()> {
        let id = self.sessions[&session].process;
        let end = self.limit();
        if direction == Stream::Stdin {
            let data = [b'x'; 16384];
            let mut delivered = 0;
            loop {
                self.pump()?;
                match self
                    .processes
                    .get_mut(&id)
                    .unwrap()
                    .input
                    .as_mut()
                    .unwrap()
                    .write(&data)
                {
                    Ok(n) if n > 0 => {
                        delivered += n;
                        check(
                            delivered < 32 * 1024 * 1024,
                            "bounded-input",
                            "client",
                            "stdin accepted 32MiB without blocking",
                        )?;
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    other => {
                        return Err(fail("input-backpressure", "client", format!("{other:?}")));
                    }
                }
                self.wait(end, "input-backpressure", "client")?;
            }
            self.evidence.record(
                "pipe-full",
                serde_json::json!({"session":session,"stream":"stdin","delivered":delivered}),
            )?;
        } else {
            check(
                direction == Stream::Stdout,
                "supported-output-stream",
                "harness",
                "stderr withholding not implemented by output recipe",
            )?;
            self.processes.get_mut(&id).unwrap().withheld = Some(direction);
            let p = &self.processes[&id];
            let fd = p.stdout_fd;
            let writer = fs::OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(format!("/proc/{}/fd/1", p.child.id()))
                .map_err(|e| io_fail("pipe-observer", e))?;
            loop {
                let mut available: libc::c_int = 0;
                if unsafe { libc::ioctl(fd, libc::FIONREAD, &mut available) } < 0 {
                    return Err(io_fail("pipe-observer", io::Error::last_os_error()));
                }
                let mut ready = libc::pollfd {
                    fd: writer.as_raw_fd(),
                    events: libc::POLLOUT,
                    revents: 0,
                };
                let writable = unsafe { libc::poll(&mut ready, 1, 0) };
                if writable < 0 {
                    return Err(io_fail("pipe-observer", io::Error::last_os_error()));
                }
                if available > 0 && writable == 0 {
                    self.evidence.record(
                        "pipe-full",
                        serde_json::json!({"session":session,"stream":"stdout","queued":available}),
                    )?;
                    break;
                }
                check(
                    self.processes[&id].status.is_none(),
                    "output-backpressure",
                    "client",
                    "client exited before pipe filled",
                )?;
                self.wait(end, "output-backpressure", "client")?;
            }
        }
        Ok(())
    }
    pub fn forget(&mut self, name: &str) -> Result<()> {
        let mut command = self.command(0);
        command.args(["forget-name", name]);
        let id = self.spawn(command, "forget")?;
        self.eof(id);
        self.expect(id, 0, &Expected::Empty, &Expected::Empty)?;
        self.discard(id);
        self.pins.remove(name);
        Ok(())
    }
    pub fn named_identity(&mut self, name: &str, node: u32) -> Result<()> {
        let id = self.connect(name)?;
        self.send(id, b"printf '%s\\n' \"$PWD\"\n", 4096)?;
        self.eof(id);
        self.expect(
            id,
            0,
            &Expected::Bytes(format!("{}\n", self.nodes[&node].home.display()).into_bytes()),
            &Expected::Empty,
        )?;
        self.pins
            .entry(name.to_owned())
            .or_insert_with(|| self.nodes[&node].public.clone());
        self.discard(id);
        Ok(())
    }
    pub fn replace(&mut self, node: u32) -> Result<()> {
        check(
            node != 0 && self.nodes[&node].process.is_none(),
            "replacement-stopped-member",
            "harness",
            "replacement requires stopped non-operator",
        )?;
        fs::remove_dir_all(&self.nodes[&node].state).map_err(|e| io_fail("identity", e))?;
        let public = self.identity(node)?;
        self.nodes.get_mut(&node).unwrap().public = public;
        self.bootstrap()?;
        self.access()?;
        Ok(())
    }
    pub fn boundary(&mut self, retained: &BTreeSet<u32>, baseline: &BTreeSet<u32>) -> Result<()> {
        self.alive()?;
        let actual: BTreeSet<_> = self
            .nodes
            .iter()
            .filter(|(_, n)| n.process.is_some() && !n.paused)
            .map(|(id, _)| *id)
            .collect();
        check(
            actual == *baseline,
            "baseline-nodes",
            "restoration",
            format!("expected {baseline:?}, observed {actual:?}"),
        )?;
        for (id, s) in &self.sessions {
            if retained.contains(id) {
                check(
                    !s.done && s.remote.running() && self.processes[&s.process].status.is_none(),
                    "retained-session",
                    "restoration",
                    format!("session {id} lost"),
                )?;
            } else {
                check(
                    s.done && !s.remote.running() && self.processes[&s.process].status.is_some(),
                    "session-restoration",
                    "restoration",
                    format!("undeclared session {id} still live"),
                )?;
            }
        }
        for id in retained {
            check(
                self.sessions.contains_key(id),
                "retained-session",
                "restoration",
                format!("session {id} missing"),
            )?;
        }
        let daemon_pids: BTreeSet<_> = self
            .nodes
            .values()
            .filter_map(|n| n.process)
            .map(|id| self.processes[&id].child.id())
            .collect();
        // Each retained shell must own a distinct host-side launcher lineage.
        // The daemon also holds one independent watchdog per such launcher.
        let mut launchers = BTreeSet::new();
        let mut guards = BTreeMap::<u32, usize>::new();
        for id in retained {
            let session = &self.sessions[id];
            let daemon = self.processes[&self.nodes[&session.node].process.unwrap()]
                .child
                .id();
            let launcher = child_below(session.remote.pid, daemon).ok_or_else(|| {
                fail(
                    "retained-session",
                    "restoration",
                    format!("session {id} lost its launcher"),
                )
            })?;
            check(
                launchers.insert(launcher),
                "distinct-launchers",
                "restoration",
                format!("session {id} shares launcher {launcher}"),
            )?;
            *guards.entry(daemon).or_default() += 1;
        }
        let end = self.limit();
        loop {
            let mut observed_launchers = BTreeSet::new();
            let mut observed_guards = BTreeMap::<u32, usize>::new();
            for pid in proc_ids()? {
                if let Some((parent, _, state)) = proc_identity(pid)
                    && daemon_pids.contains(&parent)
                    && state != 'Z'
                {
                    if is_namespace_guard(pid) {
                        *observed_guards.entry(parent).or_default() += 1;
                    } else {
                        observed_launchers.insert(pid);
                    }
                }
            }
            if observed_launchers == launchers && observed_guards == guards {
                break;
            }
            self.wait(end, "undeclared-remote-process", "restoration")?;
        }
        for id in self.nodes.keys().copied().collect::<Vec<_>>() {
            let public = self.identity(id)?;
            check(
                public == self.nodes[&id].public,
                "identity-retained",
                "restoration",
                format!("node {id} changed identity"),
            )?;
        }
        let names = self.nodes[&0].state.join("names.json");
        match fs::read(&names) {
            Ok(bytes) => {
                let document: serde_json::Value =
                    serde_json::from_slice(&bytes).map_err(|e| io_fail("name-state", e))?;
                let saved = document["names"].as_object().ok_or_else(|| {
                    fail("name-persistence", "restoration", "missing names object")
                })?;
                check(
                    saved.len() == self.pins.len()
                        && self.pins.iter().all(|(name, key)| {
                            saved.get(name).and_then(serde_json::Value::as_str)
                                == Some(key.as_str())
                        }),
                    "name-persistence",
                    "restoration",
                    "persistent aliases differ from observed bindings",
                )?;
                self.evidence.record("persistent-names", &document)?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound && self.pins.is_empty() => {}
            Err(e) => return Err(io_fail("name-state", e)),
        }
        let finished: Vec<_> = self
            .sessions
            .keys()
            .filter(|id| !retained.contains(id))
            .copied()
            .collect();
        for id in finished {
            let session = self.sessions.remove(&id).unwrap();
            self.discard(session.process);
        }
        self.evidence.record(
            "restoration",
            serde_json::json!({"nodes":actual,"retained_sessions":retained}),
        )
    }
    pub fn shutdown(&mut self) -> Result<()> {
        let sessions: Vec<_> = self.sessions.keys().copied().collect();
        for id in sessions {
            if self.processes[&self.sessions[&id].process].status.is_none() {
                self.cancel(id, false)?;
            }
            self.session_gone(id)?;
        }
        let nodes: Vec<_> = self.nodes.keys().rev().copied().collect();
        for id in nodes {
            if self.nodes[&id].process.is_some() {
                self.stop(id, false)?;
            }
        }
        self.boundary(&BTreeSet::new(), &BTreeSet::new())?;
        fs::remove_dir_all(&self.root).map_err(|e| io_fail("private-cleanup", e))
    }
}
fn dashboard_snapshot(address: SocketAddr, view: &str) -> io::Result<serde_json::Value> {
    let mut socket = TcpStream::connect_timeout(&address, Duration::from_millis(500))?;
    socket.set_read_timeout(Some(Duration::from_millis(500)))?;
    socket.set_write_timeout(Some(Duration::from_millis(500)))?;
    write!(
        socket,
        "GET /api/view/{view} HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )?;
    let mut response = Vec::new();
    socket.take(2 * 1024 * 1024).read_to_end(&mut response)?;
    let split = response
        .windows(4)
        .position(|p| p == b"\r\n\r\n")
        .ok_or_else(|| io::Error::other("missing HTTP header"))?;
    if !response.starts_with(b"HTTP/1.1 200") && !response.starts_with(b"HTTP/1.0 200") {
        return Err(io::Error::other("dashboard HTTP status"));
    }
    serde_json::from_slice(&response[split + 4..]).map_err(io::Error::other)
}

impl Fleet<'_> {
    /// A real PTY, independently allocated by libc rather than the process adapter under test.
    pub fn console(&mut self, target: &str) -> Result<(u64, File, libc::termios)> {
        let mut master = -1;
        let mut slave = -1;
        let size = libc::winsize {
            ws_row: 24,
            ws_col: 80,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        if unsafe {
            libc::openpty(
                &mut master,
                &mut slave,
                std::ptr::null_mut(),
                std::ptr::null(),
                &size,
            )
        } < 0
        {
            return Err(io_fail("pty", io::Error::last_os_error()));
        }
        let master = unsafe { File::from_raw_fd(master) };
        let slave = unsafe { File::from_raw_fd(slave) };
        nonblocking(&master)?;
        let mut before = std::mem::MaybeUninit::<libc::termios>::uninit();
        if unsafe { libc::tcgetattr(slave.as_raw_fd(), before.as_mut_ptr()) } < 0 {
            return Err(io_fail("termios", io::Error::last_os_error()));
        }
        let before = unsafe { before.assume_init() };
        let env = self.command(0);
        let mut command = Command::new("/bin/sh");
        command.env_clear().envs(env.get_envs().filter_map(|(key,value)|value.map(|v|(key,v))))
            .current_dir(&self.nodes[&0].home)
            .args(["-c","before=$(stty -g); \"$1\" connect \"$2\"; status=$?; after=$(stty -g); [ \"$before\" = \"$after\" ] || exit 125; exit \"$status\"","e2e-console"])
            .arg(&self.binary).arg(target)
            .stdin(slave.try_clone().map_err(|e|io_fail("pty",e))?)
            .stdout(slave.try_clone().map_err(|e|io_fail("pty",e))?)
            .stderr(slave.try_clone().map_err(|e|io_fail("pty",e))?);
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY, 0) < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = command.spawn().map_err(|e| io_fail("console", e))?;
        self.serial += 1;
        let id = self.serial;
        let label = format!(
            "{}-{id}-terminal",
            self.root.file_name().unwrap().to_string_lossy()
        );
        let stdout_fd = master.as_raw_fd();
        let input = master.try_clone().map_err(|e| io_fail("pty", e))?;
        self.evidence.record("process",serde_json::json!({"process":id,"role":"console","pid":child.id(),"birth":proc_identity(child.id()).map(|v|v.1)}))?;
        self.processes.insert(
            id,
            Process {
                child,
                input: Some(Box::new(input)),
                output: Box::new(master),
                error: Box::new(io::empty()),
                out: Vec::new(),
                err: Vec::new(),
                status: None,
                withheld: None,
                label,
                stdout_fd,
            },
        );
        Ok((id, slave, before))
    }
    pub fn resize(&mut self, id: u64, rows: u16, cols: u16) -> Result<()> {
        let size = libc::winsize {
            ws_row: rows,
            ws_col: cols,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        if unsafe { libc::ioctl(self.processes[&id].stdout_fd, libc::TIOCSWINSZ, &size) } < 0 {
            return Err(io_fail("resize", io::Error::last_os_error()));
        }
        Ok(())
    }
    pub fn terminal_restored(
        &mut self,
        id: u64,
        slave: &File,
        before: &libc::termios,
        code: i32,
    ) -> Result<()> {
        let status = self.finish(id)?;
        check(
            status.code() == Some(code),
            "terminal-exit",
            "console",
            status.to_string(),
        )?;
        let mut after = std::mem::MaybeUninit::<libc::termios>::uninit();
        if unsafe { libc::tcgetattr(slave.as_raw_fd(), after.as_mut_ptr()) } < 0 {
            return Err(io_fail("termios", io::Error::last_os_error()));
        }
        let after = unsafe { after.assume_init() };
        check(
            before.c_iflag == after.c_iflag
                && before.c_oflag == after.c_oflag
                && before.c_cflag == after.c_cflag
                && before.c_lflag == after.c_lflag
                && before.c_cc == after.c_cc,
            "terminal-restoration",
            "console",
            "local termios changed",
        )?;
        self.evidence.record("terminal-restored",serde_json::json!({"process":id,"exit":code,"input_flags":after.c_iflag,"local_flags":after.c_lflag}))?;
        self.discard(id);
        Ok(())
    }
    pub fn invalid_ipc(&mut self) -> Result<()> {
        let socket = self.nodes[&0]
            .home
            .join("data/switchboard/control")
            .join(format!("terminal-{}.sock", &self.nodes[&0].public[..16]));
        let mut attacks = invalid_frames();
        // Valid Open, then a second Open: invalid input state after real admission.
        let open = wire_frame(0, self.nodes[&1].public.as_bytes());
        let mut repeated = open.clone();
        repeated.extend_from_slice(&open);
        attacks.push(repeated);
        for (index, attack) in attacks.into_iter().enumerate() {
            let mut stream = UnixStream::connect(&socket).map_err(|e| io_fail("ipc-ingress", e))?;
            stream
                .set_nonblocking(true)
                .map_err(|e| io_fail("ipc-ingress", e))?;
            let end = self.limit();
            let mut offset = 0;
            while offset < attack.len() {
                match stream.write(&attack[offset..offset + 1]) {
                    Ok(1) => offset += 1,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
                        ) =>
                    {
                        break;
                    }
                    other => return Err(io_fail("ipc-ingress", format!("{other:?}"))),
                }
                self.wait(end, "fragmented-ipc-write", "ipc-ingress")?;
            }
            stream
                .shutdown(std::net::Shutdown::Write)
                .map_err(|e| io_fail("ipc-ingress", e))?;
            let mut response = Vec::new();
            let mut buffer = [0; 4096];
            loop {
                match stream.read(&mut buffer) {
                    Ok(0) => break,
                    Ok(n) => {
                        response.extend_from_slice(&buffer[..n]);
                        check(
                            response.len() <= 32768,
                            "bounded-invalid-response",
                            "ipc-ingress",
                            "response exceeded bound",
                        )?;
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) if e.kind() == io::ErrorKind::ConnectionReset => break,
                    Err(e) => return Err(io_fail("ipc-ingress", e)),
                }
                self.wait(end, "invalid-ipc-rejected", "ipc-ingress")?;
            }
            check(
                rejected_frames(&response),
                "invalid-ipc-rejection",
                "ipc-ingress",
                format!("response {response:?}"),
            )?;
            self.evidence
                .bytes(&format!("invalid-ipc-{index}.bin"), &response)?;
            self.alive()?;
        }
        self.ready(1)
    }
    pub fn network_attempt(
        &mut self,
        key: iroh::SecretKey,
        attack: Vec<u8>,
        unauthorized: bool,
    ) -> Result<()> {
        let target = self.nodes[&1]
            .public
            .parse::<iroh::PublicKey>()
            .map_err(|e| io_fail("network-target", e))?;
        let relay = self
            .relay_url
            .parse::<iroh::RelayUrl>()
            .map_err(|e| io_fail("relay-url", e))?;
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        self.engine.task_spawner().spawn(async move {
            let result = network_exchange(key, target, relay, attack, unauthorized).await;
            let _ = tx.send(result);
        });
        let end = self.limit();
        let response = loop {
            match rx.try_recv() {
                Ok(result) => break result?,
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    self.wait(end, "network-ingress-result", "network-ingress")?
                }
                Err(e) => return Err(io_fail("network-ingress", e)),
            }
        };
        self.evidence.bytes("network-ingress.bin", &response)?;
        self.evidence.record(
            "network-rejected",
            serde_json::json!({"unauthorized":unauthorized,"bytes":response.len()}),
        )?;
        Ok(())
    }
    pub fn secret(&self, node: u32) -> Result<iroh::SecretKey> {
        let bytes = fs::read(self.nodes[&node].state.join("identity.key"))
            .map_err(|e| io_fail("identity", e))?;
        let bytes: [u8; 32] = bytes
            .try_into()
            .map_err(|_| io_fail("identity", "wrong secret length"))?;
        Ok(iroh::SecretKey::from_bytes(&bytes))
    }
}
pub(crate) fn wire_frame(tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut result = Vec::with_capacity(payload.len() + 5);
    result.push(tag);
    result.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    result.extend_from_slice(payload);
    result
}
pub(crate) fn invalid_frames() -> Vec<Vec<u8>> {
    vec![
        vec![255, 0, 0, 0, 0],
        vec![0, 0, 1, 0, 1],
        vec![0, 0, 0, 0, 4, b'x'],
        wire_frame(4, b"printf unintended > e2e-invalid\n"),
        wire_frame(12, &[0, 0, 0, 0]),
        wire_frame(0, &[0xff]),
    ]
}
async fn network_exchange(
    key: iroh::SecretKey,
    target: iroh::PublicKey,
    relay: iroh::RelayUrl,
    attack: Vec<u8>,
    unauthorized: bool,
) -> Result<Vec<u8>> {
    use tokio::io::AsyncReadExt;
    let endpoint = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(key)
        .relay_mode(iroh::RelayMode::Custom(relay.clone().into()))
        .alpns(vec![b"swactor/shell/1".to_vec()])
        .bind()
        .await
        .map_err(|e| io_fail("network-endpoint", e))?;
    let result = tokio::time::timeout(Duration::from_secs(20), async {
        let connection = endpoint
            .connect(
                iroh::EndpointAddr::new(target).with_relay_url(relay),
                b"swactor/shell/1",
            )
            .await
            .map_err(|e| io_fail("network-dial", e))?;
        let opened = connection.open_bi().await;
        if unauthorized {
            if let Ok((mut send, mut recv)) = opened {
                let _ = send.write_all(&attack).await;
                let _ = send.finish();
                let mut buffer = [0; 1];
                let read = recv.read(&mut buffer).await;
                check(
                    !matches!(read,Ok(Some(n)) if n>0),
                    "operator-authority",
                    "network-peer",
                    "untrusted peer received application response",
                )?;
            }
            let reason = connection.closed().await.to_string();
            check(
                reason.contains("unauthorized")
                    || reason.contains("admission denied")
                    || reason.contains("authorization revoked"),
                "operator-authority",
                "network-peer",
                reason.clone(),
            )?;
            return Ok(reason.into_bytes());
        }
        let (mut send, mut recv) = opened.map_err(|e| io_fail("network-open", e))?;
        // Deliberately fragmented header and payload, no production codec linkage.
        for byte in attack {
            send.write_all(&[byte])
                .await
                .map_err(|e| io_fail("network-write", e))?;
        }
        send.finish().map_err(|e| io_fail("network-eof", e))?;
        let mut response = Vec::new();
        AsyncReadExt::take(&mut recv, 32769)
            .read_to_end(&mut response)
            .await
            .map_err(|e| io_fail("network-read", e))?;
        check(
            response.len() <= 32768 && rejected_frames(&response),
            "invalid-network-rejection",
            "network-ingress",
            format!("response {response:?}"),
        )?;
        Ok(response)
    })
    .await
    .map_err(|_| {
        Failure::new(
            FailureClass::Deadline,
            "network-ingress-rejection",
            "network-peer",
            "20 second deadline",
        )
    })?;
    endpoint.close().await;
    result
}

fn rejected_frames(mut response: &[u8]) -> bool {
    while response.len() >= 5 {
        let tag = response[0];
        let length =
            u32::from_be_bytes([response[1], response[2], response[3], response[4]]) as usize;
        if length > 16384 || response.len() < 5 + length {
            return false;
        }
        if tag == 8 {
            return length > 0;
        }
        if tag != 3 && tag != 10 {
            return false;
        }
        response = &response[5 + length..];
    }
    false
}

impl Fleet<'_> {
    pub fn reject_input(&mut self, id: u64) -> Result<()> {
        let source = b"printf 'WRONG_ROUTE\\n'; printf x >> e2e-misroute\n";
        let end = self.limit();
        let mut offset = 0;
        while offset < source.len() {
            match self
                .processes
                .get_mut(&id)
                .unwrap()
                .input
                .as_mut()
                .unwrap()
                .write(&source[offset..])
            {
                Ok(0) => return Err(fail("rejection-probe-input", "client", "zero write")),
                Ok(n) => offset += n,
                Err(e) if e.kind() == io::ErrorKind::BrokenPipe => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.wait(end, "rejection-probe-input", "client")?
                }
                Err(e) => return Err(io_fail("rejection-probe-input", e)),
            }
        }
        self.evidence.record(
            "rejection-command",
            serde_json::json!({"process":id,"accepted_bytes":offset}),
        )?;
        self.eof(id);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejection_requires_an_error_not_merely_admission_or_exit() {
        assert!(!rejected_frames(&wire_frame(3, b"")));
        assert!(!rejected_frames(&wire_frame(7, &1i32.to_be_bytes())));
        let mut response = wire_frame(3, b"");
        response.extend(wire_frame(8, b"invalid request"));
        assert!(rejected_frames(&response));
        response.pop();
        assert!(!rejected_frames(&response));
        let mut executed = wire_frame(5, b"executed");
        executed.extend(wire_frame(8, b"late failure"));
        assert!(!rejected_frames(&executed));
    }

    #[test]
    fn every_binary_byte_and_reverse_boundary_are_preserved() {
        let bytes = pattern(16_385, 247, false);
        assert_eq!(bytes.len(), 16_385);
        assert_eq!(bytes[9], 0);
        assert_eq!(bytes[16_384], 247);
        assert!(pattern(16_385, 247, true).iter().eq(bytes.iter().rev()));
    }

    #[test]
    fn shell_literals_cannot_escape_single_quotes() {
        assert_eq!(quote("a'$(touch x)"), "'a'\\''$(touch x)'");
        let script = recipe(&Recipe::Print {
            text: "'; exit 77; #".to_owned(),
            stderr: false,
            exit: Some(3),
            newline: true,
        });
        assert_eq!(
            String::from_utf8(script).unwrap(),
            "printf '%s\\n' ''\\''; exit 77; #'; exit 3\n"
        );
    }
}
