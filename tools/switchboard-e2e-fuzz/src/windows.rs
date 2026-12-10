//! Native Windows proof: private named-pipe IPC, real console records and the
//! application's remote ConPTY. No Wine or redirected-pipe terminal substitute.
use crate::case::{Failure, FailureClass, Inputs, Plan};
use crate::evidence::Evidence;

#[cfg(not(windows))]
pub fn execute(_plan: &Plan, _inputs: &Inputs, _evidence: &mut Evidence) -> Result<(), Failure> {
    Err(Failure::new(
        FailureClass::Unsupported,
        "native-windows-host",
        "windows",
        "a native Windows host is required; cross-building is not console proof",
    ))
}
#[cfg(windows)]
pub fn execute(plan: &Plan, inputs: &Inputs, evidence: &mut Evidence) -> Result<(), Failure> {
    native::execute(plan, inputs, evidence)
}

#[cfg(windows)]
mod native {
    use super::*;
    use crate::case::{Action, Case, Coverage, Scenario, Selector, Stream};
    use crate::platform::{Relay, matches, powershell};
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};
    use std::collections::{BTreeMap, BTreeSet};
    use std::fs::{self, File, OpenOptions};
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, SocketAddr, TcpStream};
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use std::os::windows::process::{CommandExt, ProcThreadAttributeList};
    use std::path::{Path, PathBuf};
    use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
    use std::ptr;
    use std::sync::mpsc::{self, Receiver};
    use std::time::{Duration, Instant};
    use windows_sys::Win32::Foundation::{FILETIME, HANDLE, WAIT_OBJECT_0};
    use windows_sys::Win32::System::Console::*;
    use windows_sys::Win32::System::JobObjects::*;
    use windows_sys::Win32::System::Threading::{
        CREATE_NEW_CONSOLE, GetProcessTimes, OpenProcess, PROC_THREAD_ATTRIBUTE_JOB_LIST,
        PROCESS_QUERY_LIMITED_INFORMATION, WaitForSingleObject,
    };

    #[link(name = "ntdll")]
    unsafe extern "system" {
        fn NtSuspendProcess(process: HANDLE) -> i32;
        fn NtResumeProcess(process: HANDLE) -> i32;
    }
    fn fail(class: FailureClass, invariant: &str, detail: impl ToString) -> Failure {
        Failure::new(class, invariant, "windows", detail.to_string())
    }
    fn io(error: std::io::Error) -> Failure {
        fail(FailureClass::Harness, "windows-io", error)
    }
    unsafe extern "system" fn ignore_owner_ctrl_c(event: u32) -> i32 {
        i32::from(event == CTRL_C_EVENT)
    }
    fn check(value: i32) -> Result<(), Failure> {
        if value == 0 {
            Err(io(std::io::Error::last_os_error()))
        } else {
            Ok(())
        }
    }
    fn tick() {
        std::thread::sleep(Duration::from_millis(10));
    }
    fn deadline(seconds: u64) -> Instant {
        Instant::now() + Duration::from_secs(seconds)
    }
    fn pending(end: Instant, invariant: &str) -> Result<(), Failure> {
        if Instant::now() >= end {
            Err(fail(
                FailureClass::Deadline,
                invariant,
                "pending native Windows predicate",
            ))
        } else {
            Ok(())
        }
    }
    fn birth(handle: HANDLE) -> Result<u64, Failure> {
        let (mut created, mut exited, mut kernel, mut user) = (
            FILETIME::default(),
            FILETIME::default(),
            FILETIME::default(),
            FILETIME::default(),
        );
        // SAFETY: retained handles and initialized writable FILETIME outputs.
        check(unsafe {
            GetProcessTimes(handle, &mut created, &mut exited, &mut kernel, &mut user)
        })?;
        Ok((u64::from(created.dwHighDateTime) << 32) | u64::from(created.dwLowDateTime))
    }
    struct Job(OwnedHandle);
    impl Job {
        fn new() -> Result<Self, Failure> {
            let raw = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
            if raw.is_null() {
                return Err(io(std::io::Error::last_os_error()));
            }
            let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
            let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
            limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            check(unsafe {
                SetInformationJobObject(
                    handle.as_raw_handle(),
                    JobObjectExtendedLimitInformation,
                    (&raw const limits).cast(),
                    size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                )
            })?;
            Ok(Self(handle))
        }
    }
    struct Process {
        child: Child,
        _job: Job,
        input: Option<ChildStdin>,
        received: Receiver<(bool, Result<Vec<u8>, std::io::Error>)>,
        out: Vec<u8>,
        err: Vec<u8>,
        status: Option<ExitStatus>,
        label: String,
        limit: usize,
        readers: usize,
    }
    impl Process {
        fn spawn(
            mut command: Command,
            label: String,
            limit: usize,
            console: Option<&Console>,
            evidence: &mut Evidence,
        ) -> Result<Self, Failure> {
            let job = Job::new()?;
            let jobs = [job.0.as_raw_handle()];
            let attributes = ProcThreadAttributeList::build()
                .attribute(PROC_THREAD_ATTRIBUTE_JOB_LIST as usize, &jobs)
                .finish()
                .map_err(io)?;
            if let Some(console) = console {
                command
                    .stdin(Stdio::from(console.input.try_clone().map_err(io)?))
                    .stdout(Stdio::from(console.output.try_clone().map_err(io)?))
                    .stderr(Stdio::from(console.output.try_clone().map_err(io)?));
            } else {
                // Every pipe-mode process has its own real control console, so
                // graceful Ctrl-C cannot accidentally stop an unrelated node.
                command
                    .creation_flags(CREATE_NEW_CONSOLE)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped());
            }
            let mut child = command.spawn_with_attributes(&attributes).map_err(io)?;
            let created = birth(child.as_raw_handle())?;
            evidence.record("windows-process",json!({"label":label,"pid":child.id(),"creation_filetime":created,"atomic_job_admission":true,"console":console.is_some()}))?;
            let (sender, received) = mpsc::sync_channel(64);
            let mut readers = 0;
            let streams: Vec<(bool, Box<dyn Read + Send>)> = child
                .stdout
                .take()
                .map(|r| (false, Box::new(r) as Box<dyn Read + Send>))
                .into_iter()
                .chain(
                    child
                        .stderr
                        .take()
                        .map(|r| (true, Box::new(r) as Box<dyn Read + Send>)),
                )
                .collect();
            for (stderr, mut stream) in streams {
                readers += 1;
                let sender = sender.clone();
                std::thread::spawn(move || {
                    loop {
                        let mut buffer = vec![0; 4096];
                        match stream.read(&mut buffer) {
                            Ok(count) => {
                                buffer.truncate(count);
                                if sender.send((stderr, Ok(buffer))).is_err() || count == 0 {
                                    break;
                                }
                            }
                            Err(error) => {
                                let _ = sender.send((stderr, Err(error)));
                                break;
                            }
                        }
                    }
                });
            }
            drop(sender);
            let input = child.stdin.take();
            Ok(Self {
                child,
                _job: job,
                input,
                received,
                out: Vec::new(),
                err: Vec::new(),
                status: None,
                label,
                limit,
                readers,
            })
        }
        fn poll(&mut self, evidence: &mut Evidence) -> Result<(), Failure> {
            while let Ok((stderr, chunk)) = self.received.try_recv() {
                let chunk = chunk.map_err(io)?;
                if chunk.is_empty() {
                    self.readers = self.readers.saturating_sub(1);
                    continue;
                }
                let output = if stderr { &mut self.err } else { &mut self.out };
                if output.len().saturating_add(chunk.len()) > self.limit {
                    return Err(fail(FailureClass::Harness, "stream-budget", &self.label));
                }
                evidence.bytes(
                    &format!(
                        "{}-{}",
                        self.label,
                        if stderr { "stderr.raw" } else { "stdout.raw" }
                    ),
                    &chunk,
                )?;
                output.extend_from_slice(&chunk);
            }
            if self.status.is_none() {
                self.status = self.child.try_wait().map_err(io)?;
            }
            Ok(())
        }
        fn send(&mut self, bytes: &[u8], chunk: usize) -> Result<(), Failure> {
            let input = self
                .input
                .as_mut()
                .ok_or_else(|| fail(FailureClass::Harness, "closed-input", &self.label))?;
            for part in bytes.chunks(chunk.max(1)) {
                input.write_all(part).map_err(io)?;
            }
            input.flush().map_err(io)
        }
        fn finish(&mut self, end: Instant, evidence: &mut Evidence) -> Result<ExitStatus, Failure> {
            self.input.take();
            loop {
                self.poll(evidence)?;
                if let Some(status) = self.status {
                    if self.readers == 0 {
                        return Ok(status);
                    }
                }
                pending(end, "process-exit")?;
                tick();
            }
        }
        fn signal(&mut self, abrupt: bool) -> Result<(), Failure> {
            if self.child.try_wait().map_err(io)?.is_some() {
                return Err(fail(
                    FailureClass::Product,
                    "signal-live-process",
                    &self.label,
                ));
            }
            if abrupt {
                return self.child.kill().map_err(io);
            }
            // Attach only to the console of the retained Child handle's process.
            // A callback, unlike SetConsoleCtrlHandler(NULL, TRUE), is not
            // inherited by later production children as an ignore-Ctrl-C flag.
            // The worker ignores the generated Ctrl-C; the target does not.
            unsafe {
                FreeConsole();
            }
            check(unsafe { AttachConsole(self.child.id()) })?;
            check(unsafe { SetConsoleCtrlHandler(Some(ignore_owner_ctrl_c), 1) })?;
            let result = check(unsafe { GenerateConsoleCtrlEvent(CTRL_C_EVENT, 0) });
            // Delivery is asynchronous. WaitForSingleObject below is the actual
            // completion proof; do not destroy the console before delivery.
            result
        }
        fn pause(&self, resume: bool) -> Result<(), Failure> {
            let status = unsafe {
                if resume {
                    NtResumeProcess(self.child.as_raw_handle())
                } else {
                    NtSuspendProcess(self.child.as_raw_handle())
                }
            };
            if status < 0 {
                Err(fail(
                    FailureClass::Harness,
                    "process-suspend",
                    format!("NTSTATUS {status:#x}"),
                ))
            } else {
                Ok(())
            }
        }
    }
    impl Drop for Process {
        fn drop(&mut self) {
            if self.child.try_wait().ok().flatten().is_none() {
                let _ = self.child.kill();
            }
            let _ = self.child.wait();
        }
    }

    struct Node {
        name: String,
        home: PathBuf,
        public: String,
        process: Option<Process>,
        cursor: (u64, u64),
    }
    struct Fixture {
        binary: PathBuf,
        shell: String,
        root: PathBuf,
        nonce: String,
        nodes: BTreeMap<u32, Node>,
        sessions: BTreeMap<u32, Process>,
        session_nodes: BTreeMap<u32, u32>,
        named: BTreeSet<u32>,
        observed: BTreeSet<u32>,
        restarted: BTreeSet<u32>,
        recovered: BTreeSet<u32>,
        serial: u32,
        seconds: u64,
        case_seconds: u64,
        case_end: Instant,
        limit: usize,
        _relay: Relay,
    }
    impl Fixture {
        fn new(
            case: &Case,
            plan: &Plan,
            inputs: &Inputs,
            ordinal: usize,
            evidence: &mut Evidence,
        ) -> Result<Self, Failure> {
            let owner =
                PathBuf::from(std::env::var_os("SWITCHBOARD_E2E_ROOT").ok_or_else(|| {
                    fail(FailureClass::Harness, "supervisor-root", "missing owner")
                })?);
            let nonce = std::env::var("SWITCHBOARD_E2E_NONCE")
                .map_err(|e| fail(FailureClass::Harness, "supervisor-nonce", e))?;
            let root = owner.join("private").join(format!("windows-{ordinal}"));
            fs::create_dir_all(root.join("bin")).map_err(io)?;
            let binary = root.join("bin/switchboard.exe");
            fs::copy(&inputs.binary, &binary).map_err(io)?;
            let mut digest = Sha256::new();
            let mut source = File::open(&binary).map_err(io)?;
            let mut buffer = [0; 65536];
            loop {
                let count = source.read(&mut buffer).map_err(io)?;
                if count == 0 {
                    break;
                }
                digest.update(&buffer[..count]);
            }
            let digest = digest.finalize();
            evidence.record("binary-identity",json!({"role":"native-windows","sha256":format!("{digest:x}"),"native_console":true}))?;
            let relay = Relay::start(Ipv4Addr::LOCALHOST)?;
            let mut fixture = Self {
                binary,
                shell: inputs
                    .shell
                    .clone()
                    .unwrap_or_else(|| "pwsh.exe".to_owned()),
                root,
                nonce,
                nodes: BTreeMap::new(),
                sessions: BTreeMap::new(),
                session_nodes: BTreeMap::new(),
                named: BTreeSet::new(),
                observed: BTreeSet::new(),
                restarted: BTreeSet::new(),
                recovered: BTreeSet::new(),
                serial: 0,
                seconds: plan.limits.operation_seconds,
                case_seconds: plan.limits.case_seconds,
                case_end: deadline(plan.limits.case_seconds),
                limit: plan.limits.stream_bytes,
                _relay: relay,
            };
            for node in &case.nodes {
                let home = fixture.root.join(format!("node-{}", node.id));
                for path in [
                    home.clone(),
                    home.join("data"),
                    home.join("local"),
                    home.join("tmp"),
                ] {
                    fs::create_dir_all(path).map_err(io)?;
                }
                let mut command = fixture.command(&home);
                command
                    .arg("identity")
                    .arg("--state")
                    .arg(home.join("identity"));
                let mut process = fixture.spawn(command, "identity", None, evidence)?;
                if !process
                    .finish(deadline(fixture.seconds), evidence)?
                    .success()
                {
                    return Err(fail(
                        FailureClass::Setup,
                        "node-identity",
                        String::from_utf8_lossy(&process.err),
                    ));
                }
                let public = String::from_utf8_lossy(&process.out).trim().to_owned();
                public
                    .parse::<iroh::PublicKey>()
                    .map_err(|e| fail(FailureClass::Setup, "node-identity", e))?;
                fixture.nodes.insert(
                    node.id,
                    Node {
                        name: node.name.clone(),
                        home,
                        public,
                        process: None,
                        cursor: (0, 0),
                    },
                );
            }
            let peers: Vec<_> = fixture
                .nodes
                .values()
                .map(|node| node.public.clone())
                .collect();
            fs::write(
                fixture.root.join("bin/bootstrap.json"),
                serde_json::to_vec(
                    &json!({"version":2,"peers":peers,"relay_url":fixture._relay.url}),
                )
                .map_err(|e| fail(FailureClass::Harness, "bootstrap", e))?,
            )
            .map_err(io)?;
            for (id, node) in &fixture.nodes {
                let mut peers = serde_json::Map::new();
                for (other_id, other) in &fixture.nodes {
                    if other_id == id {
                        continue;
                    }
                    let caps = if *id == 0 {
                        json!(["telemetry"])
                    } else if *other_id == 0 {
                        json!(["shell", "copy", "telemetry", "machine"])
                    } else {
                        json!(["telemetry"])
                    };
                    peers.insert(other.public.clone(), json!({"caps": caps}));
                }
                fs::write(
                    node.home.join("identity").join("access.json"),
                    serde_json::to_vec(&json!({
                        "version": 1,
                        "node": node.public,
                        "peers": peers,
                        "blocked": [],
                    }))
                    .map_err(|e| fail(FailureClass::Harness, "access", e))?,
                )
                .map_err(io)?;
            }
            Ok(fixture)
        }
        fn node(&self, id: u32) -> Result<&Node, Failure> {
            self.nodes
                .get(&id)
                .ok_or_else(|| fail(FailureClass::Harness, "node-id", id))
        }
        fn command(&self, home: &Path) -> Command {
            let mut command = Command::new(&self.binary);
            command
                .env_clear()
                .current_dir(home)
                .env("USERPROFILE", home)
                .env("HOME", home)
                .env("APPDATA", home.join("data"))
                .env("LOCALAPPDATA", home.join("local"))
                .env("TEMP", home.join("tmp"))
                .env("TMP", home.join("tmp"))
                .env("POWERSHELL_TELEMETRY_OPTOUT", "1")
                .env("POWERSHELL_UPDATECHECK", "Off")
                .env(
                    "SWITCHBOARD_E2E_ROOT",
                    std::env::var_os("SWITCHBOARD_E2E_ROOT").unwrap_or_default(),
                )
                .env("SWITCHBOARD_E2E_NONCE", &self.nonce);
            // Windows loader/system services require SystemRoot. PATH only
            // locates the explicitly selected shell, never user profiles.
            for key in ["SystemRoot", "WINDIR", "PATH", "PATHEXT", "COMSPEC"] {
                if let Some(value) = std::env::var_os(key) {
                    command.env(key, value);
                }
            }
            command
        }
        fn spawn(
            &mut self,
            command: Command,
            role: &str,
            console: Option<&Console>,
            evidence: &mut Evidence,
        ) -> Result<Process, Failure> {
            self.serial += 1;
            Process::spawn(
                command,
                format!(
                    "windows-{}-{}-{role}",
                    self.root.file_name().unwrap_or_default().to_string_lossy(),
                    self.serial
                ),
                self.limit,
                console,
                evidence,
            )
        }
        fn operation_end(&self) -> Instant {
            deadline(self.seconds).min(self.case_end)
        }
        fn pump(&mut self, evidence: &mut Evidence) -> Result<(), Failure> {
            pending(self.case_end, "native-case-deadline")?;
            for node in self.nodes.values_mut() {
                if let Some(process) = &mut node.process {
                    process.poll(evidence)?;
                }
            }
            for process in self.sessions.values_mut() {
                process.poll(evidence)?;
            }
            Ok(())
        }
        fn start(&mut self, id: u32, evidence: &mut Evidence) -> Result<(), Failure> {
            let node = self.node(id)?;
            if node.process.is_some() {
                return Err(fail(FailureClass::Harness, "node-already-started", id));
            }
            let mut command = self.command(&node.home);
            command
                .arg("--state")
                .arg(node.home.join("identity"))
                .arg("--name")
                .arg(&node.name)
                .args(["--dashboard-port", "0", "--shell"])
                .arg(&self.shell);
            let process = self.spawn(command, "node", None, evidence)?;
            self.nodes.get_mut(&id).unwrap().process = Some(process);
            let end = self.operation_end();
            loop {
                self.pump(evidence)?;
                let process = self.node(id)?.process.as_ref().unwrap();
                if process.out.windows(18).any(|s| s == b"Dashboard: http://") {
                    break;
                }
                if process.status.is_some() {
                    return Err(fail(
                        FailureClass::Setup,
                        "node-start",
                        String::from_utf8_lossy(&process.err),
                    ));
                }
                pending(end, "dashboard-start")?;
                tick();
            }
            Ok(())
        }
        fn snapshot(&self) -> Result<Value, Failure> {
            let operator = self.node(0)?;
            let process = operator.process.as_ref().ok_or_else(|| {
                fail(
                    FailureClass::Harness,
                    "operator-offline",
                    "telemetry requires operator",
                )
            })?;
            let output = String::from_utf8_lossy(&process.out);
            let address: SocketAddr = output
                .lines()
                .find_map(|line| {
                    line.trim()
                        .strip_prefix("Dashboard: http://")?
                        .strip_suffix('/')?
                        .parse()
                        .ok()
                })
                .ok_or_else(|| {
                    fail(
                        FailureClass::Harness,
                        "dashboard-address",
                        "missing loopback address",
                    )
                })?;
            if !address.ip().is_loopback() {
                return Err(fail(
                    FailureClass::Harness,
                    "dashboard-address",
                    "not loopback",
                ));
            }
            let mut socket =
                TcpStream::connect_timeout(&address, Duration::from_secs(1)).map_err(io)?;
            socket
                .set_read_timeout(Some(Duration::from_secs(1)))
                .map_err(io)?;
            socket.write_all(b"GET /api/view/telemetry/live HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n").map_err(io)?;
            let mut response = Vec::new();
            socket
                .take(2 * 1024 * 1024)
                .read_to_end(&mut response)
                .map_err(io)?;
            let split = response
                .windows(4)
                .position(|s| s == b"\r\n\r\n")
                .ok_or_else(|| fail(FailureClass::Harness, "dashboard-http", "no header"))?;
            if !response.starts_with(b"HTTP/1.1 200") && !response.starts_with(b"HTTP/1.0 200") {
                return Err(fail(FailureClass::Harness, "dashboard-http", "non-200"));
            }
            serde_json::from_slice(&response[split + 4..])
                .map_err(|e| fail(FailureClass::Harness, "dashboard-json", e))
        }
        fn latest<'a>(&self, value: &'a Value) -> Option<&'a Value> {
            let public = &self.nodes.get(&0)?.public;
            value["frames"]
                .as_array()?
                .iter()
                .filter(|frame| {
                    frame["decoded_payload"]["node_id"].as_str() == Some(public.as_str())
                })
                .max_by_key(|frame| {
                    (
                        frame["stream"]["life"].as_u64().unwrap_or(0),
                        frame["position"].as_u64().unwrap_or(0),
                    )
                })
        }
        fn cursor(&mut self) {
            if let Ok(snapshot) = self.snapshot() {
                if let Some(frame) = self.latest(&snapshot) {
                    let cursor = (
                        frame["stream"]["life"].as_u64().unwrap_or(0),
                        frame["position"].as_u64().unwrap_or(0),
                    );
                    for node in self.nodes.values_mut() {
                        node.cursor = cursor;
                    }
                }
            }
        }
        fn membership(
            &mut self,
            id: u32,
            alive: bool,
            evidence: &mut Evidence,
        ) -> Result<(), Failure> {
            let end = self.operation_end();
            loop {
                self.pump(evidence)?;
                if let Ok(snapshot) = self.snapshot() {
                    if let Some(frame) = self.latest(&snapshot) {
                        let cursor = (
                            frame["stream"]["life"].as_u64().unwrap_or(0),
                            frame["position"].as_u64().unwrap_or(0),
                        );
                        let node = self.node(id)?;
                        let matches =
                            frame["decoded_payload"]["peers"]
                                .as_array()
                                .is_some_and(|peers| {
                                    peers.iter().any(|peer| {
                                        peer["node_id"].as_str() == Some(node.public.as_str())
                                            && if alive {
                                                peer["membership"] == "alive"
                                                    && peer["connected"] == true
                                            } else {
                                                peer["membership"] != "alive"
                                            }
                                    })
                                });
                        if cursor > node.cursor && matches {
                            evidence.record(
                                "fresh-membership",
                                json!({"node":id,"before":node.cursor,"frame":frame}),
                            )?;
                            self.nodes.get_mut(&id).unwrap().cursor = cursor;
                            if alive
                                && (self.restarted.contains(&id) || self.restarted.contains(&0))
                            {
                                self.recovered.insert(id);
                            }
                            return Ok(());
                        }
                    }
                }
                pending(end, "fresh-membership")?;
                tick();
            }
        }
        fn stop(&mut self, id: u32, abrupt: bool, evidence: &mut Evidence) -> Result<(), Failure> {
            self.cursor();
            let mut process = self
                .nodes
                .get_mut(&id)
                .and_then(|n| n.process.take())
                .ok_or_else(|| fail(FailureClass::Harness, "node-offline", id))?;
            process.signal(abrupt)?;
            let status = process.finish(self.operation_end(), evidence)?;
            if !abrupt && !status.success() {
                return Err(fail(FailureClass::Product, "graceful-node-stop", status));
            }
            self.restarted.insert(id);
            Ok(())
        }
        fn session(&mut self, id: u32) -> Result<&mut Process, Failure> {
            self.sessions
                .get_mut(&id)
                .ok_or_else(|| fail(FailureClass::Harness, "session-id", id))
        }
        fn run_case(&mut self, case: &Case, evidence: &mut Evidence) -> Result<(), Failure> {
            self.case_end = deadline(self.case_seconds);
            for step in &case.steps {
                evidence.intent(case, step)?;
                self.pump(evidence)?;
                let mut coverage = Vec::new();
                match &step.action {
                    Action::Start { node } => self.start(*node, evidence)?,
                    Action::Stop { node, abrupt } => self.stop(*node, *abrupt, evidence)?,
                    Action::Pause { node } | Action::Resume { node } => {
                        self.cursor();
                        self.node(*node)?
                            .process
                            .as_ref()
                            .ok_or_else(|| fail(FailureClass::Harness, "node-offline", node))?
                            .pause(matches!(&step.action, Action::Resume { .. }))?;
                    }
                    Action::Membership { node, alive } => {
                        self.membership(*node, *alive, evidence)?
                    }
                    Action::Open {
                        session,
                        node,
                        selector,
                    } => {
                        let target = match selector {
                            Selector::PublicId => self.node(*node)?.public.clone(),
                            Selector::Name(name) => name.clone(),
                        };
                        let mut command = self.command(&self.node(0)?.home);
                        command.args(["connect", &target]);
                        let process = self.spawn(command, "cli", None, evidence)?;
                        self.sessions.insert(*session, process);
                        self.session_nodes.insert(*session, *node);
                        if matches!(selector, Selector::Name(_)) {
                            self.named.insert(*session);
                        }
                    }
                    Action::Send {
                        session,
                        recipe,
                        chunk,
                    } => self.session(*session)?.send(&powershell(recipe), *chunk)?,
                    Action::Observe {
                        session,
                        stream,
                        marker,
                    } => {
                        let end = self.operation_end();
                        loop {
                            self.pump(evidence)?;
                            let process = self.session(*session)?;
                            let output = if *stream == Stream::Stderr {
                                &process.err
                            } else {
                                &process.out
                            };
                            if output
                                .windows(marker.len().max(1))
                                .any(|s| s == marker.as_bytes())
                            {
                                break;
                            }
                            if process.status.is_some() {
                                return Err(fail(
                                    FailureClass::Product,
                                    "session-marker",
                                    "CLI exited before marker",
                                )
                                .at(case.id, step.id));
                            }
                            pending(end, "session-marker")?;
                            tick();
                        }
                        self.observed.insert(*session);
                        if self.observed.len() >= 2 {
                            for id in &self.observed {
                                if self.sessions[id].status.is_some() {
                                    return Err(fail(
                                        FailureClass::Product,
                                        "concurrent-session-survival",
                                        id,
                                    ));
                                }
                            }
                            coverage.push(Coverage::Concurrency);
                        }
                    }
                    Action::Eof { session } => {
                        self.session(*session)?.input.take();
                    }
                    Action::Expect {
                        session,
                        code,
                        stdout,
                        stderr,
                    } => {
                        let end = self.operation_end();
                        let process = self.session(*session)?;
                        let status = process.finish(end, evidence)?;
                        if status.code() != Some(*code)
                            || !matches(stdout, &process.out)
                            || !matches(stderr, &process.err)
                        {
                            return Err(fail(
                                FailureClass::Product,
                                "exact-streams",
                                format!("session {session}, status {status}"),
                            )
                            .at(case.id, step.id));
                        }
                        coverage.push(Coverage::Pipes);
                        if self.named.remove(session) {
                            coverage.push(Coverage::Names);
                        }
                        if self
                            .session_nodes
                            .get(session)
                            .is_some_and(|node| self.recovered.contains(node))
                        {
                            coverage.push(Coverage::Recovery);
                        }
                        self.observed.remove(session);
                        self.sessions.remove(session);
                        self.session_nodes.remove(session);
                    }
                    Action::Cancel { session, abrupt } => {
                        let end = self.operation_end();
                        let process = self.session(*session)?;
                        process.signal(*abrupt)?;
                        if process.finish(end, evidence)?.success() {
                            return Err(fail(
                                FailureClass::Product,
                                "cancel-status",
                                "canceled CLI succeeded",
                            ));
                        }
                        self.sessions.remove(session);
                        self.session_nodes.remove(session);
                        self.observed.remove(session);
                    }
                    Action::Forget { name } => {
                        let mut command = self.command(&self.node(0)?.home);
                        command.args(["forget-name", name]);
                        let mut process = self.spawn(command, "forget", None, evidence)?;
                        if !process.finish(self.operation_end(), evidence)?.success() {
                            return Err(fail(
                                FailureClass::Product,
                                "forget-name",
                                String::from_utf8_lossy(&process.err),
                            ));
                        }
                    }
                    Action::Rename { node, name } => {
                        self.nodes
                            .get_mut(node)
                            .ok_or_else(|| fail(FailureClass::Harness, "node-id", node))?
                            .name = name.clone();
                    }
                    Action::ReplaceIdentity { node } => {
                        let home = self.node(*node)?.home.clone();
                        fs::remove_dir_all(home.join("identity")).map_err(io)?;
                        let mut command = self.command(&home);
                        command
                            .arg("identity")
                            .arg("--state")
                            .arg(home.join("identity"));
                        let mut process =
                            self.spawn(command, "replace-identity", None, evidence)?;
                        if !process.finish(self.operation_end(), evidence)?.success() {
                            return Err(fail(
                                FailureClass::Setup,
                                "replace-identity",
                                "identity command failed",
                            ));
                        }
                        let public = String::from_utf8_lossy(&process.out).trim().to_owned();
                        public
                            .parse::<iroh::PublicKey>()
                            .map_err(|e| fail(FailureClass::Setup, "replace-identity", e))?;
                        self.nodes.get_mut(node).unwrap().public = public;
                    }
                    Action::Fixed {
                        scenario: Scenario::Terminal,
                    } => {
                        self.terminal(evidence)?;
                        coverage.extend([Coverage::Terminal, Coverage::Ownership]);
                    }
                    Action::Backpressure { .. }
                    | Action::RemoteGone { .. }
                    | Action::Fixed { .. } => {
                        return Err(fail(
                            FailureClass::Unsupported,
                            "native-action",
                            "action is not part of the native Windows capability set",
                        )
                        .at(case.id, step.id));
                    }
                }
                evidence.reached(case, step)?;
                evidence.complete(case, step, &coverage)?;
            }
            self.pump(evidence)?;
            let live_nodes: BTreeSet<u32> = self
                .nodes
                .iter()
                .filter_map(|(id, node)| {
                    node.process
                        .as_ref()
                        .filter(|p| p.status.is_none())
                        .map(|_| *id)
                })
                .collect();
            let live_sessions: BTreeSet<u32> = self
                .sessions
                .iter()
                .filter_map(|(id, p)| p.status.is_none().then_some(*id))
                .collect();
            if live_nodes != case.baseline_nodes || live_sessions != case.retained_sessions {
                return Err(fail(
                    FailureClass::Product,
                    "retained-baseline",
                    format!("nodes {live_nodes:?}; sessions {live_sessions:?}"),
                ));
            }
            evidence.case_complete(case)
        }
        fn terminal(&mut self, evidence: &mut Evidence) -> Result<(), Failure> {
            for id in [0, 1, 2] {
                if self.nodes.contains_key(&id) && self.node(id)?.process.is_none() {
                    self.start(id, evidence)?;
                }
            }
            for id in [1, 2] {
                if self.nodes.contains_key(&id) {
                    self.membership(id, true, evidence)?;
                }
            }
            for mode in ["normal", "disconnect", "error"] {
                let console = Console::new()?;
                let target = if mode == "error" {
                    "nonexistent-e2e-node".to_owned()
                } else {
                    self.node(1)?.public.clone()
                };
                let mut command = self.command(&self.node(0)?.home);
                command.args(["connect", &target]);
                let mut process = self.spawn(command, "console-cli", Some(&console), evidence)?;
                let end = self.operation_end();
                if mode == "error" {
                    if process.finish(end, evidence)?.success() {
                        return Err(fail(
                            FailureClass::Product,
                            "terminal-error-status",
                            "unknown target succeeded",
                        ));
                    }
                    console.assert_restored(evidence)?;
                    continue;
                }
                loop {
                    process.poll(evidence)?;
                    let (input, output) = console.modes()?;
                    if input & (ENABLE_LINE_INPUT | ENABLE_ECHO_INPUT | ENABLE_PROCESSED_INPUT) == 0
                        && output & ENABLE_VIRTUAL_TERMINAL_PROCESSING != 0
                    {
                        break;
                    }
                    if process.status.is_some() {
                        return Err(fail(
                            FailureClass::Product,
                            "terminal-selected",
                            "CLI exited before native modes",
                        ));
                    }
                    pending(end, "terminal-selected")?;
                    tick();
                }
                console.send("[Console]::WriteLine(('E2E_'+'PID='+$PID+';BIRTH='+(Get-Process -Id $PID).StartTime.ToFileTimeUtc()))\r")?;
                let identity = console.wait("E2E_PID=", end, evidence)?;
                let line = identity.split("E2E_PID=").nth(1).ok_or_else(|| {
                    fail(FailureClass::Product, "terminal-identity", "missing PID")
                })?;
                let pid_text: String = line.chars().take_while(char::is_ascii_digit).collect();
                let pid: u32 = pid_text
                    .parse()
                    .map_err(|e| fail(FailureClass::Product, "terminal-identity", e))?;
                let birth_text: String = line
                    .split(";BIRTH=")
                    .nth(1)
                    .unwrap_or_default()
                    .chars()
                    .take_while(char::is_ascii_digit)
                    .collect();
                let expected_birth: u64 = birth_text
                    .parse()
                    .map_err(|e| fail(FailureClass::Product, "terminal-identity", e))?;
                let raw =
                    unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | 0x00100000, 0, pid) };
                if raw.is_null() {
                    return Err(io(std::io::Error::last_os_error()));
                }
                let remote = unsafe { OwnedHandle::from_raw_handle(raw) };
                if birth(remote.as_raw_handle())? != expected_birth {
                    return Err(fail(
                        FailureClass::Product,
                        "terminal-process-birth",
                        "identity changed",
                    ));
                }
                evidence.record(
                    "native-remote-handle",
                    json!({"pid":pid,"creation_filetime":expected_birth}),
                )?;
                console.resize(91, 31)?;
                // Concatenated literals prevent echoed input from satisfying any
                // marker. These facts are emitted by the real remote ConPTY.
                console.send("[Console]::WriteLine(('E2E_'+'SIZE='+[Console]::WindowWidth+'x'+[Console]::WindowHeight))\r")?;
                console.wait("E2E_SIZE=91x31", end, evidence)?;
                console
                    .send("[Console]::WriteLine(('E2E_'+'SLEEP')); Start-Sleep -Seconds 120\r")?;
                console.wait("E2E_SLEEP", end, evidence)?;
                console.key(3, 0x43, LEFT_CTRL_PRESSED)?;
                console.send("[Console]::WriteLine(('E2E_'+'AFTER_CTRL_C='+$PID))\r")?;
                console.wait(&format!("E2E_AFTER_CTRL_C={pid}"), end, evidence)?;
                if unsafe { WaitForSingleObject(remote.as_raw_handle(), 0) } == WAIT_OBJECT_0 {
                    return Err(fail(
                        FailureClass::Product,
                        "terminal-shell-survival",
                        "Ctrl-C replaced or killed the retained shell",
                    ));
                }
                if mode == "disconnect" {
                    console.key(29, 0xdd, LEFT_CTRL_PRESSED)?;
                } else {
                    console.send("exit 0\r")?;
                }
                let status = process.finish(self.operation_end(), evidence)?;
                if mode == "normal" && !status.success() {
                    return Err(fail(FailureClass::Product, "terminal-exit", status));
                }
                if unsafe {
                    WaitForSingleObject(
                        remote.as_raw_handle(),
                        self.seconds.saturating_mul(1000).min(u64::from(u32::MAX)) as u32,
                    )
                } != WAIT_OBJECT_0
                {
                    return Err(fail(
                        FailureClass::Product,
                        "terminal-remote-teardown",
                        "retained remote process handle did not signal",
                    ));
                }
                console.assert_restored(evidence)?;
            }
            Ok(())
        }
        fn cleanup(&mut self, evidence: &mut Evidence) -> Result<(), Failure> {
            self.case_end = deadline(self.seconds);
            let sessions: Vec<u32> = self.sessions.keys().copied().collect();
            for session in sessions {
                evidence.record("cleanup-session-intent", json!({"session":session}))?;
                let end = self.operation_end();
                let process = self.session(session)?;
                process.poll(evidence)?;
                if process.status.is_none() {
                    process.signal(false)?;
                }
                let status = process.finish(end, evidence)?;
                evidence.record(
                    "cleanup-session-result",
                    json!({"session":session,"exit":status.code()}),
                )?;
                self.sessions.remove(&session);
            }
            let ids: Vec<u32> = self
                .nodes
                .iter()
                .filter_map(|(id, n)| n.process.as_ref().map(|_| *id))
                .rev()
                .collect();
            for id in ids {
                self.stop(id, false, evidence)?;
            }
            unsafe {
                FreeConsole();
            }
            evidence.record("windows-product-cleanup", json!({"ok":true}))
        }
    }

    struct Console {
        input: File,
        output: File,
        input_mode: u32,
        output_mode: u32,
        codepage: u32,
    }
    impl Console {
        fn new() -> Result<Self, Failure> {
            unsafe {
                FreeConsole();
            }
            check(unsafe { AllocConsole() })?;
            let input = OpenOptions::new()
                .read(true)
                .write(true)
                .open("CONIN$")
                .map_err(io)?;
            let output = OpenOptions::new()
                .read(true)
                .write(true)
                .open("CONOUT$")
                .map_err(io)?;
            let (mut input_mode, mut output_mode) = (0, 0);
            check(unsafe { GetConsoleMode(input.as_raw_handle(), &mut input_mode) })?;
            check(unsafe { GetConsoleMode(output.as_raw_handle(), &mut output_mode) })?;
            let result = Self {
                input,
                output,
                input_mode,
                output_mode,
                codepage: unsafe { GetConsoleOutputCP() },
            };
            result.resize(80, 25)?;
            Ok(result)
        }
        fn modes(&self) -> Result<(u32, u32), Failure> {
            let (mut input, mut output) = (0, 0);
            check(unsafe { GetConsoleMode(self.input.as_raw_handle(), &mut input) })?;
            check(unsafe { GetConsoleMode(self.output.as_raw_handle(), &mut output) })?;
            Ok((input, output))
        }
        fn key(&self, unit: u16, vk: u16, control: u32) -> Result<(), Failure> {
            let mut records = [INPUT_RECORD::default(); 2];
            for (index, record) in records.iter_mut().enumerate() {
                record.EventType = KEY_EVENT as u16;
                record.Event.KeyEvent = KEY_EVENT_RECORD {
                    bKeyDown: if index == 0 { 1 } else { 0 },
                    wRepeatCount: 1,
                    wVirtualKeyCode: vk,
                    wVirtualScanCode: 0,
                    uChar: KEY_EVENT_RECORD_0 { UnicodeChar: unit },
                    dwControlKeyState: control,
                };
            }
            let mut written = 0;
            check(unsafe {
                WriteConsoleInputW(
                    self.input.as_raw_handle(),
                    records.as_ptr(),
                    2,
                    &mut written,
                )
            })?;
            if written != 2 {
                return Err(fail(
                    FailureClass::Harness,
                    "console-input",
                    "short native event write",
                ));
            }
            Ok(())
        }
        fn send(&self, text: &str) -> Result<(), Failure> {
            for unit in text.encode_utf16() {
                self.key(unit, if unit == 13 { 0x0d } else { 0 }, 0)?;
            }
            Ok(())
        }
        fn resize(&self, cols: i16, rows: i16) -> Result<(), Failure> {
            let tiny = SMALL_RECT {
                Left: 0,
                Top: 0,
                Right: 1,
                Bottom: 1,
            };
            check(unsafe { SetConsoleWindowInfo(self.output.as_raw_handle(), 1, &tiny) })?;
            check(unsafe {
                SetConsoleScreenBufferSize(self.output.as_raw_handle(), COORD { X: cols, Y: rows })
            })?;
            let window = SMALL_RECT {
                Left: 0,
                Top: 0,
                Right: cols - 1,
                Bottom: rows - 1,
            };
            check(unsafe { SetConsoleWindowInfo(self.output.as_raw_handle(), 1, &window) })
        }
        fn screen(&self) -> Result<String, Failure> {
            let mut info = CONSOLE_SCREEN_BUFFER_INFO::default();
            check(unsafe { GetConsoleScreenBufferInfo(self.output.as_raw_handle(), &mut info) })?;
            let length = usize::try_from(i32::from(info.dwSize.X) * i32::from(info.dwSize.Y))
                .map_err(|e| fail(FailureClass::Harness, "console-buffer", e))?;
            if length > 1_048_576 {
                return Err(fail(
                    FailureClass::Harness,
                    "console-budget",
                    "screen exceeds native console bound",
                ));
            }
            let mut units = vec![0; length];
            let mut read = 0;
            check(unsafe {
                ReadConsoleOutputCharacterW(
                    self.output.as_raw_handle(),
                    units.as_mut_ptr(),
                    units.len() as u32,
                    COORD { X: 0, Y: 0 },
                    &mut read,
                )
            })?;
            units.truncate(read as usize);
            Ok(String::from_utf16_lossy(&units))
        }
        fn wait(
            &self,
            marker: &str,
            end: Instant,
            evidence: &mut Evidence,
        ) -> Result<String, Failure> {
            loop {
                let screen = self.screen()?;
                if screen.contains(marker) {
                    evidence.record(
                        "native-console-screen",
                        json!({"marker":marker,"screen":screen}),
                    )?;
                    return Ok(screen);
                }
                pending(end, "native-console-marker")?;
                tick();
            }
        }
        fn assert_restored(&self, evidence: &mut Evidence) -> Result<(), Failure> {
            let (input, output) = self.modes()?;
            let cp = unsafe { GetConsoleOutputCP() };
            evidence.record("native-console-restoration",json!({"before":[self.input_mode,self.output_mode,self.codepage],"after":[input,output,cp]}))?;
            if (input, output, cp) != (self.input_mode, self.output_mode, self.codepage) {
                return Err(fail(
                    FailureClass::Product,
                    "console-restoration",
                    "native modes or codepage leaked",
                ));
            }
            Ok(())
        }
    }
    impl Drop for Console {
        fn drop(&mut self) {
            unsafe {
                SetConsoleMode(self.input.as_raw_handle(), self.input_mode);
                SetConsoleMode(self.output.as_raw_handle(), self.output_mode);
                SetConsoleOutputCP(self.codepage);
                FreeConsole();
            }
        }
    }

    pub fn execute(plan: &Plan, inputs: &Inputs, evidence: &mut Evidence) -> Result<(), Failure> {
        evidence.record("native-windows-lane",json!({"actual_host":true,"console":"Win32 native input records","remote_terminal":"production ConPTY","wine_substitution":false}))?;
        let mut retained: Option<Fixture> = None;
        let retains_fixture = plan.retains_fixture();
        for (ordinal, case) in plan.cases.iter().enumerate() {
            if retained.is_none() {
                retained = Some(Fixture::new(case, plan, inputs, ordinal, evidence)?);
            }
            let fixture = retained.as_mut().unwrap();
            fixture.run_case(case, evidence)?;
            if !retains_fixture {
                fixture.cleanup(evidence)?;
                retained = None;
            }
        }
        if let Some(fixture) = &mut retained {
            fixture.cleanup(evidence)?;
        }
        Ok(())
    }
}
