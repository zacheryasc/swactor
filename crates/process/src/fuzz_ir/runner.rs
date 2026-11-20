use super::{fixture, schema::*};
use crate::*;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};
use swactor::actor::{ActorAddress, ActorInterface, Ctx};
use swactor::runtime::{ExternalSender, Inbox, Runtime, RuntimeParts, SingleThreadRuntime};
use swactor_engine::{BlockingWorkSender, Engine, SteppingBackend};

type Slot<T> = Rc<RefCell<Option<T>>>;
// Moving the owner into the async block makes the borrow entirely local to the
// future. Cancellation drops the guard and returns the handle; no self-reference,
// leaked borrow, unsafe lifetime extension, mutex held across await, or worker task.
struct ReturnOwner<T> {
    value: Option<T>,
    slot: Slot<T>,
}
impl<T> ReturnOwner<T> {
    fn take(slot: &Slot<T>) -> Self {
        Self {
            value: slot.borrow_mut().take(),
            slot: Rc::clone(slot),
        }
    }
    fn get(&mut self) -> &mut T {
        self.value.as_mut().expect("validated owner")
    }
}
impl<T> Drop for ReturnOwner<T> {
    fn drop(&mut self) {
        *self.slot.borrow_mut() = self.value.take();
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
    async fn close(&mut self) -> io::Result<()> {
        match self {
            Self::Pipe(input) => input.close().await,
            _ => unreachable!(),
        }
    }
    async fn resize(&mut self, size: Size) -> io::Result<()> {
        match self {
            Self::Terminal(input) => {
                input
                    .resize(TerminalSize {
                        rows: size.rows,
                        cols: size.cols,
                    })
                    .await
            }
            _ => unreachable!(),
        }
    }
}
type SpawnReply = Arc<Mutex<Option<Result<(ActorAddress, Option<Input>), String>>>>;

#[derive(Clone)]
struct SpawnRequest {
    mode: Mode,
    spec: ProcessSpec,
    sender: ExternalSender,
    output: ActorAddress,
    resources: Arc<Mutex<Option<ProcessSpawnResources>>>,
    reply: SpawnReply,
}
struct Spawner(BlockingWorkSender);
impl ActorInterface for Spawner {
    type Incoming = SpawnRequest;
    type Response = ();
    fn handle(&mut self, ctx: &Ctx, request: SpawnRequest) {
        let output = ProcessOutputConfig::disabled(request.output);
        let result = match request.mode {
            Mode::ActorNull => {
                spawn_local_process(&self.0, ctx, &request.sender, request.spec, output)
                    .map(|address| (address, None))
            }
            Mode::ActorPipe => {
                spawn_local_process_with_stdin(&self.0, ctx, &request.sender, request.spec, output)
                    .map(|(address, input)| (address, Some(Input::Pipe(input))))
            }
            Mode::ActorTerminal { size } => spawn_local_terminal(
                &self.0,
                ctx,
                &request.sender,
                request.spec,
                TerminalSize {
                    rows: size.rows,
                    cols: size.cols,
                },
                output,
            )
            .map(|(address, input)| (address, Some(Input::Terminal(input)))),
            Mode::ActorResources { .. } => spawn_local_process_with_resources(
                &self.0,
                ctx,
                &request.sender,
                request.spec,
                request.resources.lock().unwrap().take().unwrap(),
                output,
            )
            .map(|address| (address, None)),
            _ => unreachable!(),
        }
        .map_err(|error| error.to_string());
        *request.reply.lock().unwrap() = Some(result);
        ctx.stop_self();
    }
}
#[derive(Clone)]
enum FutureKind {
    Write(Vec<u8>),
    Close,
    Resize(Size),
    Receive,
}
enum Completion {
    Io(io::Result<()>),
    Output(Option<ProcessOutput>),
}
struct Pending {
    session: SessionId,
    kind: FutureKind,
    polled: bool,
    closed_at_begin: bool,
    future: Option<Pin<Box<dyn Future<Output = Completion>>>>,
}
struct Resources {
    actual: ProcessSpawnResources,
    expected: BTreeMap<i32, Vec<u8>>,
}
struct Session {
    mode: Mode,
    spec: Spec,
    input: Slot<Input>,
    stream: Slot<ProcessOutputStream>,
    buffer: Option<Arc<super::super::OutputBuffer>>,
    actor: Option<ActorAddress>,
    inbox: Option<Inbox<ProcessOutput>>,
    listener: UnixListener,
    control: Option<UnixStream>,
    control_bytes: Vec<u8>,
    reports: Vec<Report>,
    expected_cwd: String,
    descriptors: BTreeMap<i32, Vec<u8>>,
    identity: Option<fixture::Identity>,
    histories: Vec<Vec<u8>>,
    closed: bool,
    cancelled: bool,
    owner_dropped: bool,
    stop: Option<Option<u64>>,
    ready: bool,
    released: BTreeSet<Gate>,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    events: Vec<Event>,
    admitted_floor: (usize, usize),
}
impl Session {
    fn expected(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        match &self.spec.fixture {
            Fixture::Echo | Fixture::InteractiveEcho | Fixture::GatedInput => self
                .histories
                .iter()
                .map(|bytes| (bytes.clone(), bytes.clone()))
                .collect(),
            Fixture::Terminal { .. } => self
                .histories
                .iter()
                .map(|bytes| {
                    let mut merged = bytes.clone();
                    merged.extend_from_slice(b"terminal-stderr\0\xff");
                    (merged, Vec::new())
                })
                .collect(),
            Fixture::Burst { payload } => {
                let mut stdout = payload.bytes();
                if self.mode.terminal().is_some() {
                    stdout.extend_from_slice(b"burst-end");
                    vec![(stdout, Vec::new())]
                } else {
                    vec![(stdout, b"burst-end".to_vec())]
                }
            }
            Fixture::Report => vec![(b"report-stdout\0".to_vec(), b"report-stderr\xff".to_vec())],
            Fixture::Exit | Fixture::Termination { .. } => vec![(Vec::new(), Vec::new())],
        }
    }
    fn bytes_match(&self, prefix: bool) -> bool {
        self.expected().iter().any(|(out, err)| {
            if self.mode.stream() {
                if prefix {
                    out.starts_with(&self.stdout) && err.starts_with(&self.stderr)
                } else {
                    *out == self.stdout && *err == self.stderr
                }
            } else {
                // Mailbox delivery is unordered even within one descriptor.
                // Check byte conservation, never concatenate chunks as an order oracle.
                fn counts(bytes: &[u8]) -> [usize; 256] {
                    let mut result = [0; 256];
                    for byte in bytes {
                        result[*byte as usize] += 1;
                    }
                    result
                }
                let a = counts(&self.stdout);
                let b = counts(out);
                let c = counts(&self.stderr);
                let d = counts(err);
                if prefix {
                    (0..256).all(|i| a[i] <= b[i] && c[i] <= d[i])
                } else {
                    a == b && c == d
                }
            }
        })
    }
}
pub struct Runner {
    sessions: BTreeMap<SessionId, Session>,
    futures: BTreeMap<FutureId, Pending>,
    resources: BTreeMap<ResourceId, Resources>,
    endpoints: BTreeMap<EndpointId, (OwnedFd, Vec<u8>)>,
    runtime: Runtime,
    host: SingleThreadRuntime,
    engine: Engine,
    directory: PathBuf,
    limits: Limits,
    start: Instant,
    pub observations: Vec<Observation>,
    step: usize,
}
impl Runner {
    fn new(case: &Case, directory: &Path) -> Self {
        let parts = RuntimeParts::new(Default::default());
        let runtime = parts.runtime().clone();
        Self {
            sessions: BTreeMap::new(),
            futures: BTreeMap::new(),
            resources: BTreeMap::new(),
            endpoints: BTreeMap::new(),
            runtime,
            host: SingleThreadRuntime::new(parts),
            engine: Engine::new(
                RuntimeParts::new(Default::default()),
                SteppingBackend::new(),
            )
            .unwrap(),
            directory: directory.to_owned(),
            limits: case.limits.clone(),
            start: Instant::now(),
            observations: Vec::new(),
            step: 0,
        }
    }
    fn failure(&self, invariant: Invariant, detail: impl Into<String>) -> Failure {
        Failure::new(invariant, self.step, detail)
    }
    fn pump(&mut self) -> Result<(), Failure> {
        self.host.tick();
        let ids: Vec<_> = self.sessions.keys().copied().collect();
        for id in ids {
            let mut events = Vec::new();
            if let Some(inbox) = &self.sessions[&id].inbox {
                while let Some(event) = inbox.try_recv() {
                    events.push(event);
                }
            }
            for event in events {
                self.output(id, Some(event))?;
            }
            self.reports(id)?;
        }
        if self.start.elapsed() > Duration::from_millis(self.limits.wall_ms) {
            return Err(self.failure(Invariant::Deadline, "case wall deadline"));
        }
        std::thread::yield_now();
        Ok(())
    }
    fn until(
        &mut self,
        invariant: Invariant,
        description: &str,
        mut done: impl FnMut(&mut Self) -> Result<bool, Failure>,
    ) -> Result<(), Failure> {
        let deadline = Instant::now() + Duration::from_millis(self.limits.operation_ms);
        loop {
            self.pump()?;
            if done(self)? {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(self.failure(invariant, description));
            }
        }
    }
    fn output(&mut self, id: SessionId, output: Option<ProcessOutput>) -> Result<(), Failure> {
        let event = match output {
            Some(ProcessOutput::Started { pid }) => Event::Started { pid },
            Some(ProcessOutput::Stdout(bytes)) => Event::Stdout { bytes },
            Some(ProcessOutput::Stderr(bytes)) => Event::Stderr { bytes },
            Some(ProcessOutput::Exited { status }) => Event::Exited {
                status: match status {
                    ExitStatus::Code(code) => Status::Code(code),
                    ExitStatus::Signal(signal) => Status::Signal(signal),
                    ExitStatus::Unknown => Status::Unknown,
                },
            },
            Some(ProcessOutput::SpawnFailed { error }) => Event::SpawnFailed { error },
            Some(ProcessOutput::Error { error }) => Event::Error { error },
            None => Event::End,
        };
        self.observations.push(Observation::Output {
            step: self.step,
            session: id,
            event: event.clone(),
        });
        let state = self.sessions.get_mut(&id).unwrap();
        match &event {
            Event::Stdout { bytes } => state.stdout.extend(bytes),
            Event::Stderr { bytes } => state.stderr.extend(bytes),
            _ => {}
        }
        state.events.push(event);
        check_history(&state.mode, state.spec.missing_executable, &state.events)
            .map_err(|(invariant, detail)| Failure::new(invariant, self.step, detail))
    }
    fn reports(&mut self, id: SessionId) -> Result<(), Failure> {
        let state = self.sessions.get_mut(&id).unwrap();
        if state.control.is_none() {
            match state.listener.accept() {
                Ok((control, _)) => {
                    control.set_nonblocking(true).unwrap();
                    state.control = Some(control);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(error) => return Err(self.failure(Invariant::FixtureReport, error.to_string())),
            }
        }
        let mut data = [0; 8192];
        loop {
            match state.control.as_mut().unwrap().read(&mut data) {
                Ok(0) => break,
                Ok(count) => {
                    state.control_bytes.extend_from_slice(&data[..count]);
                    if state.control_bytes.len() > 9 * 1024 * 1024 {
                        return Err(
                            self.failure(Invariant::FixtureReport, "fixture report exceeded bound")
                        );
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => return Err(self.failure(Invariant::FixtureReport, error.to_string())),
            }
        }
        while let Some(end) = state.control_bytes.iter().position(|byte| *byte == b'\n') {
            let report: Report =
                serde_json::from_slice(&state.control_bytes[..end]).map_err(|error| {
                    Failure::new(Invariant::FixtureReport, self.step, error.to_string())
                })?;
            state.control_bytes.drain(..=end);
            self.observations.push(Observation::Report {
                step: self.step,
                session: id,
                report: report.clone(),
            });
            if let Report::Ready {
                pid,
                environment,
                cwd,
                descriptors,
                terminal,
                tty,
                ..
            } = &report
            {
                if state.ready
                    || *environment != state.spec.environment
                    || *cwd != state.expected_cwd
                    || !descriptors
                        .iter()
                        .map(|(fd, bytes)| (fd, bytes))
                        .eq(state.descriptors.iter())
                    || *terminal != state.mode.terminal()
                    || *tty != state.mode.terminal().is_some()
                {
                    return Err(Failure::new(
                        Invariant::FixtureReport,
                        self.step,
                        format!("unexpected native fixture facts: {report:?}"),
                    ));
                }
                state.identity = Some(fixture::Identity::open(*pid).map_err(|error| {
                    Failure::new(Invariant::FixtureReport, self.step, error.to_string())
                })?);
                state.ready = true;
            }
            state.reports.push(report);
        }
        Ok(())
    }
    fn spawn(&mut self, id: SessionId, mode: &Mode, spec: &Spec) -> Result<(), Failure> {
        let root = self.directory.join(format!("session-{}", id.0));
        std::fs::create_dir(&root).unwrap();
        let socket = root.join("control");
        let listener = UnixListener::bind(&socket).unwrap();
        listener.set_nonblocking(true).unwrap();
        let resources = if let Mode::ActorResources { resources } = mode {
            self.resources.remove(resources).unwrap()
        } else {
            Resources {
                actual: ProcessSpawnResources::new(),
                expected: BTreeMap::new(),
            }
        };
        let config = fixture::Config {
            fixture: spec.fixture.clone(),
            control: socket,
            identities: self.directory.join("identities"),
            descriptors: resources.expected.keys().copied().collect(),
        };
        let config_path = root.join("fixture.json");
        std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
        let cwd = if spec.cwd {
            root.clone()
        } else {
            std::env::current_dir().unwrap()
        };
        let process = ProcessSpec {
            command: if spec.missing_executable {
                root.join("deliberately-missing")
                    .to_string_lossy()
                    .into_owned()
            } else {
                std::env::current_exe()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned()
            },
            args: Vec::new(),
            env: [
                (
                    fixture::CONFIG_ENV.to_owned(),
                    config_path.to_string_lossy().into_owned(),
                ),
                (fixture::VALUE_ENV.to_owned(), spec.environment.clone()),
            ]
            .into(),
            working_dir: spec.cwd.then_some(root),
            label: None,
        };
        let blocking = self.engine.handle().blocking_work_sender();
        let (stream, input, actor, inbox) = if mode.stream() {
            let result = match mode {
                Mode::StreamPipe => spawn_process_stream(&blocking, process)
                    .map(|(stream, input)| (stream, Input::Pipe(input))),
                Mode::StreamTerminal { size } => spawn_terminal_stream(
                    &blocking,
                    process,
                    TerminalSize {
                        rows: size.rows,
                        cols: size.cols,
                    },
                )
                .map(|(stream, input)| (stream, Input::Terminal(input))),
                _ => unreachable!(),
            }
            .map_err(|error| self.failure(Invariant::SpawnAdmission, error.to_string()))?;
            (Some(result.0), Some(result.1), None, None)
        } else {
            let inbox = self.runtime.new_inbox::<ProcessOutput>().unwrap();
            let reply = Arc::new(Mutex::new(None));
            let spawner = self.runtime.spawn(Spawner(blocking)).unwrap();
            self.runtime
                .send_to(
                    spawner,
                    SpawnRequest {
                        mode: mode.clone(),
                        spec: process,
                        sender: self.runtime.create_sender(),
                        output: *inbox.addr(),
                        resources: Arc::new(Mutex::new(Some(resources.actual))),
                        reply: Arc::clone(&reply),
                    },
                )
                .unwrap();
            self.until(
                Invariant::SpawnAdmission,
                "actor spawn admission stalled",
                |_| Ok(reply.lock().unwrap().is_some()),
            )?;
            let (address, input) = reply
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .map_err(|error| self.failure(Invariant::SpawnAdmission, error))?;
            (None, input, Some(address), Some(inbox))
        };
        let buffer = stream.as_ref().map(|stream| Arc::clone(&stream.buffer));
        self.sessions.insert(
            id,
            Session {
                mode: mode.clone(),
                spec: spec.clone(),
                input: Rc::new(RefCell::new(input)),
                stream: Rc::new(RefCell::new(stream)),
                buffer,
                actor,
                inbox,
                listener,
                control: None,
                control_bytes: Vec::new(),
                reports: Vec::new(),
                expected_cwd: cwd.to_string_lossy().into_owned(),
                descriptors: resources.expected,
                identity: None,
                histories: vec![Vec::new()],
                closed: false,
                cancelled: false,
                owner_dropped: false,
                stop: None,
                ready: false,
                released: BTreeSet::new(),
                stdout: Vec::new(),
                stderr: Vec::new(),
                events: Vec::new(),
                admitted_floor: (0, 0),
            },
        );
        Ok(())
    }
    fn begin(&mut self, id: SessionId, future_id: FutureId, kind: FutureKind) {
        let state = &self.sessions[&id];
        let future: Pin<Box<dyn Future<Output = Completion>>> =
            if matches!(kind, FutureKind::Receive) {
                let mut owner = ReturnOwner::take(&state.stream);
                Box::pin(async move { Completion::Output(owner.get().recv().await) })
            } else {
                let mut owner = ReturnOwner::take(&state.input);
                let operation = kind.clone();
                Box::pin(async move {
                    Completion::Io(match operation {
                        FutureKind::Write(bytes) => owner.get().write(bytes).await,
                        FutureKind::Close => owner.get().close().await,
                        FutureKind::Resize(size) => owner.get().resize(size).await,
                        FutureKind::Receive => unreachable!(),
                    })
                })
            };
        self.futures.insert(
            future_id,
            Pending {
                session: id,
                kind,
                polled: false,
                closed_at_begin: state.closed,
                future: Some(future),
            },
        );
    }
    fn poll(&mut self, id: FutureId) -> Result<bool, Failure> {
        let pending = self.futures.get_mut(&id).unwrap();
        let Some(future) = &mut pending.future else {
            return Ok(true);
        };
        let first_poll = !pending.polled;
        pending.polled = true;
        let result = future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        let Poll::Ready(result) = result else {
            if first_poll {
                self.observations.push(Observation::Future {
                    step: self.step,
                    future: id,
                    result: "Pending".into(),
                });
            }
            return Ok(false);
        };
        pending.future.take(); // return owned handle before any subsequent instruction
        let session = pending.session;
        let kind = pending.kind.clone();
        let closed_at_begin = pending.closed_at_begin;
        match result {
            Completion::Output(output) => {
                self.observations.push(Observation::Future {
                    step: self.step,
                    future: id,
                    result: "ReadyReceive".into(),
                });
                self.output(session, output)?;
            }
            Completion::Io(result) => {
                self.observations.push(Observation::Future {
                    step: self.step,
                    future: id,
                    result: result
                        .as_ref()
                        .map(|_| "Ok".to_owned())
                        .unwrap_or_else(|error| format!("{:?}", error.kind())),
                });
                let state = self.sessions.get_mut(&session).unwrap();
                let invalid = match &kind {
                    FutureKind::Write(bytes) => bytes.len() > MAX_WRITE,
                    FutureKind::Resize(size) => size.rows == 0 || size.cols == 0,
                    _ => false,
                };
                let error = result.as_ref().err().map(io::Error::kind);
                let expected = if invalid {
                    Some(io::ErrorKind::InvalidInput)
                } else if matches!(kind, FutureKind::Close) {
                    None
                } else if state.closed {
                    Some(io::ErrorKind::BrokenPipe)
                } else {
                    None
                };
                let race =
                    (state.cancelled || state.owner_dropped || state.spec.missing_executable)
                        && !closed_at_begin
                        && !invalid
                        && !matches!(kind, FutureKind::Close)
                        && matches!(error, None | Some(io::ErrorKind::BrokenPipe));
                if error != expected && !race {
                    return Err(Failure::new(
                        Invariant::InputRejection,
                        self.step,
                        format!("expected {expected:?}, got {error:?}"),
                    ));
                }
                if result.is_ok() {
                    match kind {
                        FutureKind::Write(bytes) => {
                            for history in &mut state.histories {
                                history.extend_from_slice(&bytes);
                            }
                        }
                        FutureKind::Close => state.closed = true,
                        _ => {}
                    }
                }
            }
        }
        Ok(true)
    }
    fn abandon(&mut self, id: FutureId) {
        let pending = self.futures.remove(&id).unwrap();
        if pending.polled && pending.future.is_some() {
            let state = self.sessions.get_mut(&pending.session).unwrap();
            match pending.kind {
                FutureKind::Write(bytes) if bytes.len() <= MAX_WRITE && !state.closed => {
                    let admitted: Vec<_> = state
                        .histories
                        .iter()
                        .map(|history| {
                            let mut copy = history.clone();
                            copy.extend_from_slice(&bytes);
                            copy
                        })
                        .collect();
                    state.histories.extend(admitted);
                }
                FutureKind::Close => state.closed = true,
                _ => {}
            }
        }
        // Dropping an unpolled future cannot admit its operation. A polled write
        // may already be admitted; preserve both full-write histories until EOF.
    }
    fn command(&mut self, id: SessionId, grace: Option<Option<u64>>) -> Result<(), Failure> {
        let state = &self.sessions[&id];
        let admitted = if grace.is_none() && state.mode.stream() {
            let buffer = state.buffer.as_ref().unwrap().state.lock().unwrap();
            let mut counts = (state.stdout.len(), state.stderr.len());
            for event in &buffer.chunks {
                match event {
                    ProcessOutput::Stdout(bytes) => counts.0 += bytes.len(),
                    ProcessOutput::Stderr(bytes) => counts.1 += bytes.len(),
                    _ => unreachable!("data admission queue contains only byte chunks"),
                }
            }
            Some(counts)
        } else {
            None
        };
        let result = if state.mode.stream() {
            let stream = state.stream.borrow();
            let stream = stream.as_ref().unwrap();
            match grace {
                Some(ms) => stream.stop(ms.map(Duration::from_millis)),
                None => stream.cancel(),
            }
        } else {
            send_process_command(
                &self.runtime.create_sender(),
                state.actor.unwrap(),
                match grace {
                    Some(ms) => ProcessCommand::Stop {
                        kill_after: ms.map(Duration::from_millis),
                    },
                    None => ProcessCommand::Cancel,
                },
            )
            .map_err(|error| error.to_string())
        };
        self.observations.push(Observation::Command {
            step: self.step,
            session: id,
            result: format!("{result:?}"),
        });
        let terminal = state
            .events
            .iter()
            .any(|event| matches!(event, Event::Exited { .. } | Event::SpawnFailed { .. }));
        if result.is_err() && !terminal {
            return Err(self.failure(
                Invariant::Termination,
                format!("live command rejected: {result:?}"),
            ));
        }
        let state = self.sessions.get_mut(&id).unwrap();
        if let Some((stdout, stderr)) = admitted {
            state.admitted_floor.0 = state.admitted_floor.0.max(stdout);
            state.admitted_floor.1 = state.admitted_floor.1.max(stderr);
            self.observations.push(Observation::AdmittedOutput {
                step: self.step,
                session: id,
                stdout,
                stderr,
            });
        }
        if let Some(ms) = grace {
            if state.stop.is_none() {
                state.stop = Some(ms);
            }
        } else {
            state.cancelled = true;
        }
        Ok(())
    }
    fn receive_once(&mut self, id: SessionId) -> Result<bool, Failure> {
        let result = {
            let mut owner = self.sessions[&id].stream.borrow_mut();
            let mut receive = std::pin::pin!(owner.as_mut().unwrap().recv());
            receive
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
        };
        if let Poll::Ready(output) = result {
            self.output(id, output)?;
            return Ok(true);
        }
        Ok(false)
    }
    fn complete(&mut self, id: SessionId) -> Result<(), Failure> {
        self.until(
            Invariant::Deadline,
            "session completion stalled",
            |runner| {
                let stream = runner.sessions[&id].mode.stream();
                if stream
                    && !runner.sessions[&id]
                        .events
                        .iter()
                        .any(|event| matches!(event, Event::End))
                {
                    runner.receive_once(id)?;
                }
                let state = &runner.sessions[&id];
                let terminal = state
                    .events
                    .iter()
                    .any(|event| matches!(event, Event::Exited { .. } | Event::SpawnFailed { .. }));
                Ok(terminal
                    && if stream {
                        state.events.iter().any(|event| matches!(event, Event::End))
                    } else {
                        state
                            .identity
                            .as_ref()
                            .is_none_or(fixture::Identity::exited)
                    })
            },
        )?;
        // Actor messages have no arrival order. Drain the runtime after its
        // terminal fact instead of treating that fact as an ordered byte fence.
        if !self.sessions[&id].mode.stream() {
            for _ in 0..64 {
                self.pump()?;
            }
        }
        self.check_complete(id)?;
        self.sessions.get_mut(&id).unwrap().closed = true;
        Ok(())
    }
    fn check_complete(&self, id: SessionId) -> Result<(), Failure> {
        let state = &self.sessions[&id];
        let started = state
            .events
            .iter()
            .filter(|event| matches!(event, Event::Started { .. }))
            .count();
        let exited = state
            .events
            .iter()
            .filter(|event| matches!(event, Event::Exited { .. }))
            .count();
        let failed = state
            .events
            .iter()
            .filter(|event| matches!(event, Event::SpawnFailed { .. }))
            .count();
        if let Some(native_pid) = state.reports.iter().find_map(|report| match report {
            Report::Ready { pid, .. } => Some(*pid),
            _ => None,
        }) && !state
            .events
            .iter()
            .any(|event| matches!(event, Event::Started { pid } if *pid == native_pid))
        {
            return Err(self.failure(
                Invariant::Lifecycle,
                "Started does not identify the actual native fixture",
            ));
        }
        if (state.spec.missing_executable && (started != 0 || exited != 0 || failed != 1))
            || (!state.spec.missing_executable && (started != 1 || exited != 1 || failed != 0))
        {
            return Err(self.failure(Invariant::Lifecycle,
                format!("incomplete lifecycle facts: Started={started}, Exited={exited}, SpawnFailed={failed}")));
        }
        if state.spec.missing_executable {
            return Ok(());
        }
        if !state.bytes_match(state.cancelled) {
            return Err(self.failure(
                Invariant::OutputBytes,
                format!("session {id:?} bytes differ from admitted histories"),
            ));
        }
        if state.stdout.len() < state.admitted_floor.0
            || state.stderr.len() < state.admitted_floor.1
        {
            return Err(self.failure(
                Invariant::OutputBytes,
                "cancellation lost already admitted output",
            ));
        }
        for report in &state.reports {
            if let Report::Input { bytes } = report
                && !state.histories.contains(bytes)
            {
                return Err(self.failure(
                    Invariant::InputHistory,
                    "fixture consumed a non-admitted input history",
                ));
            }
        }
        let actual = state.events.iter().find_map(|event| {
            if let Event::Exited { status } = event {
                Some(status)
            } else {
                None
            }
        });
        let expected = if state.cancelled {
            None
        } else if let Some(grace) = state.stop {
            match state.spec.fixture {
                Fixture::Termination {
                    behavior: Termination::Respond,
                } => Some(Status::Code(31)),
                Fixture::Termination {
                    behavior: Termination::Ignore,
                } if grace.is_some() => Some(Status::Signal(libc::SIGKILL)),
                Fixture::Termination {
                    behavior: Termination::Ignore,
                } => Some(Status::Code(23)),
                _ => Some(Status::Signal(libc::SIGTERM)),
            }
        } else {
            Some(Status::Code(23))
        };
        if expected
            .as_ref()
            .is_some_and(|expected| Some(expected) != actual)
        {
            return Err(self.failure(
                Invariant::ExitStatus,
                format!("expected {expected:?}, got {actual:?}"),
            ));
        }
        if state.cancelled {
            let natural = match state.spec.fixture {
                Fixture::Echo | Fixture::InteractiveEcho => state.closed,
                Fixture::Terminal { .. } => state.released.contains(&Gate::Input),
                _ => state.released.contains(&Gate::Exit),
            };
            let allowed = match actual {
                Some(Status::Signal(libc::SIGKILL)) => true,
                // Cancel releases readers, then requests TERM followed by KILL.
                // Closing the last native reader may win that race instead.
                Some(Status::Signal(libc::SIGPIPE)) => state.mode.terminal().is_none(),
                Some(Status::Signal(libc::SIGHUP)) => state.mode.terminal().is_some(),
                Some(Status::Code(23)) => natural,
                Some(Status::Code(31)) => matches!(
                    state.spec.fixture,
                    Fixture::Termination {
                        behavior: Termination::Respond
                    }
                ),
                Some(Status::Signal(libc::SIGTERM)) => {
                    !state.ready
                        || !matches!(
                            state.spec.fixture,
                            Fixture::Termination {
                                behavior: Termination::Ignore | Termination::Respond
                            }
                        )
                }
                _ => false,
            };
            if !allowed {
                return Err(self.failure(
                    Invariant::ExitStatus,
                    format!("unexpected cancellation OS status: {actual:?}"),
                ));
            }
        }
        if !state.cancelled
            && matches!(state.spec.fixture, Fixture::Terminal { .. })
            && !state
                .reports
                .iter()
                .any(|report| matches!(report, Report::Restored))
        {
            return Err(self.failure(
                Invariant::FixtureReport,
                "native terminal state was not restored",
            ));
        }
        if state
            .identity
            .as_ref()
            .is_some_and(|identity| !identity.exited())
        {
            return Err(self.failure(
                Invariant::Termination,
                "terminal event before OS identity exited",
            ));
        }
        Ok(())
    }
    fn observe(&mut self, id: SessionId, check: &Check) -> Result<(), Failure> {
        match check {
            Check::Ready => {
                self.until(Invariant::FixtureReport, "fixture readiness stalled", |r| {
                    Ok(r.sessions[&id].ready)
                })?
            }
            Check::Response => self.until(
                Invariant::OutputBytes,
                "interactive response did not arrive before EOF",
                |r| {
                    if r.sessions[&id].mode.stream() {
                        r.receive_once(id)?;
                    }
                    let state = &r.sessions[&id];
                    if state.closed
                        || state
                            .identity
                            .as_ref()
                            .is_none_or(|identity| identity.exited())
                    {
                        return Err(r.failure(
                            Invariant::Termination,
                            "interactive child exited or input closed before its response",
                        ));
                    }
                    Ok(state.histories.iter().any(|bytes| !bytes.is_empty())
                        && state.bytes_match(false))
                },
            )?,
            Check::FutureReady { future } => {
                self.until(Invariant::Deadline, "pending future stalled", |r| {
                    r.poll(*future)
                })?;
                self.futures.remove(future);
            }
            Check::OutputFull => {
                self.until(
                    Invariant::Backpressure,
                    "output never reached actual queue capacity",
                    |r| {
                        let state = r.sessions[&id]
                            .buffer
                            .as_ref()
                            .unwrap()
                            .state
                            .lock()
                            .unwrap();
                        Ok(state.chunks.len() == super::super::OUTPUT_CHUNKS && !state.finished)
                    },
                )?;
                let session = self.sessions.get_mut(&id).unwrap();
                let state = session.buffer.as_ref().unwrap().state.lock().unwrap();
                let bytes: usize = state
                    .chunks
                    .iter()
                    .map(|event| match event {
                        ProcessOutput::Stdout(bytes) | ProcessOutput::Stderr(bytes) => bytes.len(),
                        _ => 0,
                    })
                    .sum();
                if bytes > super::super::OUTPUT_CHUNKS * super::super::OUTPUT_CHUNK_BYTES {
                    return Err(Failure::new(
                        Invariant::Backpressure,
                        self.step,
                        "output capacity exceeded",
                    ));
                }
                self.observations.push(Observation::QueueFull {
                    step: self.step,
                    session: id,
                    chunks: state.chunks.len(),
                    bytes,
                });
            }
            Check::InputBlocked { future } => {
                let capacity = self.sessions[&id]
                    .reports
                    .iter()
                    .find_map(|report| {
                        if let Report::Ready { capacity, .. } = report {
                            Some(*capacity)
                        } else {
                            None
                        }
                    })
                    .unwrap();
                let pending = &self.futures[future];
                let large =
                    matches!(&pending.kind, FutureKind::Write(bytes) if bytes.len() > capacity);
                if capacity == 0 || !large || self.poll(*future)? {
                    return Err(self.failure(
                        Invariant::Backpressure,
                        "gated native pipe did not block a write exceeding its measured capacity",
                    ));
                }
                self.observations.push(Observation::InputFull {
                    step: self.step,
                    session: id,
                    capacity,
                });
            }
            Check::Alive => {
                if self.sessions[&id]
                    .identity
                    .as_ref()
                    .is_none_or(|identity| identity.exited())
                {
                    return Err(self.failure(
                        Invariant::Isolation,
                        "independent blocked/gated session unexpectedly exited",
                    ));
                }
            }
            Check::StopSeen => self.until(
                Invariant::Termination,
                "fixture did not observe graceful signal",
                |r| {
                    Ok(r.sessions[&id]
                        .reports
                        .iter()
                        .any(|report| matches!(report, Report::StopSeen)))
                },
            )?,
            Check::NoEscalation => {
                let until = Instant::now() + Duration::from_millis(120);
                self.until(
                    Invariant::Termination,
                    "no-escalation observation stalled",
                    |r| {
                        if r.sessions[&id].identity.as_ref().unwrap().exited() {
                            return Err(r.failure(
                                Invariant::Termination,
                                "repeat stop replaced the first no-escalation request",
                            ));
                        }
                        Ok(Instant::now() >= until)
                    },
                )?;
            }
            Check::TerminalSize { size } => self.until(
                Invariant::FixtureReport,
                "native terminal resize not observed",
                |r| {
                    let actual = r.sessions[&id].reports.iter().find_map(|report| {
                        if let Report::Size { size } = report {
                            Some(size)
                        } else {
                            None
                        }
                    });
                    if let Some(actual) = actual {
                        if actual != size {
                            return Err(r.failure(
                                Invariant::FixtureReport,
                                format!("expected size {size:?}, actual {actual:?}"),
                            ));
                        }
                        return Ok(true);
                    }
                    Ok(false)
                },
            )?,
            Check::Finished => {
                self.until(
                    Invariant::Termination,
                    "owned process failed to finish independently of blocked I/O",
                    |r| {
                        let state = &r.sessions[&id];
                        Ok(state
                            .identity
                            .as_ref()
                            .is_some_and(fixture::Identity::exited)
                            && state
                                .buffer
                                .as_ref()
                                .is_none_or(|buffer| buffer.state.lock().unwrap().finished))
                    },
                )?;
                self.sessions.get_mut(&id).unwrap().closed = true;
            }
            Check::Complete => self.complete(id)?,
            Check::Joined => {
                self.until(Invariant::OwnerJoined, "owned workers did not join", |r| {
                    Ok(r.engine.handle().ownership_snapshot().blocking == 0)
                })?
            }
        }
        self.observations.push(Observation::Check {
            step: self.step,
            session: id,
            name: format!("{check:?}"),
        });
        Ok(())
    }
    fn execute(&mut self, step: &Step) -> Result<(), Failure> {
        match step {
            Step::CreateResources { resources } => {
                self.resources.insert(
                    *resources,
                    Resources {
                        actual: ProcessSpawnResources::new(),
                        expected: BTreeMap::new(),
                    },
                );
            }
            Step::CreateEndpoint { endpoint, payload } => {
                let bytes = payload.bytes();
                let path = self.directory.join(format!("endpoint-{}", endpoint.0));
                std::fs::write(&path, &bytes).unwrap();
                let file = std::fs::File::open(path).unwrap();
                self.endpoints.insert(*endpoint, (file.into(), bytes));
            }
            Step::AddDescriptor {
                resources,
                endpoint,
                target,
            } => {
                let (fd, bytes) = self.endpoints.remove(endpoint).unwrap();
                let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFD) };
                if flags & libc::FD_CLOEXEC == 0 {
                    return Err(self.failure(Invariant::ResourceRejection, "source lacks CLOEXEC"));
                }
                let resource = self.resources.get_mut(resources).unwrap();
                let invalid = *target < 3;
                let duplicate = resource.expected.contains_key(target);
                let result = resource.actual.add_descriptor(fd, *target);
                let correct = match &result {
                    Ok(()) => !invalid && !duplicate,
                    Err(ProcessResourceError::InvalidChildDescriptor(_)) => invalid,
                    Err(ProcessResourceError::DuplicateChildDescriptor(_)) => !invalid && duplicate,
                    _ => false,
                };
                if !correct {
                    return Err(self.failure(
                        Invariant::ResourceRejection,
                        format!("wrong descriptor result {result:?}"),
                    ));
                }
                if result.is_ok() {
                    resource.expected.insert(*target, bytes);
                }
                self.observations.push(Observation::Descriptor {
                    step: self.step,
                    target: *target,
                    result: format!("{result:?}"),
                });
            }
            Step::Spawn {
                session,
                mode,
                spec,
            } => self.spawn(*session, mode, spec)?,
            Step::BeginWrite {
                session,
                bytes,
                future,
            } => self.begin(*session, *future, FutureKind::Write(bytes.bytes())),
            Step::BeginClosePipe { session, future } => {
                self.begin(*session, *future, FutureKind::Close)
            }
            Step::BeginResize {
                session,
                size,
                future,
            } => self.begin(*session, *future, FutureKind::Resize(*size)),
            Step::BeginReceive { session, future } => {
                self.begin(*session, *future, FutureKind::Receive)
            }
            Step::Poll { future } => {
                self.poll(*future)?;
            }
            Step::DropFuture { future } => self.abandon(*future),
            Step::Stop { session, grace_ms } => self.command(*session, Some(*grace_ms))?,
            Step::Cancel { session } => self.command(*session, None)?,
            Step::DropInput { session } => {
                self.sessions[session].input.borrow_mut().take();
                self.sessions.get_mut(session).unwrap().closed = true;
            }
            Step::DropStream { session } => {
                self.sessions[session].stream.borrow_mut().take();
                self.sessions.get_mut(session).unwrap().owner_dropped = true;
            }
            Step::StopActorOwner { session } => {
                self.runtime
                    .stop_actor(self.sessions[session].actor.unwrap())
                    .map_err(|error| self.failure(Invariant::Termination, error.to_string()))?;
                self.sessions.get_mut(session).unwrap().owner_dropped = true;
            }
            Step::ReleaseFixtureGate { session, gate } => {
                let byte = match gate {
                    Gate::Input => b'I',
                    Gate::Exit => b'E',
                    Gate::Probe => b'P',
                };
                self.sessions
                    .get_mut(session)
                    .unwrap()
                    .control
                    .as_mut()
                    .unwrap()
                    .write_all(&[byte])
                    .map_err(|error| {
                        Failure::new(Invariant::FixtureReport, self.step, error.to_string())
                    })?;
                self.sessions
                    .get_mut(session)
                    .unwrap()
                    .released
                    .insert(*gate);
            }
            Step::DriveActors { budget } => {
                for _ in 0..*budget {
                    self.pump()?;
                }
            }
            Step::Observe { session, check } => self.observe(*session, check)?,
        }
        Ok(())
    }
}
impl Drop for Runner {
    fn drop(&mut self) {
        self.futures.clear();
        for state in self.sessions.values_mut() {
            state.input.borrow_mut().take();
            state.stream.borrow_mut().take();
            if let Some(actor) = state.actor {
                let _ = self.runtime.stop_actor(actor);
            }
        }
        for _ in 0..64 {
            self.host.tick();
        }
    }
}

// This pure oracle is also used by the known-bad-history regression. It consumes
// typed observations, not source text and not an alternate process implementation.
pub fn check_history(
    mode: &Mode,
    missing: bool,
    events: &[Event],
) -> Result<(), (Invariant, String)> {
    let mut started = 0;
    let mut terminal = 0;
    let mut ended = 0;
    for event in events {
        match event {
            Event::Started { pid } => {
                if *pid == 0 {
                    return Err((
                        Invariant::Lifecycle,
                        "Started reported an invalid native PID".into(),
                    ));
                }
                started += 1;
                if missing || started > 1 || (mode.stream() && terminal > 0) {
                    return Err((Invariant::Lifecycle, "unexpected/repeated Started".into()));
                }
            }
            Event::Stdout { .. } | Event::Stderr { .. }
                if mode.stream() && (started != 1 || terminal != 0 || ended != 0) =>
            {
                return Err((
                    Invariant::StreamOrder,
                    "bytes outside Started..terminal".into(),
                ));
            }
            Event::Exited { .. } => {
                terminal += 1;
                if missing || (mode.stream() && started != 1) {
                    return Err((
                        Invariant::Lifecycle,
                        "exit without successful startup".into(),
                    ));
                }
            }
            Event::SpawnFailed { .. } => {
                terminal += 1;
                if !missing || started != 0 {
                    return Err((Invariant::Lifecycle, "unexpected spawn failure".into()));
                }
            }
            Event::Error { error } => {
                return Err((
                    Invariant::Lifecycle,
                    format!("unexpected supervisor error: {error}"),
                ));
            }
            Event::End => {
                ended += 1;
                if terminal != 1 {
                    return Err((
                        Invariant::Lifecycle,
                        "stream ended without exactly one terminal".into(),
                    ));
                }
            }
            _ => {}
        }
        if terminal > 1 {
            return Err((
                Invariant::Lifecycle,
                "duplicate terminal observation".into(),
            ));
        }
        if mode.stream() && ended > 0 && !matches!(event, Event::End) {
            return Err((
                Invariant::StreamOrder,
                "observation after stream end".into(),
            ));
        }
    }
    Ok(())
}

pub fn run(case: &Case, directory: &Path) -> RunResult {
    if let Err(error) = case.validate() {
        return RunResult {
            failure: Some(Failure::new(Invariant::InvalidCase, 0, error)),
            observations: Vec::new(),
        };
    }
    let mut runner = Runner::new(case, directory);
    let mut failure = None;
    for (index, step) in case.steps.iter().enumerate() {
        runner.step = index;
        if let Err(error) = runner.execute(step) {
            failure = Some(error);
            break;
        }
        // Incremental evidence survives an external watchdog killing a wedged drop.
        std::fs::write(
            directory.join("observations.json"),
            serde_json::to_vec(&runner.observations).unwrap(),
        )
        .unwrap();
    }
    std::fs::write(
        directory.join("observations.json"),
        serde_json::to_vec(&runner.observations).unwrap(),
    )
    .unwrap();
    RunResult {
        failure,
        observations: std::mem::take(&mut runner.observations),
    }
}
