use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const VERSION: u32 = 1;
pub const MAX_WRITE: usize = 16 * 1024;
pub const BURST_MIN: usize = 64 * 4096 * 4 + 137;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SessionId(pub u8);
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ResourceId(pub u8);
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct EndpointId(pub u8);
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct FutureId(pub u8);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub sessions: usize,
    pub steps: usize,
    pub payload_bytes: usize,
    pub operation_ms: u64,
    pub wall_ms: u64,
    pub shrink_attempts: usize,
    pub shrink_ms: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            sessions: 4,
            steps: 512,
            payload_bytes: 2 * 1024 * 1024,
            operation_ms: 2500,
            wall_ms: 12000,
            shrink_attempts: 24,
            shrink_ms: 15000,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub version: u32,
    pub seed: u64,
    pub limits: Limits,
    pub steps: Vec<Step>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum Payload {
    Bytes { bytes: Vec<u8> },
    Pattern { seed: u64, len: usize },
}
impl Payload {
    pub fn len(&self) -> usize {
        match self {
            Self::Bytes { bytes } => bytes.len(),
            Self::Pattern { len, .. } => *len,
        }
    }
    pub fn bytes(&self) -> Vec<u8> {
        match self {
            Self::Bytes { bytes } => bytes.clone(),
            Self::Pattern { seed, len } => {
                let mut state = *seed | 1;
                (0..*len)
                    .map(|_| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        state as u8
                    })
                    .collect()
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Size {
    pub rows: u16,
    pub cols: u16,
}
impl Default for Size {
    fn default() -> Self {
        Self { rows: 25, cols: 90 }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum Mode {
    ActorNull,
    ActorPipe,
    ActorTerminal { size: Size },
    ActorResources { resources: ResourceId },
    StreamPipe,
    StreamTerminal { size: Size },
}
impl Mode {
    pub fn stream(&self) -> bool {
        matches!(self, Self::StreamPipe | Self::StreamTerminal { .. })
    }
    pub fn pipe(&self) -> bool {
        matches!(self, Self::ActorPipe | Self::StreamPipe)
    }
    pub fn terminal(&self) -> Option<Size> {
        match self {
            Self::ActorTerminal { size } | Self::StreamTerminal { size } => Some(*size),
            _ => None,
        }
    }
    pub fn input(&self) -> bool {
        self.pipe() || self.terminal().is_some()
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Termination {
    Normal,
    Ignore,
    Respond,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum Fixture {
    Echo,
    InteractiveEcho,
    GatedInput,
    Burst { payload: Payload },
    Exit,
    Termination { behavior: Termination },
    Report,
    Terminal { bytes: usize },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub fixture: Fixture,
    pub environment: String,
    pub cwd: bool,
    pub missing_executable: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Gate {
    Input,
    Exit,
    Probe,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum Check {
    Ready,
    Response,
    FutureReady { future: FutureId },
    OutputFull,
    InputBlocked { future: FutureId },
    Alive,
    StopSeen,
    NoEscalation,
    TerminalSize { size: Size },
    Finished,
    Complete,
    Joined,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", deny_unknown_fields)]
pub enum Step {
    CreateResources {
        resources: ResourceId,
    },
    CreateEndpoint {
        endpoint: EndpointId,
        payload: Payload,
    },
    AddDescriptor {
        resources: ResourceId,
        endpoint: EndpointId,
        target: i32,
    },
    Spawn {
        session: SessionId,
        mode: Mode,
        spec: Spec,
    },
    BeginWrite {
        session: SessionId,
        bytes: Payload,
        future: FutureId,
    },
    BeginClosePipe {
        session: SessionId,
        future: FutureId,
    },
    BeginReceive {
        session: SessionId,
        future: FutureId,
    },
    BeginResize {
        session: SessionId,
        size: Size,
        future: FutureId,
    },
    Stop {
        session: SessionId,
        grace_ms: Option<u64>,
    },
    Cancel {
        session: SessionId,
    },
    DropInput {
        session: SessionId,
    },
    DropStream {
        session: SessionId,
    },
    Poll {
        future: FutureId,
    },
    DropFuture {
        future: FutureId,
    },
    ReleaseFixtureGate {
        session: SessionId,
        gate: Gate,
    },
    DriveActors {
        budget: u16,
    },
    StopActorOwner {
        session: SessionId,
    },
    Observe {
        session: SessionId,
        check: Check,
    },
}

// Validation is a separate abstract interpreter. In particular Poll is NOT a
// completion barrier: only FutureReady or DropFuture releases the IR borrow.
struct State {
    mode: Mode,
    fixture: Fixture,
    input: bool,
    owner: bool,
    ready: bool,
    active_input: Option<FutureId>,
    active_receive: Option<FutureId>,
    gates: BTreeSet<Gate>,
    stop: Option<Option<u64>>,
    stopped_seen: bool,
    eof: bool,
    cancelled: bool,
    missing: bool,
}
struct FutureUse {
    owner: SessionId,
    receive: bool,
    close: bool,
    polled: bool,
    bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NaturalTermination {
    PipeEof,
    GatedInputEof,
    TerminalInput,
    ExitGate,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminationObligation {
    cancelled: bool,
    owner_dropped: bool,
    missing: bool,
    // Preserve first-stop semantics, not the incidental duration.
    stop_escalates: Option<bool>,
    natural: Option<NaturalTermination>,
}
impl TerminationObligation {
    fn required(&self) -> bool {
        self.cancelled
            || self.owner_dropped
            || self.missing
            || self.stop_escalates.is_some()
            || self.natural.is_some()
    }
}
impl State {
    fn termination(&self) -> TerminationObligation {
        let natural = match self.fixture {
            Fixture::Echo | Fixture::InteractiveEcho if self.eof => {
                Some(NaturalTermination::PipeEof)
            }
            Fixture::GatedInput
                if self.eof
                    && self.gates.contains(&Gate::Input)
                    && self.gates.contains(&Gate::Exit) =>
            {
                Some(NaturalTermination::GatedInputEof)
            }
            Fixture::Terminal { .. } if self.gates.contains(&Gate::Input) => {
                Some(NaturalTermination::TerminalInput)
            }
            Fixture::Termination { .. }
            | Fixture::Burst { .. }
            | Fixture::Exit
            | Fixture::Report
                if self.gates.contains(&Gate::Exit) =>
            {
                Some(NaturalTermination::ExitGate)
            }
            _ => None,
        };
        let stop_escalates = self
            .stop
            .filter(|grace| {
                !matches!(
                    self.fixture,
                    Fixture::Termination {
                        behavior: Termination::Ignore
                    }
                ) || grace.is_some()
            })
            .map(|grace| grace.is_some());
        TerminationObligation {
            cancelled: self.cancelled,
            owner_dropped: !self.owner,
            missing: self.missing,
            stop_escalates,
            natural,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompletionCheck {
    Finished,
    Complete,
    Joined,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionSignature {
    check: CompletionCheck,
    sessions: BTreeMap<SessionId, TerminationObligation>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailureSignature {
    pub invariant: Invariant,
    completion: Option<CompletionSignature>,
}
impl FailureSignature {
    pub fn reproduced(&self, case: &Case, replay: &RunResult) -> bool {
        replay
            .failure
            .as_ref()
            .is_some_and(|failure| case.failure_signature(failure) == *self)
    }
}
impl Case {
    pub fn validate(&self) -> Result<(), String> {
        self.analyze(self.steps.len()).map(|_| ())
    }
    // The same abstract state drives admission and semantic failure identity.
    // A failure's index locates its operation; it is never part of the identity.
    pub fn failure_signature(&self, failure: &Failure) -> FailureSignature {
        let completion = match self.steps.get(failure.step) {
            Some(Step::Observe { session, check })
                if matches!(
                    failure.invariant,
                    Invariant::Termination
                        | Invariant::Deadline
                        | Invariant::OwnerJoined
                        | Invariant::ExitStatus
                ) =>
            {
                let check = match check {
                    Check::Finished => Some(CompletionCheck::Finished),
                    Check::Complete => Some(CompletionCheck::Complete),
                    Check::Joined => Some(CompletionCheck::Joined),
                    _ => None,
                };
                check.and_then(|check| {
                    let states = self.analyze(failure.step).ok()?;
                    let sessions = states
                        .iter()
                        .filter(|(id, _)| check == CompletionCheck::Joined || *id == session)
                        .map(|(id, state)| (*id, state.termination()))
                        .collect();
                    Some(CompletionSignature { check, sessions })
                })
            }
            _ => None,
        };
        FailureSignature {
            invariant: failure.invariant.clone(),
            completion,
        }
    }
    fn analyze(&self, end: usize) -> Result<BTreeMap<SessionId, State>, String> {
        let l = &self.limits;
        if self.version != VERSION
            || !(1..=4).contains(&l.sessions)
            || l.steps > 512
            || self.steps.len() > l.steps
            || l.payload_bytes > 2 * 1024 * 1024
            || !(100..=5000).contains(&l.operation_ms)
            || !(1000..=20000).contains(&l.wall_ms)
            || l.shrink_attempts > 64
            || l.shrink_ms > 30000
        {
            return Err("unsupported version or excessive limits".into());
        }
        let mut states = BTreeMap::<SessionId, State>::new();
        let mut resources = BTreeSet::new();
        let mut endpoints = BTreeSet::new();
        let mut futures = BTreeMap::<FutureId, FutureUse>::new();
        let mut bytes = 0usize;
        let mut abandonments = 0;
        for (index, step) in self.steps.iter().take(end).enumerate() {
            let bad = || {
                format!("invalid reference, mode, bound or prerequisite at step {index}: {step:?}")
            };
            // Joined concerns the engine's workers, including other sessions.
            if matches!(
                step,
                Step::Observe {
                    check: Check::Joined,
                    ..
                }
            ) && states.values().any(|state| !state.termination().required())
            {
                return Err(bad());
            }
            match step {
                Step::CreateResources { resources: id } => {
                    if resources.len() >= 4 || !resources.insert(*id) {
                        return Err(bad());
                    }
                }
                Step::CreateEndpoint { endpoint, payload } => {
                    bytes = bytes.saturating_add(payload.len());
                    if endpoints.len() >= 8
                        || payload.len() > MAX_WRITE
                        || !endpoints.insert(*endpoint)
                    {
                        return Err(bad());
                    }
                }
                Step::AddDescriptor {
                    resources: id,
                    endpoint,
                    target,
                } => {
                    if !resources.contains(id)
                        || !endpoints.remove(endpoint)
                        || !(-1..=64).contains(target)
                    {
                        return Err(bad());
                    }
                }
                Step::Spawn {
                    session,
                    mode,
                    spec,
                } => {
                    if states.len() >= l.sessions
                        || states.contains_key(session)
                        || spec.environment.len() > 256
                        || spec.environment.contains('\0')
                    {
                        return Err(bad());
                    }
                    if let Mode::ActorResources { resources: id } = mode
                        && !resources.remove(id)
                    {
                        return Err(bad());
                    }
                    if let Some(size) = mode.terminal()
                        && (size.rows == 0 || size.cols == 0)
                    {
                        return Err(bad());
                    }
                    match &spec.fixture {
                        Fixture::Echo | Fixture::InteractiveEcho | Fixture::GatedInput
                            if !mode.pipe() =>
                        {
                            return Err(bad());
                        }
                        Fixture::Report
                            if !matches!(mode, Mode::ActorNull | Mode::ActorResources { .. }) =>
                        {
                            return Err(bad());
                        }
                        Fixture::Terminal { bytes: count }
                            if mode.terminal().is_none() || *count > MAX_WRITE =>
                        {
                            return Err(bad());
                        }
                        Fixture::Burst { payload } => {
                            if payload.len() < BURST_MIN {
                                return Err(bad());
                            }
                            bytes = bytes.saturating_add(payload.len());
                        }
                        _ => {}
                    }
                    states.insert(
                        *session,
                        State {
                            mode: mode.clone(),
                            fixture: spec.fixture.clone(),
                            input: mode.input(),
                            owner: true,
                            ready: false,
                            active_input: None,
                            active_receive: None,
                            gates: BTreeSet::new(),
                            stop: None,
                            stopped_seen: false,
                            eof: false,
                            cancelled: false,
                            missing: spec.missing_executable,
                        },
                    );
                }
                Step::Poll { future } => {
                    futures.get_mut(future).ok_or_else(bad)?.polled = true;
                }
                Step::DropFuture { future } => {
                    let pending = futures.remove(future).ok_or_else(bad)?;
                    let state = states.get_mut(&pending.owner).unwrap();
                    if pending.receive {
                        state.active_receive = None;
                    } else {
                        state.active_input = None;
                    }
                    state.eof |= pending.close && pending.polled;
                    abandonments += 1;
                    if abandonments > 3 {
                        return Err(bad());
                    }
                }
                Step::DriveActors { budget } => {
                    if *budget > 4096 {
                        return Err(bad());
                    }
                }
                other => {
                    let session = match other {
                        Step::BeginWrite { session, .. }
                        | Step::BeginClosePipe { session, .. }
                        | Step::BeginReceive { session, .. }
                        | Step::BeginResize { session, .. }
                        | Step::Stop { session, .. }
                        | Step::Cancel { session }
                        | Step::DropInput { session }
                        | Step::DropStream { session }
                        | Step::ReleaseFixtureGate { session, .. }
                        | Step::StopActorOwner { session }
                        | Step::Observe { session, .. } => session,
                        _ => unreachable!(),
                    };
                    let state = states.get_mut(session).ok_or_else(bad)?;
                    match other {
                        Step::BeginWrite { future, .. }
                        | Step::BeginClosePipe { future, .. }
                        | Step::BeginResize { future, .. } => {
                            if !state.input
                                || state.active_input.is_some()
                                || futures.contains_key(future)
                            {
                                return Err(bad());
                            }
                            match other {
                                Step::BeginWrite { bytes: payload, .. } => {
                                    bytes = bytes.saturating_add(payload.len());
                                    if payload.len() > MAX_WRITE + 1 {
                                        return Err(bad());
                                    }
                                }
                                Step::BeginClosePipe { .. } if !state.mode.pipe() => {
                                    return Err(bad());
                                }
                                Step::BeginResize { .. } if state.mode.terminal().is_none() => {
                                    return Err(bad());
                                }
                                _ => {}
                            }
                            state.active_input = Some(*future);
                            futures.insert(
                                *future,
                                FutureUse {
                                    owner: *session,
                                    receive: false,
                                    close: matches!(other, Step::BeginClosePipe { .. }),
                                    polled: false,
                                    bytes: if let Step::BeginWrite { bytes, .. } = other {
                                        bytes.len()
                                    } else {
                                        0
                                    },
                                },
                            );
                        }
                        Step::BeginReceive { future, .. } => {
                            if !state.mode.stream()
                                || !state.owner
                                || state.active_receive.is_some()
                                || futures.contains_key(future)
                            {
                                return Err(bad());
                            }
                            state.active_receive = Some(*future);
                            futures.insert(
                                *future,
                                FutureUse {
                                    owner: *session,
                                    receive: true,
                                    close: false,
                                    polled: false,
                                    bytes: 0,
                                },
                            );
                        }
                        Step::Stop { grace_ms, .. } => {
                            if !state.owner
                                || state.active_receive.is_some()
                                || grace_ms.is_some_and(|ms| ms > 10000)
                            {
                                return Err(bad());
                            }
                            if state.stop.is_none() {
                                state.stop = Some(*grace_ms);
                            }
                        }
                        Step::Cancel { .. } => {
                            if !state.owner || state.active_receive.is_some() {
                                return Err(bad());
                            }
                            state.cancelled = true;
                        }
                        Step::DropInput { .. } => {
                            if !state.input || state.active_input.is_some() {
                                return Err(bad());
                            }
                            state.input = false;
                            state.eof |= state.mode.pipe();
                        }
                        Step::DropStream { .. } => {
                            if !state.mode.stream()
                                || !state.owner
                                || state.active_receive.is_some()
                            {
                                return Err(bad());
                            }
                            state.owner = false;
                        }
                        Step::StopActorOwner { .. } => {
                            if state.mode.stream() || !state.owner {
                                return Err(bad());
                            }
                            state.owner = false;
                        }
                        Step::ReleaseFixtureGate { gate, .. } => {
                            if !state.ready || !state.owner || !state.gates.insert(*gate) {
                                return Err(bad());
                            }
                            let valid = match gate {
                                Gate::Input => matches!(
                                    state.fixture,
                                    Fixture::GatedInput | Fixture::Terminal { .. }
                                ),
                                Gate::Probe => matches!(state.fixture, Fixture::Terminal { .. }),
                                Gate::Exit => !matches!(
                                    state.fixture,
                                    Fixture::Echo
                                        | Fixture::InteractiveEcho
                                        | Fixture::Terminal { .. }
                                ),
                            };
                            if !valid {
                                return Err(bad());
                            }
                        }
                        Step::Observe { check, .. } => match check {
                            Check::Ready => {
                                if state.missing {
                                    return Err(bad());
                                }
                                state.ready = true;
                            }
                            Check::Response => {
                                if !state.ready
                                    || !state.input
                                    || state.eof
                                    || state.active_input.is_some()
                                    || state.active_receive.is_some()
                                    || !matches!(state.fixture, Fixture::InteractiveEcho)
                                {
                                    return Err(bad());
                                }
                            }
                            Check::FutureReady { future } => {
                                let pending = futures.remove(future).ok_or_else(bad)?;
                                if pending.owner != *session {
                                    return Err(bad());
                                }
                                if pending.receive {
                                    state.active_receive = None;
                                } else {
                                    state.active_input = None;
                                }
                                state.eof |= pending.close;
                            }
                            Check::OutputFull => {
                                if !state.ready
                                    || !state.owner
                                    || !state.mode.stream()
                                    || state.active_receive.is_some()
                                    || !matches!(state.fixture, Fixture::Burst { .. })
                                {
                                    return Err(bad());
                                }
                            }
                            Check::InputBlocked { future } => {
                                if !state.ready
                                    || state.gates.contains(&Gate::Input)
                                    || !matches!(
                                        state.fixture,
                                        Fixture::GatedInput | Fixture::Burst { .. }
                                    )
                                    || state.active_input != Some(*future)
                                    || futures
                                        .get(future)
                                        .is_none_or(|pending| pending.bytes <= 4096)
                                {
                                    return Err(bad());
                                }
                            }
                            Check::StopSeen => {
                                if !state.ready
                                    || state.stop.is_none()
                                    || !matches!(
                                        state.fixture,
                                        Fixture::Termination {
                                            behavior: Termination::Ignore | Termination::Respond
                                        }
                                    )
                                {
                                    return Err(bad());
                                }
                                state.stopped_seen = true;
                            }
                            Check::NoEscalation => {
                                if !state.stopped_seen || state.stop != Some(None) {
                                    return Err(bad());
                                }
                            }
                            Check::TerminalSize { size } => {
                                if !state.gates.contains(&Gate::Probe)
                                    || size.rows == 0
                                    || size.cols == 0
                                {
                                    return Err(bad());
                                }
                            }
                            Check::Complete => {
                                if state.active_receive.is_some() || !state.owner {
                                    return Err(bad());
                                }
                                if !state.termination().required() {
                                    return Err(bad());
                                }
                            }
                            Check::Finished => {
                                // This observes a native identity, unlike Complete's
                                // pre-readiness cancellation/spawn-failure path.
                                if !state.ready || !state.termination().required() {
                                    return Err(bad());
                                }
                            }
                            Check::Alive | Check::Joined => {}
                        },
                        _ => unreachable!(),
                    }
                }
            }
            if bytes > l.payload_bytes {
                return Err(bad());
            }
        }
        Ok(states)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Invariant {
    InvalidCase,
    SpawnAdmission,
    ResourceRejection,
    InputRejection,
    InputHistory,
    StreamOrder,
    OutputBytes,
    Lifecycle,
    ExitStatus,
    FixtureReport,
    Backpressure,
    Isolation,
    Termination,
    OwnerJoined,
    Deadline,
    WorkerCrash,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Failure {
    pub invariant: Invariant,
    pub step: usize,
    pub detail: String,
}
impl Failure {
    pub fn new(invariant: Invariant, step: usize, detail: impl Into<String>) -> Self {
        Self {
            invariant,
            step,
            detail: detail.into(),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Status {
    Code(i32),
    Signal(i32),
    Unknown,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "event")]
pub enum Event {
    Started { pid: u32 },
    Stdout { bytes: Vec<u8> },
    Stderr { bytes: Vec<u8> },
    Exited { status: Status },
    SpawnFailed { error: String },
    Error { error: String },
    End,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "observation")]
pub enum Observation {
    Output {
        step: usize,
        session: SessionId,
        event: Event,
    },
    Future {
        step: usize,
        future: FutureId,
        result: String,
    },
    Report {
        step: usize,
        session: SessionId,
        report: Report,
    },
    QueueFull {
        step: usize,
        session: SessionId,
        chunks: usize,
        bytes: usize,
    },
    AdmittedOutput {
        step: usize,
        session: SessionId,
        stdout: usize,
        stderr: usize,
    },
    InputFull {
        step: usize,
        session: SessionId,
        capacity: usize,
    },
    Check {
        step: usize,
        session: SessionId,
        name: String,
    },
    Descriptor {
        step: usize,
        target: i32,
        result: String,
    },
    Command {
        step: usize,
        session: SessionId,
        result: String,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "report")]
pub enum Report {
    Ready {
        pid: u32,
        capacity: usize,
        environment: String,
        cwd: String,
        descriptors: Vec<(i32, Vec<u8>)>,
        terminal: Option<Size>,
        tty: bool,
    },
    Input {
        bytes: Vec<u8>,
    },
    Size {
        size: Size,
    },
    StopSeen,
    Restored,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunResult {
    pub failure: Option<Failure>,
    pub observations: Vec<Observation>,
}
