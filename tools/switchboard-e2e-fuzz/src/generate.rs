use std::collections::{BTreeMap, BTreeSet};

use crate::case::*;

const MAX_CASES: usize = 256;
const MAX_STEPS: usize = 16_384;
const MAX_PAYLOAD: usize = 1024 * 1024;
const MAX_TEXT: usize = 4096;
// The fixed ExactStreams recipe already proves a 300001-byte single stream
// beyond the native 64 x 4096-byte capacity, sequentially. Generated fresh
// cases stay at protocol/process boundaries. The historical simultaneous-stream
// finding and its successful unchanged candidate replay are retained separately
// in corpus/large-stream; routine bounds are not evidence of its resolution.
const BOUNDARIES: [usize; 7] = [1, 4095, 4096, 4097, 16_383, 16_384, 16_385];

fn invalid(detail: impl Into<String>) -> Failure {
    Failure::new(FailureClass::Harness, "plan-admission", "model", detail)
}

struct Random(u64);
impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
        value ^ (value >> 31)
    }
}

pub fn scenario_coverage(scenario: Scenario) -> BTreeSet<Coverage> {
    use Coverage as C;
    use Scenario as S;
    match scenario {
        S::StartupOrders => [C::Startup, C::Recovery].into_iter().collect(),
        S::ExactStreams => [C::Pipes, C::Concurrency].into_iter().collect(),
        S::Terminal => [C::Terminal].into_iter().collect(),
        S::Eof => [C::Pipes].into_iter().collect(),
        S::PowerShell => [
            C::Startup,
            C::Recovery,
            C::Authority,
            C::Names,
            C::Pipes,
            C::SessionState,
            C::Backpressure,
            C::FailureIsolation,
            C::Ownership,
        ]
        .into_iter()
        .collect(),
        S::ClientDeath => [C::Ownership, C::FailureIsolation].into_iter().collect(),
        S::InputBackpressure | S::OutputBackpressure => {
            [C::Backpressure, C::FailureIsolation].into_iter().collect()
        }
        S::Pause | S::NodeFaults => [C::Recovery, C::FailureIsolation].into_iter().collect(),
        S::PersistentNames | S::ForgetName | S::DuplicateNames => [C::Names].into_iter().collect(),
        S::SessionState => [C::SessionState, C::Concurrency].into_iter().collect(),
        S::NoReplay => [C::NoReplay, C::Recovery].into_iter().collect(),
        S::Authority => [C::Authority].into_iter().collect(),
        S::InvalidIngress => [C::InvalidIngress].into_iter().collect(),
        S::ChildTree => [C::Ownership].into_iter().collect(),
    }
}

pub fn scenario_coverage_for_lane(scenario: Scenario, lane: Lane) -> BTreeSet<Coverage> {
    let mut coverage = scenario_coverage(scenario);
    if scenario == Scenario::Terminal && lane == Lane::Windows {
        coverage.insert(Coverage::Ownership);
    }
    coverage
}

pub fn scenario_supported(lane: Lane, scenario: Scenario) -> bool {
    match lane {
        Lane::Linux => scenario != Scenario::PowerShell,
        Lane::Wine => scenario == Scenario::PowerShell,
        Lane::Windows => scenario == Scenario::Terminal,
    }
}

fn nodes() -> Vec<Node> {
    ["operator", "alpha", "beta"]
        .into_iter()
        .enumerate()
        .map(|(id, name)| Node {
            id: id as u32,
            name: name.into(),
        })
        .collect()
}

struct Program {
    next: u32,
    previous: Option<u32>,
    steps: Vec<Step>,
}
impl Program {
    fn push(&mut self, action: Action) {
        let id = self.next;
        self.next += 1;
        self.steps.push(Step {
            id,
            requires: self.previous.into_iter().collect(),
            action,
        });
        self.previous = Some(id);
    }
    fn startup(&mut self, members_first: bool) {
        for node in if members_first { [1, 2, 0] } else { [0, 1, 2] } {
            self.push(Action::Start { node });
        }
        for node in [1, 2] {
            self.push(Action::Membership { node, alive: true });
        }
    }
    fn open(&mut self, session: u32, node: u32, named: bool) {
        self.push(Action::Open {
            session,
            node,
            selector: if named {
                Selector::Name(if node == 1 { "alpha" } else { "beta" }.into())
            } else {
                Selector::PublicId
            },
        });
    }
    fn hold(&mut self, session: u32, marker: &str, chunk: usize) {
        self.push(Action::Send {
            session,
            recipe: Recipe::Hold {
                marker: marker.into(),
            },
            chunk,
        });
        self.push(Action::Observe {
            session,
            stream: Stream::Stdout,
            marker: marker.into(),
        });
    }
    fn release(&mut self, session: u32, marker: &str) {
        self.push(Action::Send {
            session,
            recipe: Recipe::Release {
                text: "release".into(),
                exit: 0,
            },
            chunk: 3,
        });
        self.push(Action::Eof { session });
        self.push(Action::Expect {
            session,
            code: 0,
            stdout: Expected::Bytes(format!("{marker}\n").into_bytes()),
            stderr: Expected::Empty,
        });
    }
}

/// Materialize the entire replay program. Replay does not consult the generator version.
pub fn plan(seed: u64, steps: usize, profile: Profile, lane: Lane) -> Result<Plan, Failure> {
    if !(1..=64).contains(&steps) {
        return Err(invalid("requested case count must be 1..=64"));
    }
    if profile == Profile::Replay {
        return Err(invalid("replay requires a saved plan, not seed generation"));
    }
    let mut result = Plan {
        schema_version: SCHEMA_VERSION,
        generator_version: GENERATOR_VERSION,
        seed,
        profile,
        lane,
        limits: Limits::default(),
        cases: Vec::new(),
    };
    let mut program = Program {
        next: 1,
        previous: None,
        steps: Vec::new(),
    };
    if profile == Profile::Regression {
        use Scenario::*;
        let scenarios = [
            StartupOrders,
            ExactStreams,
            Terminal,
            Eof,
            ClientDeath,
            InputBackpressure,
            OutputBackpressure,
            Pause,
            NodeFaults,
            PersistentNames,
            ForgetName,
            DuplicateNames,
            SessionState,
            NoReplay,
            Authority,
            InvalidIngress,
            ChildTree,
        ];
        for scenario in scenarios {
            if !scenario_supported(lane, scenario) {
                continue;
            }
            program.push(Action::Fixed { scenario });
        }
        if lane == Lane::Wine {
            program.push(Action::Fixed {
                scenario: PowerShell,
            });
        }
        let required = program
            .steps
            .iter()
            .flat_map(|step| match step.action {
                Action::Fixed { scenario } => scenario_coverage_for_lane(scenario, lane),
                _ => BTreeSet::new(),
            })
            .collect();
        result.cases.push(Case {
            id: 1,
            requires: Vec::new(),
            nodes: nodes(),
            steps: std::mem::take(&mut program.steps),
            required,
            retained_sessions: BTreeSet::new(),
            baseline_nodes: if lane == Lane::Wine {
                [0, 1].into_iter().collect()
            } else {
                [0, 1, 2].into_iter().collect()
            },
        });
    }
    {
        let soak = profile == Profile::Soak;
        let mut random = Random(seed);
        for index in 0..steps {
            if !soak {
                program.previous = None;
            }
            if !soak || index == 0 {
                program.startup((index + (seed as usize & 1)) % 2 == 1);
            }
            let session = 1 + index as u32 * 4;
            let marker = format!("hold-{index}");
            let sibling = format!("sibling-{index}");
            if soak && index > 0 {
                // This session was created by the previous case: its surviving shell is
                // part of the state-producing prefix, not a reconstructed checkpoint.
                program.release(session - 1, &format!("retained-{}", index - 1));
                program.push(Action::Stop {
                    node: 0,
                    abrupt: false,
                });
                program.push(Action::Start { node: 0 });
                program.push(Action::Membership {
                    node: 1,
                    alive: true,
                });
                program.push(Action::Membership {
                    node: 2,
                    alive: true,
                });
            }
            program.open(session, 1, true);
            program.hold(session, &marker, 1);
            program.open(session + 1, 2, false);
            program.hold(session + 1, &sibling, 3);
            program.open(
                session + 2,
                if random.next() & 1 == 0 { 1 } else { 2 },
                false,
            );
            let length = BOUNDARIES[(random.next() % BOUNDARIES.len() as u64) as usize];
            // Keep routine campaigns at application buffer boundaries. The saved
            // corpus/one-byte-input stress case retains the large one-byte-write
            // workload and is replayed separately; these bounds are not its disposition.
            let chunk = if length.saturating_mul(4) > 16_384 {
                [4095, 4096, 4097, 16_383][(random.next() % 4) as usize]
            } else {
                BOUNDARIES[(random.next() % 7) as usize]
            };
            let offset = random.next() as u8;
            let exit = (random.next() % 128) as u8;
            program.push(Action::Send {
                session: session + 2,
                recipe: Recipe::Binary {
                    length,
                    offset,
                    exit,
                },
                chunk,
            });
            program.push(Action::Eof {
                session: session + 2,
            });
            program.push(Action::Expect {
                session: session + 2,
                code: i32::from(exit),
                stdout: Expected::Pattern {
                    length,
                    offset,
                    reverse: false,
                },
                stderr: Expected::Pattern {
                    length,
                    offset,
                    reverse: true,
                },
            });
            program.release(session, &marker);
            // A live sibling remains across a member restart. Recovery is proved by
            // fresh membership before a name-selected command can run.
            program.push(Action::Stop {
                node: 1,
                abrupt: random.next() & 1 == 1,
            });
            program.push(Action::Start { node: 1 });
            program.push(Action::Membership {
                node: 1,
                alive: true,
            });
            program.release(session + 1, &sibling);
            program.open(session + 3, 1, true);
            let retained = format!("retained-{index}");
            program.hold(session + 3, &retained, 4096);
            let retain = soak && index + 1 < steps;
            if !retain {
                program.release(session + 3, &retained);
            }
            // Forget is idempotent, but only fresh campaigns remove the persistent
            // name pin: soak deliberately carries it through operator restarts.
            if !soak {
                program.push(Action::Forget {
                    name: "alpha".into(),
                });
                program.push(Action::Forget {
                    name: "alpha".into(),
                });
            }
            result.cases.push(Case {
                id: result.cases.len() as u32 + 1,
                requires: if soak && index > 0 {
                    vec![index as u32]
                } else {
                    Vec::new()
                },
                nodes: nodes(),
                steps: std::mem::take(&mut program.steps),
                required: [
                    Coverage::Pipes,
                    Coverage::Concurrency,
                    Coverage::Names,
                    Coverage::Recovery,
                ]
                .into_iter()
                .collect(),
                retained_sessions: if retain {
                    [session + 3].into_iter().collect()
                } else {
                    BTreeSet::new()
                },
                baseline_nodes: [0, 1, 2].into_iter().collect(),
            });
        }
    }
    result.limits.case_seconds = 420;
    if lane == Lane::Wine {
        // A second Wine member may need to materialize a fresh prefix; Docker
        // create/start and the reserved resource cleanup are outside the short
        // native command cadence. Fixed PowerShell still uses the case deadline.
        result.limits.operation_seconds = 180;
        result.limits.cleanup_seconds = 120;
    }
    // The regression profile retains every fixed program and appends the requested
    // generated tail. Each fresh case has its own bounded fixture, so the legacy
    // fixed-only 480-second campaign is not a valid cap for a nonempty tail.
    result.limits.campaign_seconds = if profile == Profile::Regression {
        900
    } else {
        result.limits.case_seconds * result.cases.len() as u64 + result.limits.cleanup_seconds
    };
    result.limits.evidence_bytes += steps as u64 * 8 * 1024 * 1024;
    validate(&result)?;
    Ok(result)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NodeStatus {
    Stopped,
    Running,
    Paused,
}
struct NodeState {
    status: NodeStatus,
    last: Option<u32>,
    ready: Option<u32>,
    name: String,
    identity: u32,
}
struct SessionState {
    node: u32,
    last: u32,
    writable: bool,
    eof: bool,
    terminal: bool,
    lost: bool,
    observed: bool,
    held: bool,
    remote_check: bool,
}

fn bounded_text(text: &str, marker: bool) -> Result<(), Failure> {
    if text.len() > MAX_TEXT
        || text.contains('\0')
        || (marker && (text.is_empty() || text.contains(['\n', '\r'])))
    {
        return Err(invalid(
            "text is empty, contains invalid control bytes, or exceeds 4096 bytes",
        ));
    }
    Ok(())
}
fn name_valid(name: &str) -> Result<(), Failure> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(invalid(
            "names must be 1..=64 ASCII alphanumeric, '-' or '_' bytes",
        ));
    }
    Ok(())
}
fn recipe_valid(recipe: &Recipe, stream_limit: usize, operation: u64) -> Result<(), Failure> {
    match recipe {
        Recipe::Binary { length, .. } if *length > MAX_PAYLOAD || *length > stream_limit => Err(
            invalid("binary payload exceeds stream or payload allowance"),
        ),
        Recipe::Print { text, .. } => bounded_text(text, false),
        Recipe::Release { text, .. } => {
            bounded_text(text, false)?;
            if text.contains(['\r', '\n']) {
                return Err(invalid("release must contain exactly one input line"));
            }
            Ok(())
        }
        Recipe::Hold { marker }
        | Recipe::OutputFlood { marker }
        | Recipe::SideEffect { marker } => bounded_text(marker, true),
        Recipe::Quiet { marker, seconds } => {
            bounded_text(marker, true)?;
            if u64::from(*seconds) >= operation {
                return Err(invalid("quiet work exceeds operation allowance"));
            }
            Ok(())
        }
        Recipe::SetState { value } => bounded_text(value, false),
        Recipe::CheckState { value: Some(value) } => bounded_text(value, false),
        _ => Ok(()),
    }
}
fn expected_valid(expected: &Expected, stream_limit: usize) -> Result<(), Failure> {
    match expected {
        Expected::Bytes(bytes) if bytes.len() > stream_limit || bytes.len() > MAX_PAYLOAD => {
            Err(invalid("expected bytes exceed payload allowance"))
        }
        Expected::Pattern { length, .. } if *length > stream_limit || *length > MAX_PAYLOAD => {
            Err(invalid("expected pattern exceeds payload allowance"))
        }
        Expected::Contains(text) => bounded_text(text, true),
        _ => Ok(()),
    }
}

struct EvidenceSize {
    bytes: u64,
    limit: u64,
}
impl std::io::Write for EvidenceSize {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let next = self.bytes.saturating_add(bytes.len() as u64);
        if next > self.limit {
            return Err(std::io::Error::other("plan exceeds evidence allowance"));
        }
        self.bytes = next;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Admission is independent of executable discovery and must run before any fixture starts.
pub fn validate(plan: &Plan) -> Result<(), Failure> {
    if plan.schema_version != SCHEMA_VERSION {
        return Err(invalid("unsupported schema version"));
    }
    // generator_version is provenance, not a replay compatibility gate.
    if plan.cases.is_empty() || plan.cases.len() > MAX_CASES {
        return Err(invalid("case count outside 1..=256"));
    }
    let limits = &plan.limits;
    if limits.operation_seconds < 45
        || limits.operation_seconds > 600
        || limits.case_seconds < limits.operation_seconds
        || limits.case_seconds > 7200
        || limits.cleanup_seconds < 20
        || limits.cleanup_seconds > 600
        || limits.campaign_seconds < limits.case_seconds.saturating_add(limits.cleanup_seconds)
        || limits.campaign_seconds > 604_800
        || limits.evidence_bytes < 1024 * 1024
        || limits.evidence_bytes > 4 * 1024 * 1024 * 1024
        || limits.stream_bytes < 4096
        || limits.stream_bytes > 64 * 1024 * 1024
        || limits.max_processes < 16
        || limits.max_processes > 512
    {
        return Err(invalid(
            "resource/deadline limits outside bounded admissible range",
        ));
    }
    let total_steps: usize = plan.cases.iter().map(|case| case.steps.len()).sum();
    if total_steps > MAX_STEPS {
        return Err(invalid("too many steps"));
    }
    let mut evidence_size = EvidenceSize {
        bytes: total_steps as u64 * 1024,
        limit: limits.evidence_bytes,
    };
    serde_json::to_writer(&mut evidence_size, plan).map_err(|error| invalid(error.to_string()))?;
    let plan_bytes = evidence_size.bytes - total_steps as u64 * 1024;
    if plan_bytes > crate::evidence::PLAN_LIMIT {
        return Err(invalid("materialized plan exceeds saved-plan byte limit"));
    }
    let mut payload_allowance = 0_u64;
    let mut cases_seen = BTreeSet::new();
    // Dense ancestry bitsets bound admission memory to ~16 MiB at MAX_STEPS.
    let mut ancestors: BTreeMap<u32, (usize, Vec<u64>)> = BTreeMap::new();
    let mut step_cases = BTreeMap::new();
    let mut case_ancestors: BTreeMap<u32, BTreeSet<u32>> = BTreeMap::new();
    let mut nodes_state: BTreeMap<u32, NodeState> = BTreeMap::new();
    let mut sessions: BTreeMap<u32, SessionState> = BTreeMap::new();
    let mut pins: BTreeMap<String, (Option<(u32, u32)>, u32)> = BTreeMap::new();
    let mut prior_case = None;
    let mut campaign_floor = limits.cleanup_seconds + limits.operation_seconds;
    let retained = plan.retains_fixture();
    for case in &plan.cases {
        if !cases_seen.insert(case.id) || case.steps.is_empty() {
            return Err(invalid("duplicate case ID or empty case"));
        }
        let mut history = BTreeSet::new();
        for dependency in &case.requires {
            let inherited = case_ancestors
                .get(dependency)
                .ok_or_else(|| invalid("missing or forward case dependency"))?;
            history.insert(*dependency);
            history.extend(inherited.iter().copied());
        }
        if case.requires.len() != case.requires.iter().collect::<BTreeSet<_>>().len() {
            return Err(invalid("duplicate case dependency"));
        }
        if retained {
            if let Some(previous) = prior_case
                && !history.contains(&previous)
            {
                return Err(invalid(
                    "retained case omits its state-producing predecessor",
                ));
            }
        } else {
            if !case.requires.is_empty() {
                return Err(invalid("fresh case has retained-history dependencies"));
            }
            nodes_state.clear();
            sessions.clear();
            pins.clear();
        }
        if case.nodes.len() < 2 || case.nodes.len() > 8 {
            return Err(invalid("node count outside 2..=8"));
        }
        let mut declared = BTreeSet::new();
        for node in &case.nodes {
            name_valid(&node.name)?;
            if !declared.insert(node.id) {
                return Err(invalid("duplicate node ID"));
            }
            if let Some(existing) = nodes_state.get(&node.id) {
                if existing.name != node.name {
                    return Err(invalid(
                        "retained node declaration does not match persisted name",
                    ));
                }
            } else {
                if retained && prior_case.is_some() {
                    return Err(invalid(
                        "retained history cannot introduce undeclared initial identities",
                    ));
                }
                nodes_state.insert(
                    node.id,
                    NodeState {
                        status: NodeStatus::Stopped,
                        last: None,
                        ready: None,
                        name: node.name.clone(),
                        identity: 0,
                    },
                );
            }
        }
        if !declared.contains(&0) || declared.len() != nodes_state.len() {
            return Err(invalid(
                "operator missing or retained node silently removed",
            ));
        }
        if declared.len() * 2 + 4 > limits.max_processes {
            return Err(invalid("node baseline exceeds process allowance"));
        }
        let mut potential = BTreeSet::new();
        let mut fixed = false;
        let mut case_floor = 0_u64;
        for step in &case.steps {
            let admitted = (|| -> Result<(), Failure> {
                if ancestors.contains_key(&step.id) {
                    return Err(invalid("duplicate step ID"));
                }
                let ordinal = ancestors.len();
                let mut parents = vec![0_u64; (ordinal + 1).div_ceil(64)];
                for dependency in &step.requires {
                    let (index, inherited) = ancestors
                        .get(dependency)
                        .ok_or_else(|| invalid("missing or forward step dependency"))?;
                    let owner = step_cases[dependency];
                    if owner != case.id && !history.contains(&owner) {
                        return Err(invalid("cross-case step lacks retained-history dependency"));
                    }
                    parents[index / 64] |= 1 << (index % 64);
                    for (target, source) in parents.iter_mut().zip(inherited) {
                        *target |= source;
                    }
                }
                if step.requires.len() != step.requires.iter().collect::<BTreeSet<_>>().len() {
                    return Err(invalid("duplicate step dependency"));
                }
                let need = |id: Option<u32>| -> Result<(), Failure> {
                    if id.is_some_and(|id| {
                        let index = ancestors[&id].0;
                        parents[index / 64] & (1 << (index % 64)) == 0
                    }) {
                        Err(invalid(
                            "action omits a transitive state-producing prerequisite",
                        ))
                    } else {
                        Ok(())
                    }
                };
                if fixed && !matches!(step.action, Action::Fixed { .. }) {
                    return Err(invalid("explicit action follows an opaque fixed recipe"));
                }
                if matches!(step.action, Action::Backpressure { .. }) && plan.lane != Lane::Linux
                    || matches!(step.action, Action::RemoteGone { .. })
                        && plan.lane == Lane::Windows
                {
                    return Err(Failure::new(
                        FailureClass::Unsupported,
                        "lane-capability",
                        "model",
                        "typed action unsupported in selected lane",
                    ));
                }
                // Real receive-liveness tests need their protocol window. Do not
                // multiply every fast action by its worst-case timeout, but reserve
                // known quiet/fault work plus one operation of scheduling headroom.
                case_floor += match &step.action {
                    Action::Fixed {
                        scenario: Scenario::NodeFaults,
                    } => 140,
                    Action::Fixed {
                        scenario: Scenario::Pause,
                    }
                    | Action::Pause { .. } => 35,
                    Action::Fixed {
                        scenario: Scenario::PowerShell,
                    } => 70,
                    Action::Send {
                        recipe: Recipe::Quiet { seconds, .. },
                        ..
                    } => u64::from(*seconds),
                    Action::Stop { node, abrupt: true }
                        if sessions.values().any(|session| {
                            !session.terminal && (*node == 0 || session.node == *node)
                        }) =>
                    {
                        35
                    }
                    _ => 0,
                };
                match &step.action {
                    Action::Fixed { scenario } => {
                        if declared.len() != 3 || !declared.contains(&1) || !declared.contains(&2) {
                            return Err(invalid(
                                "fixed recipes require exactly logical nodes 0, 1, 2",
                            ));
                        }
                        if !sessions.is_empty()
                            || nodes_state.values().any(|node| node.last.is_some()) && !fixed
                        {
                            return Err(invalid(
                                "fixed recipe cannot share explicit application state",
                            ));
                        }
                        if !scenario_supported(plan.lane, *scenario) {
                            return Err(Failure::new(
                                FailureClass::Unsupported,
                                "lane-capability",
                                "model",
                                "fixed scenario unsupported in selected lane",
                            ));
                        }
                        fixed = true;
                        potential.extend(scenario_coverage_for_lane(*scenario, plan.lane));
                        for (id, node) in &mut nodes_state {
                            node.status = if *scenario == Scenario::PowerShell && *id == 2 {
                                NodeStatus::Stopped
                            } else {
                                NodeStatus::Running
                            };
                        }
                    }
                    Action::Start { node }
                    | Action::Stop { node, .. }
                    | Action::Pause { node }
                    | Action::Resume { node }
                    | Action::Rename { node, .. }
                    | Action::ReplaceIdentity { node } => {
                        if fixed {
                            return Err(invalid("explicit action follows an opaque fixed recipe"));
                        }
                        let state = nodes_state
                            .get_mut(node)
                            .ok_or_else(|| invalid("unknown node"))?;
                        need(state.last)?;
                        match &step.action {
                            Action::Start { .. } => {
                                if state.status != NodeStatus::Stopped {
                                    return Err(invalid("starting a live node"));
                                }
                                state.status = NodeStatus::Running;
                            }
                            Action::Stop { .. } => {
                                if state.status == NodeStatus::Stopped {
                                    return Err(invalid("stopping a stopped node"));
                                }
                                state.status = NodeStatus::Stopped;
                                for session in sessions.values_mut().filter(|session| {
                                    !session.terminal && (*node == 0 || session.node == *node)
                                }) {
                                    need(Some(session.last))?;
                                    session.lost = true;
                                    session.writable = false;
                                    session.last = step.id;
                                }
                            }
                            Action::Pause { .. } => {
                                if state.status != NodeStatus::Running {
                                    return Err(invalid("pausing a non-running node"));
                                }
                                state.status = NodeStatus::Paused;
                            }
                            Action::Resume { .. } => {
                                if state.status != NodeStatus::Paused {
                                    return Err(invalid("resuming a non-paused node"));
                                }
                                state.status = NodeStatus::Running;
                            }
                            Action::Rename { name, .. } => {
                                if state.status != NodeStatus::Stopped {
                                    return Err(invalid("rename requires a stopped node"));
                                }
                                name_valid(name)?;
                                state.name.clone_from(name);
                            }
                            Action::ReplaceIdentity { .. } => {
                                if *node == 0 || state.status != NodeStatus::Stopped {
                                    return Err(invalid(
                                        "identity replacement requires a stopped member",
                                    ));
                                }
                                state.identity += 1;
                            }
                            _ => unreachable!(),
                        }
                        state.last = Some(step.id);
                        state.ready = None;
                        if *node == 0 {
                            for member in nodes_state.values_mut() {
                                member.ready = None;
                            }
                        }
                    }
                    Action::Membership { node, alive } => {
                        let operator = nodes_state
                            .get(&0)
                            .ok_or_else(|| invalid("operator missing"))?;
                        if operator.status != NodeStatus::Running || *node == 0 {
                            return Err(invalid(
                                "membership requires running operator and member target",
                            ));
                        }
                        need(operator.last)?;
                        let state = nodes_state
                            .get_mut(node)
                            .ok_or_else(|| invalid("unknown membership node"))?;
                        need(state.last)?;
                        if *alive != (state.status == NodeStatus::Running) {
                            return Err(invalid("membership contradicts node state"));
                        }
                        state.ready = if *alive { Some(step.id) } else { None };
                        if *alive {
                            potential.extend([Coverage::Startup, Coverage::Recovery]);
                        }
                    }
                    Action::Open {
                        session,
                        node,
                        selector,
                    } => {
                        if fixed || sessions.contains_key(session) || *node == 0 {
                            return Err(invalid("invalid or reused session ID/member"));
                        }
                        let operator = &nodes_state[&0];
                        let target = nodes_state
                            .get(node)
                            .ok_or_else(|| invalid("unknown session node"))?;
                        if operator.status != NodeStatus::Running
                            || target.status != NodeStatus::Running
                            || target.ready.is_none()
                        {
                            return Err(invalid(
                                "open requires live operator/member and fresh membership",
                            ));
                        }
                        need(operator.last)?;
                        need(target.last)?;
                        need(target.ready)?;
                        if let Selector::Name(name) = selector {
                            name_valid(name)?;
                            let pinned = if let Some((pin, producer)) = pins.get(name) {
                                need(Some(*producer))?;
                                *pin
                            } else {
                                None
                            };
                            if let Some((pinned_node, identity)) = pinned {
                                if pinned_node != *node || identity != target.identity {
                                    return Err(invalid(
                                        "name selector contradicts persistent identity pin",
                                    ));
                                }
                            } else {
                                if target.name != *name
                                    || nodes_state
                                        .values()
                                        .filter(|node| {
                                            node.name == *name && node.status == NodeStatus::Running
                                        })
                                        .count()
                                        != 1
                                {
                                    return Err(invalid(
                                        "successful name open is unknown or ambiguous",
                                    ));
                                }
                                pins.insert(
                                    name.clone(),
                                    (Some((*node, target.identity)), step.id),
                                );
                            }
                            potential.insert(Coverage::Names);
                        }
                        if sessions
                            .values()
                            .filter(|session| !session.terminal)
                            .count()
                            >= 16
                            || declared.len() * 2
                                + sessions
                                    .values()
                                    .filter(|session| !session.terminal)
                                    .count()
                                    * 3
                                + 7
                                > limits.max_processes
                        {
                            return Err(invalid("session process allowance exhausted"));
                        }
                        sessions.insert(
                            *session,
                            SessionState {
                                node: *node,
                                last: step.id,
                                writable: true,
                                terminal: false,
                                lost: false,
                                observed: false,
                                held: false,
                                remote_check: false,
                                eof: false,
                            },
                        );
                    }
                    Action::Forget { name } => {
                        name_valid(name)?;
                        let operator = &nodes_state[&0];
                        if operator.status != NodeStatus::Running {
                            return Err(invalid("forget requires running operator"));
                        }
                        need(operator.last)?;
                        if let Some((_, producer)) = pins.get(name) {
                            need(Some(*producer))?;
                        }
                        pins.insert(name.clone(), (None, step.id));
                        potential.insert(Coverage::Names);
                    }
                    Action::Send { session, .. }
                    | Action::Observe { session, .. }
                    | Action::Eof { session }
                    | Action::Expect { session, .. }
                    | Action::Cancel { session, .. }
                    | Action::RemoteGone { session }
                    | Action::Backpressure { session, .. } => {
                        if plan.lane == Lane::Wine
                            && matches!(step.action, Action::RemoteGone { .. })
                        {
                            let target = sessions
                                .get(session)
                                .ok_or_else(|| invalid("session used before open"))?;
                            if sessions.iter().any(|(id, sibling)| {
                                id != session && sibling.node == target.node && !sibling.terminal
                            }) {
                                return Err(Failure::new(
                                    FailureClass::Unsupported,
                                    "lane-capability",
                                    "model",
                                    "Wine remote ownership proof requires no same-node sibling",
                                ));
                            }
                        }
                        let active_observed = sessions
                            .values()
                            .filter(|session| !session.terminal && session.observed)
                            .count();
                        let state = sessions
                            .get_mut(session)
                            .ok_or_else(|| invalid("session used before open"))?;
                        need(Some(state.last))?;
                        if state.terminal && !matches!(step.action, Action::RemoteGone { .. }) {
                            return Err(invalid("action after session termination"));
                        }
                        match &step.action {
                            Action::Send { recipe, chunk, .. } => {
                                if !state.writable || state.lost {
                                    return Err(invalid(
                                        "send after EOF, exit recipe, or daemon death",
                                    ));
                                }
                                let target = &nodes_state[&state.node];
                                if target.status != NodeStatus::Running
                                    || target.ready.is_none()
                                    || nodes_state[&0].status != NodeStatus::Running
                                {
                                    return Err(invalid(
                                        "send requires available node and fresh membership",
                                    ));
                                }
                                need(target.last)?;
                                need(target.ready)?;
                                need(nodes_state[&0].last)?;
                                if *chunk == 0 || *chunk > 65_536 {
                                    return Err(invalid("chunk size outside 1..=65536"));
                                }
                                recipe_valid(
                                    recipe,
                                    limits.stream_bytes,
                                    limits.operation_seconds,
                                )?;
                                if let Recipe::Binary { length, .. } = recipe {
                                    payload_allowance =
                                        payload_allowance.saturating_add(*length as u64 * 14);
                                    if payload_allowance.saturating_add(evidence_size.bytes)
                                        > limits.evidence_bytes
                                    {
                                        return Err(invalid(
                                            "payload captures exceed evidence allowance",
                                        ));
                                    }
                                }
                                if state.held && !matches!(recipe, Recipe::Release { .. }) {
                                    return Err(invalid(
                                        "held shell requires release before another recipe",
                                    ));
                                }
                                match recipe {
                                    Recipe::Hold { .. } => state.held = true,
                                    Recipe::Release { .. } => {
                                        if !state.held {
                                            return Err(invalid("release without a held shell"));
                                        }
                                        state.held = false;
                                        state.writable = false;
                                    }
                                    Recipe::Binary { .. } | Recipe::Print { exit: Some(_), .. } => {
                                        state.writable = false
                                    }
                                    Recipe::SetState { .. } | Recipe::CheckState { .. } => {
                                        potential.insert(Coverage::SessionState);
                                    }
                                    _ => {}
                                }
                            }
                            Action::Observe { stream, marker, .. } => {
                                if state.lost || *stream == Stream::Stdin {
                                    return Err(invalid("observation requires live output stream"));
                                }
                                bounded_text(marker, true)?;
                                if !state.observed && active_observed > 0 {
                                    potential.insert(Coverage::Concurrency);
                                }
                                state.observed = true;
                            }
                            Action::Eof { .. } => {
                                if state.lost || state.eof {
                                    return Err(invalid("EOF after daemon death or repeated EOF"));
                                }
                                state.writable = false;
                                state.eof = true;
                            }
                            Action::Expect {
                                code,
                                stdout,
                                stderr,
                                ..
                            } => {
                                if !(0..=255).contains(code) || (state.lost && *code != 1) {
                                    return Err(invalid(
                                        "invalid expected exit status for session state",
                                    ));
                                }
                                if state.writable {
                                    return Err(invalid(
                                        "expect lacks EOF or exit-producing recipe",
                                    ));
                                }
                                expected_valid(stdout, limits.stream_bytes)?;
                                expected_valid(stderr, limits.stream_bytes)?;
                                state.terminal = true;
                                potential.insert(Coverage::Pipes);
                            }
                            Action::Cancel { .. } => {
                                state.terminal = true;
                                state.writable = false;
                                potential.insert(Coverage::FailureIsolation);
                            }
                            Action::RemoteGone { .. } => {
                                if !state.terminal || state.remote_check || !state.observed {
                                    return Err(invalid(
                                        "remote-gone requires observed ownership and completed termination",
                                    ));
                                }
                                state.remote_check = true;
                                potential.insert(Coverage::Ownership);
                            }
                            Action::Backpressure { direction, .. } => {
                                if state.lost || !state.observed || *direction == Stream::Stderr {
                                    return Err(invalid(
                                        "backpressure requires a live observed session and supported direction",
                                    ));
                                }
                                potential.insert(Coverage::Backpressure);
                            }
                            _ => unreachable!(),
                        }
                        state.last = step.id;
                    }
                }
                ancestors.insert(step.id, (ordinal, parents));
                step_cases.insert(step.id, case.id);
                Ok(())
            })();
            admitted.map_err(|failure| failure.at(case.id, step.id))?;
        }
        let live_nodes: BTreeSet<_> = nodes_state
            .iter()
            .filter_map(|(id, node)| (node.status == NodeStatus::Running).then_some(*id))
            .collect();
        if live_nodes != case.baseline_nodes
            || nodes_state
                .values()
                .any(|node| node.status == NodeStatus::Paused)
        {
            return Err(invalid(
                "case boundary disagrees with declared running daemon baseline",
            ));
        }
        let live_sessions: BTreeSet<_> = sessions
            .iter()
            .filter_map(|(id, session)| (!session.terminal).then_some(*id))
            .collect();
        if live_sessions != case.retained_sessions
            || (!retained && !case.retained_sessions.is_empty())
        {
            return Err(invalid(
                "case boundary disagrees with declared retained sessions",
            ));
        }
        if sessions
            .values()
            .any(|session| !session.terminal && (session.lost || session.eof || !session.writable))
        {
            return Err(invalid("retained session is not a healthy open shell"));
        }
        if !case.required.is_subset(&potential) {
            return Err(invalid(
                "required coverage lacks a supporting action/barrier",
            ));
        }
        if case_floor + limits.operation_seconds > limits.case_seconds {
            return Err(invalid(
                "case deadline cannot accommodate required quiet/liveness windows",
            ));
        }
        campaign_floor += case_floor;
        case_ancestors.insert(case.id, history);
        prior_case = Some(case.id);
    }
    if campaign_floor > limits.campaign_seconds {
        return Err(invalid(
            "campaign deadline cannot accommodate required liveness and cleanup windows",
        ));
    }
    if sessions.values().any(|session| !session.terminal) {
        return Err(invalid("final case leaves retained sessions undischarged"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_replay_and_selected_dependencies_keep_the_original_fixture_history() {
        for lane in [Lane::Linux, Lane::Wine, Lane::Windows] {
            let mut saved = plan(8, 2, Profile::Soak, lane).unwrap();
            saved.profile = Profile::Replay;
            assert!(saved.retains_fixture());
            validate(&saved).unwrap();
            let selected = saved.select_case(saved.cases[1].id).unwrap();
            assert_eq!(selected, saved);
            assert!(!selected.cases[0].retained_sessions.is_empty());
            validate(&selected).unwrap();
            let mut missing = selected.clone();
            missing.cases.remove(0);
            assert!(validate(&missing).is_err());

            let mut fresh = plan(8, 2, Profile::Generated, lane).unwrap();
            fresh.profile = Profile::Replay;
            assert!(!fresh.retains_fixture());
            let selected = fresh.select_case(fresh.cases[1].id).unwrap();
            assert_eq!(selected.cases.len(), 1);
            assert!(!selected.retains_fixture());
            validate(&selected).unwrap();
        }
    }

    #[test]
    fn seeded_program_is_replayable_and_actually_overlaps() {
        let first = plan(0, 3, Profile::Generated, Lane::Linux).unwrap();
        assert_eq!(first, plan(0, 3, Profile::Generated, Lane::Linux).unwrap());
        assert_ne!(first, plan(1, 3, Profile::Generated, Lane::Linux).unwrap());
        let mut open = BTreeSet::new();
        let mut maximum = 0;
        for step in &first.cases[0].steps {
            match step.action {
                Action::Open { session, .. } => {
                    open.insert(session);
                    maximum = maximum.max(open.len());
                }
                Action::Expect { session, .. } | Action::Cancel { session, .. } => {
                    open.remove(&session);
                }
                _ => {}
            }
        }
        assert!(maximum >= 3);
        let starts: Vec<_> = first
            .cases
            .iter()
            .map(|case| match case.steps[0].action {
                Action::Start { node } => node,
                _ => panic!("missing startup"),
            })
            .collect();
        assert!(starts.contains(&0) && starts.contains(&1));
    }

    #[test]
    fn large_shell_payloads_use_bounded_transport_chunks() {
        for seed in 0..16 {
            let saved = plan(seed, 1, Profile::Generated, Lane::Linux).unwrap();
            for step in &saved.cases[0].steps {
                if let Action::Send {
                    recipe: Recipe::Binary { length, .. },
                    chunk,
                    ..
                } = step.action
                    && length.saturating_mul(4) > 16_384
                {
                    assert!(
                        chunk >= 4095,
                        "seed {seed}: {length}-byte command fragmented into {chunk}-byte writes"
                    );
                }
            }
        }
    }

    #[test]
    fn admission_rejects_missing_semantic_prerequisite() {
        let mut saved = plan(3, 1, Profile::Generated, Lane::Linux).unwrap();
        let step = saved.cases[0]
            .steps
            .iter_mut()
            .find(|step| matches!(step.action, Action::Open { .. }))
            .unwrap();
        step.requires.clear();
        assert_eq!(validate(&saved).unwrap_err().invariant, "plan-admission");
    }

    #[test]
    fn admission_rejects_use_before_open_and_effect_after_eof() {
        let mut saved = plan(3, 1, Profile::Generated, Lane::Linux).unwrap();
        let step = saved.cases[0]
            .steps
            .iter_mut()
            .find(|step| matches!(step.action, Action::Send { .. }))
            .unwrap();
        if let Action::Send { session, .. } = &mut step.action {
            *session = 999;
        }
        assert!(validate(&saved).is_err());
        let mut saved = plan(3, 1, Profile::Generated, Lane::Linux).unwrap();
        let step = saved.cases[0]
            .steps
            .iter_mut()
            .find(|step| matches!(step.action, Action::Expect { .. }))
            .unwrap();
        let Action::Expect { session, .. } = step.action else {
            unreachable!()
        };
        step.action = Action::Send {
            session,
            recipe: Recipe::Print {
                text: "late".into(),
                stderr: false,
                exit: None,
                newline: true,
            },
            chunk: 1,
        };
        assert!(validate(&saved).is_err());
    }

    #[test]
    fn admission_is_generator_version_independent_but_schema_strict() {
        let mut saved = plan(8, 1, Profile::Generated, Lane::Linux).unwrap();
        saved.generator_version = u32::MAX;
        saved.profile = Profile::Replay;
        assert!(validate(&saved).is_ok());
        saved.schema_version = SCHEMA_VERSION + 1;
        assert!(validate(&saved).is_err());
    }

    #[test]
    fn soak_declares_and_preserves_state_producing_history() {
        let saved = plan(8, 3, Profile::Soak, Lane::Linux).unwrap();
        assert_eq!(saved.cases[1].requires, vec![saved.cases[0].id]);
        assert_eq!(saved.cases[0].retained_sessions.len(), 1);
        assert!(saved.cases.last().unwrap().retained_sessions.is_empty());
        let mut incomplete = saved.clone();
        incomplete.cases[1].requires.clear();
        assert!(validate(&incomplete).is_err());
        incomplete = saved;
        incomplete.cases[0].baseline_nodes.remove(&2);
        assert!(validate(&incomplete).is_err());
    }

    #[test]
    fn resource_and_lane_admission_precedes_execution() {
        let mut saved = plan(1, 1, Profile::Generated, Lane::Linux).unwrap();
        saved.limits.operation_seconds = 1;
        assert!(validate(&saved).is_err());
        let mut saved = plan(1, 1, Profile::Regression, Lane::Linux).unwrap();
        saved.lane = Lane::Wine;
        assert_eq!(
            validate(&saved).unwrap_err().class,
            FailureClass::Unsupported
        );
    }

    #[test]
    fn regression_retains_every_original_fixed_family() {
        let saved = plan(1, 1, Profile::Regression, Lane::Linux).unwrap();
        assert_eq!(saved.cases[0].steps.len(), 17);
        assert_eq!(saved.cases.len(), 2);
        assert!(
            saved.cases[1]
                .steps
                .iter()
                .any(|step| matches!(step.action, Action::Open { .. }))
        );
        for scenario in [
            Scenario::Eof,
            Scenario::ClientDeath,
            Scenario::InputBackpressure,
            Scenario::OutputBackpressure,
            Scenario::Pause,
            Scenario::NodeFaults,
            Scenario::PersistentNames,
            Scenario::ForgetName,
            Scenario::DuplicateNames,
        ] {
            assert!(saved.cases[0].steps.iter().any(|step| matches!(step.action, Action::Fixed { scenario: actual } if actual == scenario)));
        }
    }

    #[test]
    fn platform_regression_matrix_preserves_real_lane_recipes() {
        let wine = plan(2, 2, Profile::Regression, Lane::Wine).unwrap();
        assert!(matches!(
            wine.cases[0].steps[0].action,
            Action::Fixed {
                scenario: Scenario::PowerShell
            }
        ));
        assert!(wine.cases[0].required.contains(&Coverage::Authority));
        assert!(!wine.cases[0].required.contains(&Coverage::Terminal));
        let windows = plan(2, 2, Profile::Regression, Lane::Windows).unwrap();
        assert!(matches!(
            windows.cases[0].steps[0].action,
            Action::Fixed {
                scenario: Scenario::Terminal
            }
        ));
        assert_eq!(windows.cases.len(), 3);
    }

    #[test]
    fn substituted_identity_cannot_inherit_a_persistent_name_pin() {
        let mut saved = plan(4, 1, Profile::Generated, Lane::Linux).unwrap();
        let steps = &mut saved.cases[0].steps;
        let stopped = steps
            .iter()
            .position(|step| matches!(step.action, Action::Stop { node: 1, .. }))
            .unwrap();
        let replacement = steps.iter().map(|step| step.id).max().unwrap() + 1;
        let prerequisite = steps[stopped].id;
        steps[stopped + 1].requires = vec![replacement];
        steps.insert(
            stopped + 1,
            Step {
                id: replacement,
                requires: vec![prerequisite],
                action: Action::ReplaceIdentity { node: 1 },
            },
        );
        let failure = validate(&saved).unwrap_err();
        assert!(failure.detail.contains("identity pin"));
        let steps = &mut saved.cases[0].steps;
        let later_open = steps
            .iter_mut()
            .skip(stopped + 2)
            .find(|step| matches!(step.action, Action::Open { node: 1, .. }))
            .unwrap();
        if let Action::Open { selector, .. } = &mut later_open.action {
            *selector = Selector::PublicId;
        }
        assert!(validate(&saved).is_ok());
    }
}
