use std::collections::BTreeSet;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

pub const SCHEMA_VERSION: u32 = 1;
pub const GENERATOR_VERSION: u32 = 1;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub schema_version: u32,
    pub generator_version: u32,
    pub seed: u64,
    pub profile: Profile,
    pub lane: Lane,
    pub limits: Limits,
    pub cases: Vec<Case>,
}

impl Plan {
    /// Saved state, not the replay UI label, determines fixture ownership.
    pub fn retains_fixture(&self) -> bool {
        self.profile == Profile::Soak
            || self
                .cases
                .iter()
                .any(|case| !case.requires.is_empty() || !case.retained_sessions.is_empty())
    }

    pub fn select_case(&self, id: u32) -> Result<Self, Failure> {
        let index = self
            .cases
            .iter()
            .position(|case| case.id == id)
            .ok_or_else(|| {
                Failure::new(
                    FailureClass::Harness,
                    "admission",
                    "plan",
                    "selected case is absent",
                )
            })?;
        let cases = if self.retains_fixture() {
            self.cases[..=index].to_vec()
        } else {
            vec![self.cases[index].clone()]
        };
        Ok(Self {
            schema_version: self.schema_version,
            generator_version: self.generator_version,
            seed: self.seed,
            profile: self.profile,
            lane: self.lane,
            limits: self.limits.clone(),
            cases,
        })
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Profile {
    Regression,
    Generated,
    Soak,
    Replay,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Lane {
    Linux,
    Wine,
    Windows,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub campaign_seconds: u64,
    pub case_seconds: u64,
    pub operation_seconds: u64,
    pub cleanup_seconds: u64,
    pub evidence_bytes: u64,
    pub stream_bytes: usize,
    pub max_processes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            campaign_seconds: 480,
            case_seconds: 420,
            operation_seconds: 45,
            cleanup_seconds: 20,
            evidence_bytes: 128 * 1024 * 1024,
            stream_bytes: 8 * 1024 * 1024,
            max_processes: 64,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub id: u32,
    /// State-producing cases that must precede this case in a retained history.
    pub requires: Vec<u32>,
    pub nodes: Vec<Node>,
    pub steps: Vec<Step>,
    /// Exact daemon baseline required before reusing a retained fixture.
    pub baseline_nodes: BTreeSet<u32>,
    pub required: BTreeSet<Coverage>,
    /// Sessions intentionally retained at this saved-history boundary.
    pub retained_sessions: BTreeSet<u32>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub id: u32,
    pub name: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Step {
    pub id: u32,
    pub requires: Vec<u32>,
    pub action: Action,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Action {
    Start {
        node: u32,
    },
    Stop {
        node: u32,
        abrupt: bool,
    },
    Pause {
        node: u32,
    },
    Resume {
        node: u32,
    },
    Membership {
        node: u32,
        alive: bool,
    },
    Open {
        session: u32,
        node: u32,
        selector: Selector,
    },
    Send {
        session: u32,
        recipe: Recipe,
        chunk: usize,
    },
    Observe {
        session: u32,
        stream: Stream,
        marker: String,
    },
    Eof {
        session: u32,
    },
    Expect {
        session: u32,
        code: i32,
        stdout: Expected,
        stderr: Expected,
    },
    Cancel {
        session: u32,
        abrupt: bool,
    },
    RemoteGone {
        session: u32,
    },
    Backpressure {
        session: u32,
        direction: Stream,
    },
    Rename {
        node: u32,
        name: String,
    },
    Forget {
        name: String,
    },
    ReplaceIdentity {
        node: u32,
    },
    Fixed {
        scenario: Scenario,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", content = "value", rename_all = "kebab-case")]
pub enum Selector {
    PublicId,
    Name(String),
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Stream {
    Stdin,
    Stdout,
    Stderr,
}

/// Closed, bounded shell recipes: saved plans never contain arbitrary shell source.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Recipe {
    Binary {
        length: usize,
        offset: u8,
        exit: u8,
    },
    Print {
        text: String,
        stderr: bool,
        exit: Option<u8>,
        newline: bool,
    },
    Hold {
        marker: String,
    },
    Release {
        text: String,
        exit: u8,
    },
    Quiet {
        marker: String,
        seconds: u32,
    },
    SetState {
        value: String,
    },
    CheckState {
        value: Option<String>,
    },
    OutputFlood {
        marker: String,
    },
    SideEffect {
        marker: String,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", content = "value", rename_all = "kebab-case")]
pub enum Expected {
    Empty,
    Bytes(Vec<u8>),
    Pattern {
        length: usize,
        offset: u8,
        reverse: bool,
    },
    Contains(String),
    Any,
}

/// Stable named regression recipes. Each keeps the original external assertions.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Scenario {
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
    PowerShell,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "kebab-case")]
pub enum Coverage {
    Startup,
    Recovery,
    Authority,
    Names,
    Pipes,
    SessionState,
    Backpressure,
    Terminal,
    FailureIsolation,
    NoReplay,
    InvalidIngress,
    Ownership,
    Concurrency,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inputs {
    pub binary: PathBuf,
    pub windows_binary: Option<PathBuf>,
    pub image: Option<String>,
    pub shell: Option<String>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum FailureClass {
    Product,
    Setup,
    Harness,
    Deadline,
    Unsupported,
    Interrupted,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Failure {
    pub class: FailureClass,
    pub invariant: String,
    pub role: String,
    pub detail: String,
    pub case: Option<u32>,
    pub step: Option<u32>,
}

impl Failure {
    pub fn new(
        class: FailureClass,
        invariant: impl Into<String>,
        role: impl Into<String>,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            class,
            invariant: invariant.into(),
            role: role.into(),
            detail: detail.into(),
            case: None,
            step: None,
        }
    }
    pub fn at(mut self, case: u32, step: u32) -> Self {
        self.case = Some(case);
        self.step = Some(step);
        self
    }
    pub fn same_signature(&self, other: &Self) -> bool {
        self.class == other.class && self.invariant == other.invariant && self.role == other.role
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{:?}/{} ({}): {}",
            self.class, self.invariant, self.role, self.detail
        )
    }
}
impl std::error::Error for Failure {}
