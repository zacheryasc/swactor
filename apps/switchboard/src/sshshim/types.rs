//! Shared types for the `ssh`/`scp`/`sftp` shim. See
//! `SSH_REPLACEMENT_SPEC.md`. These are the cross-lane contracts: additive
//! changes only, and only by the integration owner once lanes are running.

use std::collections::BTreeSet;
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use iroh::PublicKey;

pub use crate::protocol::Family;

pub const HARD_FAILURE_EXIT: i32 = 255;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Ssh,
    Scp,
    Sftp,
}

impl Role {
    pub fn from_argv0(name: &OsStr) -> Option<Self> {
        let name = name.to_str()?;
        let name = name.strip_suffix(".exe").unwrap_or(name);
        match name {
            "ssh" => Some(Self::Ssh),
            "scp" => Some(Self::Scp),
            "sftp" => Some(Self::Sftp),
            _ => None,
        }
    }

    pub fn program(self) -> &'static str {
        match self {
            Self::Ssh => "ssh",
            Self::Scp => "scp",
            Self::Sftp => "sftp",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tier {
    Native,
    Bridged,
    Direct,
}

/// OpenSSH `LogLevel`, collapsed to the levels the shim emits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum LogLevel {
    Quiet,
    Errors,
    Verbose,
    Debug,
    Trace,
}

#[derive(Clone, Debug)]
pub enum Target {
    Name(String),
    Key(PublicKey),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TtyMode {
    Auto,
    Force,
    Never,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BindSpec {
    Tcp { host: Option<String>, port: u16 },
    Unix(PathBuf),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DialSpec {
    Tcp { host: String, port: u16 },
    Unix(PathBuf),
    Stdio,
    Socks5,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForwardSpec {
    pub bind: Option<BindSpec>,
    pub dial: DialSpec,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigSource {
    Parsed,
    Oracle,
    Mixed,
}

#[derive(Clone, Debug)]
pub struct EffectiveHost {
    pub alias: String,
    pub hostname: String,
    pub user: Option<String>,
    pub port: Option<u16>,
    pub identity_files: Vec<PathBuf>,
    pub proxy_jump: Option<String>,
    pub proxy_command: Option<String>,
    pub local_forwards: Vec<ForwardSpec>,
    pub remote_forwards: Vec<ForwardSpec>,
    pub dynamic_forwards: Vec<BindSpec>,
    pub request_tty: TtyMode,
    pub remote_command: Option<String>,
    pub send_env: Vec<String>,
    pub set_env: Vec<(String, String)>,
    pub server_alive: Option<Duration>,
    pub server_alive_count_max: Option<u32>,
    pub connect_timeout: Option<Duration>,
    pub connection_attempts: Option<u16>,
    pub address_family: Family,
    pub log_level: Option<LogLevel>,
    pub known_hosts_files: Vec<PathBuf>,
    pub strict_host_key: Option<String>,
    pub source: ConfigSource,
}

impl EffectiveHost {
    pub fn empty(alias: impl Into<String>) -> Self {
        let alias = alias.into();
        Self {
            hostname: alias.clone(),
            alias,
            user: None,
            port: None,
            identity_files: Vec::new(),
            proxy_jump: None,
            proxy_command: None,
            local_forwards: Vec::new(),
            remote_forwards: Vec::new(),
            dynamic_forwards: Vec::new(),
            request_tty: TtyMode::Auto,
            remote_command: None,
            send_env: Vec::new(),
            set_env: Vec::new(),
            server_alive: None,
            server_alive_count_max: None,
            connect_timeout: None,
            connection_attempts: None,
            address_family: Family::Any,
            log_level: None,
            known_hosts_files: Vec::new(),
            strict_host_key: None,
            source: ConfigSource::Parsed,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TransferOperand {
    pub raw: OsString,
    pub user: Option<String>,
    pub host: Option<String>,
    pub path: String,
}

#[derive(Clone, Debug, Default)]
pub struct TransferInvocation {
    pub operands: Vec<TransferOperand>,
    pub recursive: bool,
    pub preserve: bool,
    pub batch_file: Option<PathBuf>,
    pub server_program: Option<String>,
}

#[derive(Clone, Debug)]
pub struct ParsedInvocation {
    pub role: Role,
    pub argv: Vec<OsString>,
    pub destination: Option<String>,
    pub remote_command: Vec<OsString>,
    pub local_only: bool,
    pub explain: bool,
    pub no_command: bool,
    pub tty: TtyMode,
    pub port: Option<u16>,
    pub proxy_jump: Option<String>,
    pub identity_files: Vec<PathBuf>,
    pub forwards: Vec<ForwardSpec>,
    pub dynamic_forwards: Vec<BindSpec>,
    pub options: Vec<(String, Option<String>)>,
    pub unknown: Vec<String>,
    pub transfer: Option<TransferInvocation>,
    pub config_file: Option<PathBuf>,
}

impl ParsedInvocation {
    /// `-N` or `-W`: the invocation owns no shell session. `-W` is the only
    /// unbound forward; `-L` and `-R` carry a listen endpoint in `bind`.
    pub fn forwarding_only(&self) -> bool {
        self.no_command || self.forwards.iter().any(|spec| spec.bind.is_none())
    }

    pub fn empty(role: Role, argv: Vec<OsString>) -> Self {
        Self {
            role,
            argv,
            destination: None,
            remote_command: Vec::new(),
            local_only: false,
            explain: false,
            no_command: false,
            tty: TtyMode::Auto,
            port: None,
            proxy_jump: None,
            identity_files: Vec::new(),
            forwards: Vec::new(),
            dynamic_forwards: Vec::new(),
            options: Vec::new(),
            unknown: Vec::new(),
            transfer: None,
            config_file: None,
        }
    }
}

pub type CapabilityId = &'static str;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Surface {
    Destination,
    Session,
    Forwarding,
    Transfer,
    Config,
    Failure,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeImpl {
    Shell,
    Forward,
    ForwardReverse,
    Copy,
    None,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    One,
    Two,
    Three,
    Four,
    Never,
}

pub struct Capability {
    pub id: CapabilityId,
    pub surfaces: &'static [Surface],
    pub native: NativeImpl,
    pub phase: Phase,
    pub notes: &'static str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlanRequest<'a> {
    pub role: Role,
    pub argv: &'a [OsString],
}

#[derive(Clone, Debug)]
pub struct ExplainLine {
    pub key: &'static str,
    pub value: String,
}

#[derive(Clone, Debug)]
pub struct Plan {
    pub role: Role,
    pub tier: Tier,
    pub argv: Vec<OsString>,
    pub target: Option<Target>,
    pub host: EffectiveHost,
    pub required: BTreeSet<CapabilityId>,
    pub parsed: ParsedInvocation,
    pub explain: Vec<ExplainLine>,
}

impl Plan {
    pub fn requested_forwards(&self) -> bool {
        !self.host.local_forwards.is_empty()
            || !self.host.remote_forwards.is_empty()
            || !self.host.dynamic_forwards.is_empty()
    }
}

#[derive(Debug)]
pub enum PlanError {
    Usage(String),
    KeyNeedsDaemon,
    UnsupportedTransportForKey,
    BridgeUnavailableForKey,
    StrictDirect,
    Recursion,
    MissingOpenSsh,
    Oracle(String),
    Other(String),
}

impl PlanError {
    pub fn exit_code(&self) -> i32 {
        HARD_FAILURE_EXIT
    }
}

impl fmt::Display for PlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(message) => write!(f, "{message}"),
            Self::KeyNeedsDaemon => write!(f, "key-shaped destination requires the daemon"),
            Self::UnsupportedTransportForKey => {
                write!(
                    f,
                    "transport options are not supported for a key-shaped destination"
                )
            }
            Self::BridgeUnavailableForKey => {
                write!(f, "bridge unavailable for a key-shaped destination")
            }
            Self::StrictDirect => write!(f, "direct transport refused in strict mode"),
            Self::Recursion => write!(f, "ssh config invokes the shim recursively"),
            Self::MissingOpenSsh => write!(f, "OpenSSH client not found"),
            Self::Oracle(message) => write!(f, "ssh config oracle failed: {message}"),
            Self::Other(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for PlanError {}
