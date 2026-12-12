//! Client side of the bridge: the hidden `switchboard proxy --target` role,
//! opaque SSH byte splicing, and managed-known-hosts helpers.

use std::ffi::{OsStr, OsString};
use std::io;
use std::path::{Path, PathBuf};

use iroh::{EndpointAddr, PublicKey, RelayMode, RelayUrl, SecretKey};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::key;
use super::wire::{self, BridgeHello, BridgeReply, InfoReply, InfoRequest};

const BUFFER: usize = 16 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProxyOptions {
    /// Node key or pinned node name from `names.json`.
    pub target: String,
    pub user: Option<String>,
    /// Session identity key; also read from `SWITCHBOARD_BRIDGE_KEY`.
    pub key: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProxyError {
    Usage,
    MissingValue,
    UnknownOption,
    TargetRequired,
}

impl std::fmt::Display for ProxyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Usage => f.write_str("usage: switchboard proxy --target <node-key>"),
            Self::MissingValue => f.write_str("proxy option requires a value"),
            Self::UnknownOption => f.write_str("unknown proxy option"),
            Self::TargetRequired => f.write_str("proxy requires --target"),
        }
    }
}

impl std::error::Error for ProxyError {}

/// Parse `switchboard proxy [--target TARGET] [--user USER] [--key PATH]`.
/// `proxy` itself is optional so tests and hooks can pass the tail directly.
pub fn parse_args(args: &[OsString]) -> Result<ProxyOptions, ProxyError> {
    let mut target = None;
    let mut user = None;
    let mut key = None;
    let mut index = 0;
    if args.first().is_some_and(|arg| arg == OsStr::new("proxy")) {
        index = 1;
    }
    while index < args.len() {
        let argument = args[index].to_string_lossy();
        let (name, inline) = match argument.split_once('=') {
            Some((name, value)) if name.starts_with("--") => (name, Some(value)),
            _ => (argument.as_ref(), None),
        };
        let value = |index: &mut usize| -> Result<String, ProxyError> {
            if let Some(value) = inline {
                return Ok(value.to_owned());
            }
            *index += 1;
            args.get(*index)
                .map(|value| value.to_string_lossy().into_owned())
                .ok_or(ProxyError::MissingValue)
        };
        match name {
            "--target" => {
                target = Some(value(&mut index)?);
            }
            "--user" => user = Some(value(&mut index)?),
            "--key" => key = Some(PathBuf::from(value(&mut index)?)),
            "--" => {
                index += 1;
                if index < args.len() {
                    return Err(ProxyError::UnknownOption);
                }
            }
            _ => return Err(ProxyError::UnknownOption),
        }
        index += 1;
    }
    let target = target.ok_or(ProxyError::TargetRequired)?;
    if target.is_empty() {
        return Err(ProxyError::TargetRequired);
    }
    Ok(ProxyOptions { target, user, key })
}

/// The exact `ProxyCommand=` value for a tier-2 invocation. The shim path is
/// shell-quoted; the target node key/name never needs quoting.
pub fn command(shim: &Path, target: &str) -> String {
    format!("{} proxy --target {}", quote_argument(shim), target)
}

fn quote_argument(path: &Path) -> String {
    let value = path.to_string_lossy();
    #[cfg(windows)]
    {
        let mut quoted = String::from("\"");
        for character in value.chars() {
            if character == '"' {
                quoted.push('\\');
            }
            quoted.push(character);
        }
        quoted.push('"');
        quoted
    }
    #[cfg(not(windows))]
    {
        if value.is_empty() {
            return "''".to_owned();
        }
        if !value
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || b"'\"\\$`&|;<>()*?[]{}!#~".contains(&byte))
        {
            return value.into_owned();
        }
        let mut quoted = String::with_capacity(value.len() + 2);
        quoted.push('\'');
        for character in value.chars() {
            if character == '\'' {
                quoted.push_str("'\\''");
            } else {
                quoted.push(character);
            }
        }
        quoted.push('\'');
        quoted
    }
}

/// Runtime failure after tier 2 has been selected. Every variant is hard.
#[derive(Debug)]
pub enum Failure {
    /// Peer ACL/account denial. Never falls back.
    Denied(String),
    /// Static or proxy-time unavailability. At proxy time this is hard.
    Unavailable(String),
    /// Peer protocol version outside this build's range.
    UnsupportedVersion(u16),
    /// The managed known_hosts already pins a different key.
    HostKeyMismatch,
    /// Malformed handshake or local state.
    Protocol(String),
    Io(io::Error),
}

impl Failure {
    pub fn exit_code(&self) -> i32 {
        crate::sshshim::HARD_FAILURE_EXIT
    }

    /// Stable stderr marker: denial and SSH failure both exit 255, so the log
    /// must say which side failed.
    pub fn marker(&self) -> &'static str {
        match self {
            Self::Denied(_) => "switchboard bridge: denied",
            Self::Unavailable(_) => "switchboard bridge: unavailable",
            Self::UnsupportedVersion(_) => "switchboard bridge: unsupported version",
            Self::HostKeyMismatch => "switchboard bridge: host key mismatch",
            Self::Protocol(_) => "switchboard bridge: protocol error",
            Self::Io(_) => "switchboard bridge: transport error",
        }
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Denied(reason) => write!(f, "denied: {reason}"),
            Self::Unavailable(reason) => write!(f, "unavailable: {reason}"),
            Self::UnsupportedVersion(version) => {
                write!(f, "unsupported peer bridge version {version}")
            }
            Self::HostKeyMismatch => f.write_str("managed host key mismatch"),
            Self::Protocol(reason) => write!(f, "protocol error: {reason}"),
            Self::Io(error) => write!(f, "transport error: {error}"),
        }
    }
}

impl std::error::Error for Failure {}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<wire::WireError> for Failure {
    fn from(error: wire::WireError) -> Self {
        match error {
            wire::WireError::Io(error) => Self::Io(error),
            wire::WireError::UnsupportedVersion(version) => Self::UnsupportedVersion(version),
            wire::WireError::Closed => Self::Unavailable("peer closed the bridge".to_owned()),
            wire::WireError::Protocol => Self::Protocol("malformed handshake".to_owned()),
        }
    }
}

impl From<key::KnownHostsError> for Failure {
    fn from(error: key::KnownHostsError) -> Self {
        match error {
            key::KnownHostsError::Mismatch => Self::HostKeyMismatch,
            key::KnownHostsError::Malformed => {
                Self::Protocol("malformed managed known_hosts".to_owned())
            }
            key::KnownHostsError::Io(error) => Self::Io(error),
        }
    }
}

/// Classification used by preflight: anything except a Ready reply means tier
/// 2 is unavailable locally (strict handling belongs to the planner).
pub fn classify_reply(reply: &BridgeReply) -> Option<Failure> {
    match reply {
        BridgeReply::Ready { .. } => None,
        BridgeReply::Denied { reason } => Some(Failure::Denied(reason.clone())),
        BridgeReply::Unavailable { reason } => Some(Failure::Unavailable(reason.clone())),
    }
}

/// Exit code for a completed proxy run. The caller owns the engine task and
/// awaits this future there; the proxy never constructs its own runtime.
#[cfg(not(test))]
pub async fn run(args: Vec<OsString>) -> anyhow::Result<i32> {
    let options = match parse_args(&args) {
        Ok(options) => options,
        Err(error) => {
            eprintln!("{error}");
            eprintln!("switchboard bridge: usage");
            return Ok(crate::sshshim::HARD_FAILURE_EXIT);
        }
    };
    // The env form is what delegate passes; an explicit `--key` wins for tests.
    let key_path = options
        .key
        .clone()
        .or_else(|| std::env::var_os("SWITCHBOARD_BRIDGE_KEY").map(PathBuf::from));
    match run_inner(options, key_path).await {
        Ok(code) => Ok(code),
        Err(failure) => {
            eprintln!("{}: {failure}", failure.marker());
            Ok(failure.exit_code())
        }
    }
}

#[cfg(not(test))]
async fn run_inner(options: ProxyOptions, key_path: Option<PathBuf>) -> Result<i32, Failure> {
    let key_path =
        key_path.ok_or_else(|| Failure::Protocol("session identity key is missing".to_owned()))?;
    let _cleanup = SessionKeyCleanup(key_path.clone());
    let public = key::session_public(&key_path)
        .map_err(|_| Failure::Protocol("session identity key is unreadable".to_owned()))?;
    let context = ClientContext::load()?;
    let target = context.resolve(&options.target)?;
    let endpoint = context
        .endpoint()
        .await
        .map_err(|error| Failure::Protocol(error.to_string()))?;
    let connection = context.connect(&endpoint, target, super::ALPN).await?;
    let (mut send, mut recv) = connection
        .open_bi()
        .await
        .map_err(|error| Failure::Unavailable(error.to_string()))?;
    let hello = BridgeHello::new(public, options.user);
    wire::write_hello(&mut send, &hello).await?;
    match wire::read_reply(&mut recv).await? {
        BridgeReply::Ready { .. } => {
            pump(
                &mut tokio::io::stdin(),
                &mut tokio::io::stdout(),
                &mut send,
                &mut recv,
            )
            .await?;
            connection.close(0u32.into(), b"bridge complete");
            endpoint.close().await;
            Ok(0)
        }
        BridgeReply::Denied { reason } => Err(Failure::Denied(reason)),
        BridgeReply::Unavailable { reason } => Err(Failure::Unavailable(reason)),
    }
}

/// Fetch a peer's host key and advertised accounts at enablement.
#[cfg(not(test))]
pub async fn fetch_info(target: PublicKey) -> Result<InfoReply, Failure> {
    let context = ClientContext::load()?;
    let endpoint = context
        .endpoint()
        .await
        .map_err(|error| Failure::Protocol(error.to_string()))?;
    let connection = context.connect(&endpoint, target, super::INFO_ALPN).await?;
    let (mut send, mut recv) = connection
        .open_bi()
        .await
        .map_err(|error| Failure::Unavailable(error.to_string()))?;
    let request = InfoRequest {
        version: wire::PROTOCOL_VERSION,
    };
    wire::write_info_request(&mut send, &request).await?;
    let reply = wire::read_info_reply(&mut recv).await?;
    let _ = send.finish();
    connection.close(0u32.into(), b"inspect complete");
    endpoint.close().await;
    Ok(reply)
}

/// Fetch the peer host key and pin it in the managed known_hosts file. A
/// conflicting pin is a hard failure, never a rewrite.
#[cfg(not(test))]
pub async fn fetch_and_pin(target: PublicKey, known_host: &str) -> Result<PathBuf, Failure> {
    let reply = fetch_info(target).await?;
    let path = crate::sshshim::bridge::managed_known_hosts()
        .map_err(|error| Failure::Protocol(error.to_string()))?;
    match reply {
        InfoReply::Ready { host_key, .. } => {
            let blob = key::blob_from_public_line(&host_key)
                .ok_or_else(|| Failure::Protocol("peer host key line is malformed".to_owned()))?;
            key::pin_host_key(&path, known_host, &blob)?;
            Ok(path)
        }
        InfoReply::Denied { reason } => Err(Failure::Denied(reason)),
        InfoReply::Unavailable { reason } => Err(Failure::Unavailable(reason)),
    }
}

struct SessionKeyCleanup(PathBuf);

impl Drop for SessionKeyCleanup {
    fn drop(&mut self) {
        key::remove_session_key(&self.0);
    }
}

#[cfg(not(test))]
struct ClientContext {
    state: PathBuf,
    secret: SecretKey,
    relay: Option<RelayUrl>,
}

#[cfg(not(test))]
impl ClientContext {
    fn load() -> Result<Self, Failure> {
        let state = crate::default_state().map_err(|error| Failure::Protocol(error.to_string()))?;
        let secret =
            crate::load_identity(&state).map_err(|error| Failure::Protocol(error.to_string()))?;
        let relay = crate::Bootstrap::load(
            &crate::Bootstrap::default_path()
                .map_err(|error| Failure::Protocol(error.to_string()))?,
        )
        .ok()
        .and_then(|bootstrap| bootstrap.relay_url);
        Ok(Self {
            state,
            secret,
            relay,
        })
    }

    fn resolve(&self, target: &str) -> Result<PublicKey, Failure> {
        if let Ok(peer) = target.parse::<PublicKey>() {
            return Ok(peer);
        }
        let names = switchboard::names::NameBindings::load(&self.state, self.secret.public())
            .map_err(|error| Failure::Protocol(error.to_string()))?;
        names
            .lookup(target)
            .ok_or_else(|| Failure::Unavailable(format!("target {target} is not a pinned node")))
    }

    async fn endpoint(&self) -> anyhow::Result<iroh::Endpoint> {
        let relay_mode = match &self.relay {
            Some(relay) => RelayMode::Custom(relay.clone().into()),
            None => RelayMode::Default,
        };
        iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
            .secret_key(self.secret.clone())
            .relay_mode(relay_mode)
            .alpns(vec![
                crate::sshshim::bridge::ALPN.to_vec(),
                crate::sshshim::bridge::INFO_ALPN.to_vec(),
            ])
            .bind()
            .await
            .map_err(|error| anyhow::anyhow!(error.to_string()))
    }

    async fn connect(
        &self,
        endpoint: &iroh::Endpoint,
        target: PublicKey,
        alpn: &[u8],
    ) -> Result<iroh::endpoint::Connection, Failure> {
        let mut address = EndpointAddr::new(target);
        if let Some(relay) = &self.relay {
            address = address.with_relay_url(relay.clone());
        }
        let connecting = endpoint
            .connect_with_opts(address, alpn, iroh::endpoint::ConnectOptions::new())
            .await
            .map_err(|error| Failure::Unavailable(error.to_string()))?;
        connecting
            .await
            .map_err(|error| Failure::Unavailable(error.to_string()))
    }
}

/// Bidirectional opaque splice with independent EOF. Backpressure is the
/// transport's: each direction awaits the destination before reading more.
pub async fn pump(
    input: &mut (impl AsyncRead + Unpin),
    output: &mut (impl AsyncWrite + Unpin),
    send: &mut (impl AsyncWrite + Unpin),
    recv: &mut (impl AsyncRead + Unpin),
) -> io::Result<()> {
    let up = async {
        let mut buffer = [0u8; BUFFER];
        loop {
            let read = input.read(&mut buffer).await?;
            if read == 0 {
                break;
            }
            send.write_all(&buffer[..read]).await?;
        }
        send.shutdown().await
    };
    let down = async {
        let mut buffer = [0u8; BUFFER];
        loop {
            let read = recv.read(&mut buffer).await?;
            if read == 0 {
                break;
            }
            output.write_all(&buffer[..read]).await?;
        }
        output.flush().await?;
        output.shutdown().await
    };
    tokio::pin!(up);
    tokio::pin!(down);
    tokio::select! {
        result = &mut up => {
            result?;
            down.await
        }
        result = &mut down => result,
    }
}
