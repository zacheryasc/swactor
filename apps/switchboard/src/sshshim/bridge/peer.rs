//! Peer side of the bridge: one `sshd -i` child per session, no listener.

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use swactor_engine::EngineHandle;
use swactor_process::{
    ExitStatus, ProcessOutput, ProcessOutputStream, ProcessSpec, ProcessStdin, spawn_process_stream,
};
use swactor_transport::crypto::Keypair;
use swactor_transport::hex_encode;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::watch;

use super::config::{self, PeerConfig};
use super::key::{self, KeyError};
use super::wire::{self, BridgeHello, BridgeReply, InfoReply, WireError};
use super::{SessionPermit, Sessions};

/// Identity of the peer connection a bridge stream arrived on.
#[cfg(not(test))]
#[derive(Clone, Copy, Debug)]
pub struct Handoff {
    /// Engine connection slot used for authority accounting.
    pub conn_slot: u32,
    /// Authenticated peer node key.
    pub peer: iroh::PublicKey,
}

#[derive(Debug)]
pub enum ServeError {
    Wire(WireError),
    Io(io::Error),
    Key(KeyError),
    /// The stream/session gates denied the peer.
    #[cfg(not(test))]
    Unauthorized,
    /// Spawning `sshd -i` failed.
    Spawn,
    /// The SSH byte stream was silent for the session idle limit.
    Idle,
}

impl fmt::Display for ServeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Wire(error) => write!(f, "{error}"),
            Self::Io(error) => write!(f, "bridge peer I/O error: {error}"),
            Self::Key(error) => write!(f, "{error}"),
            #[cfg(not(test))]
            Self::Unauthorized => f.write_str("bridge peer is not authorized for shell"),
            Self::Spawn => f.write_str("bridge could not start sshd"),
            Self::Idle => f.write_str("bridge session idle timeout"),
        }
    }
}

impl std::error::Error for ServeError {}

impl From<WireError> for ServeError {
    fn from(error: WireError) -> Self {
        Self::Wire(error)
    }
}

impl From<io::Error> for ServeError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<KeyError> for ServeError {
    fn from(error: KeyError) -> Self {
        Self::Key(error)
    }
}

/// Per-session files. Dropping the guard removes the `authorized_keys` and
/// generated config; the host key under `<state>/ssh` persists.
struct SessionFiles {
    authorized_keys: PathBuf,
    config: PathBuf,
}

impl Drop for SessionFiles {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.authorized_keys);
        let _ = std::fs::remove_file(&self.config);
        // Concurrent sessions share this directory; removal only succeeds once
        // the last per-session file is gone.
        if let Some(directory) = self.config.parent() {
            let _ = std::fs::remove_dir(directory);
        }
    }
}

/// One live `sshd -i` child plus its per-session files and capacity permit.
/// Dropping it cancels the process tree before the files and permit drop.
struct Session {
    output: ProcessOutputStream,
    stdin: ProcessStdin,
    files: SessionFiles,
    _permit: SessionPermit,
}

impl Drop for Session {
    fn drop(&mut self) {
        let _ = self.output.cancel();
    }
}

/// Serve one accepted bridge stream: handshake, then opaque SSH bytes.
///
/// The handshake runs under [`super::Limits::handshake`]; a stream that does
/// not reach `Ready` in time is closed with no session state. Capacity,
/// denial, and static unavailability are protocol replies (`Denied` /
/// `Unavailable`) and return `Ok(())`; malformed input and transport failures
/// are errors. The connection never falls back to a listener or another tier.
pub async fn serve_session(
    config: &PeerConfig,
    sessions: &Sessions,
    clock: &EngineHandle,
    peer: &[u8; 32],
    reader: &mut (impl AsyncRead + Unpin),
    writer: &mut (impl AsyncWrite + Unpin),
) -> Result<(), ServeError> {
    let deadline = sessions.limits().handshake;
    let mut session = {
        let handshake = handshake(config, sessions, clock, *peer, reader, writer);
        tokio::pin!(handshake);
        tokio::select! {
            result = &mut handshake => match result {
                Ok(Some(session)) => session,
                Ok(None) => return Ok(()),
                Err(error) => return Err(error),
            },
            _ = clock.timer(deadline) => return Ok(()),
        }
    };
    let idle = sessions.limits().idle;
    let Session { output, stdin, .. } = &mut session;
    tunnel(output, stdin, reader, writer, clock, idle).await
}

/// Handshake up to `Ready`. The returned session owns the child, files, and
/// admission permit, so a timeout or refusal at any await point tears down
/// everything through `Drop`.
async fn handshake(
    config: &PeerConfig,
    sessions: &Sessions,
    clock: &EngineHandle,
    peer: [u8; 32],
    reader: &mut (impl AsyncRead + Unpin),
    writer: &mut (impl AsyncWrite + Unpin),
) -> Result<Option<Session>, ServeError> {
    let hello = match wire::read_hello(reader).await {
        Ok(hello) => hello,
        Err(WireError::Closed) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !wire::version_supported(hello.version) {
        write_refusal(writer, unavailable("bridge protocol version unsupported")).await?;
        return Ok(None);
    }
    if config.sshd.is_none() {
        write_refusal(writer, unavailable("sshd unavailable")).await?;
        return Ok(None);
    }
    if config.accounts.is_empty() {
        write_refusal(writer, unavailable("no bridge accounts")).await?;
        return Ok(None);
    }
    if config.accounts.len() > wire::MAX_ACCOUNTS {
        write_refusal(writer, unavailable("too many bridge accounts")).await?;
        return Ok(None);
    }
    if !config.serves(hello.requested_user.as_deref()) {
        write_refusal(writer, denied("requested user is not served by the bridge")).await?;
        return Ok(None);
    }
    let permit = match sessions.begin(&peer) {
        Ok(permit) => permit,
        Err(capacity) => {
            write_refusal(writer, capacity.reply()).await?;
            return Ok(None);
        }
    };

    let host_key = match key::ensure_host_key(&config.state) {
        Ok(host_key) => host_key,
        Err(_) => {
            drop(permit);
            write_refusal(writer, unavailable("bridge host key unavailable")).await?;
            return Ok(None);
        }
    };
    let files = match create_session_files(config, &host_key.path, &hello) {
        Ok(files) => files,
        Err(_) => {
            drop(permit);
            write_refusal(writer, unavailable("bridge session files unavailable")).await?;
            return Ok(None);
        }
    };
    let (output, stdin) = match spawn_sshd(config, clock, &files.config).await {
        Ok(session) => session,
        Err(_) => {
            drop(files);
            drop(permit);
            write_refusal(writer, unavailable("sshd failed to start")).await?;
            return Ok(None);
        }
    };

    let session = Session {
        output,
        stdin,
        files,
        _permit: permit,
    };
    let ready = BridgeReply::Ready {
        sshd_version: config.sshd_version.clone(),
        authorized_keys: session.files.authorized_keys.clone(),
        accounts: config.accounts.clone(),
    };
    if wire::write_reply(writer, &ready).await.is_err() {
        return Ok(None);
    }
    Ok(Some(session))
}

/// Enablement probe: return the peer's host-key line and advertised accounts
/// without spawning a session or writing `authorized_keys`. Capacity is part
/// of availability, so a full daemon answers `Unavailable` before creating
/// any key material.
pub async fn serve_info(
    config: &PeerConfig,
    sessions: &Sessions,
    peer: &[u8; 32],
    reader: &mut (impl AsyncRead + Unpin),
    writer: &mut (impl AsyncWrite + Unpin),
) -> Result<(), ServeError> {
    let request = match wire::read_info_request(reader).await {
        Ok(request) => request,
        Err(WireError::Closed) => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if !wire::version_supported(request.version) {
        let reply = InfoReply::Unavailable {
            reason: "bridge protocol version unsupported".to_owned(),
        };
        wire::write_info_reply(writer, &reply).await?;
        return Ok(());
    }
    if !config.available() {
        let reply = InfoReply::Unavailable {
            reason: if config.sshd.is_none() {
                "sshd unavailable".to_owned()
            } else if config.accounts.is_empty() {
                "no bridge accounts".to_owned()
            } else {
                "too many bridge accounts".to_owned()
            },
        };
        wire::write_info_reply(writer, &reply).await?;
        return Ok(());
    }
    if let Err(capacity) = sessions.available(peer) {
        let reply = InfoReply::Unavailable {
            reason: capacity.reason().to_owned(),
        };
        wire::write_info_reply(writer, &reply).await?;
        return Ok(());
    }
    let host_key = match key::ensure_host_key(&config.state) {
        Ok(host_key) => host_key,
        Err(_) => {
            let reply = InfoReply::Unavailable {
                reason: "bridge host key unavailable".to_owned(),
            };
            wire::write_info_reply(writer, &reply).await?;
            return Ok(());
        }
    };
    let reply = InfoReply::Ready {
        version: wire::PROTOCOL_VERSION,
        sshd_version: config.sshd_version.clone(),
        accounts: config.accounts.clone(),
        host_key: host_key.line,
    };
    wire::write_info_reply(writer, &reply).await?;
    Ok(())
}

/// Enforce the existing `shell` authority, then serve one bridge control
/// stream. Integration calls this from the existing accept loop; `Unauthorized`
/// means the caller must close the connection before any bytes are read.
///
/// Exact hook:
/// `serve_stream(config: &PeerConfig, sessions: &Sessions,
/// authority: &Arc<Authority>, clock: &EngineHandle, handoff: Handoff,
/// recv: &mut RecvStream, send: &mut SendStream)`.
#[cfg(not(test))]
pub async fn serve_stream(
    config: &PeerConfig,
    sessions: &Sessions,
    authority: &std::sync::Arc<switchboard::authority::Authority>,
    clock: &EngineHandle,
    handoff: Handoff,
    reader: &mut iroh::endpoint::RecvStream,
    writer: &mut iroh::endpoint::SendStream,
) -> Result<(), ServeError> {
    let Handoff { conn_slot, peer } = handoff;
    let target = authority.node();
    let Some(stream) =
        authority.begin_stream(conn_slot, switchboard::access::Capability::Shell, &target)
    else {
        return Err(ServeError::Unauthorized);
    };
    if !stream.start() {
        return Err(ServeError::Unauthorized);
    }
    let Some(session) =
        authority.begin_session(peer, switchboard::access::Capability::Shell, &target)
    else {
        return Err(ServeError::Unauthorized);
    };
    if !session.effect() || !stream.effect() {
        return Err(ServeError::Unauthorized);
    }
    serve_session(config, sessions, clock, peer.as_bytes(), reader, writer).await
}

/// Authority-gated enablement probe.
#[cfg(not(test))]
pub async fn serve_probe_stream(
    config: &PeerConfig,
    sessions: &Sessions,
    authority: &std::sync::Arc<switchboard::authority::Authority>,
    conn_slot: u32,
    peer: iroh::PublicKey,
    reader: &mut iroh::endpoint::RecvStream,
    writer: &mut iroh::endpoint::SendStream,
) -> Result<(), ServeError> {
    let target = authority.node();
    let Some(stream) =
        authority.begin_stream(conn_slot, switchboard::access::Capability::Shell, &target)
    else {
        return Err(ServeError::Unauthorized);
    };
    if !stream.start() || !stream.effect() {
        return Err(ServeError::Unauthorized);
    }
    serve_info(config, sessions, peer.as_bytes(), reader, writer).await
}

fn create_session_files(
    config: &PeerConfig,
    host_key: &Path,
    hello: &BridgeHello,
) -> Result<SessionFiles, KeyError> {
    let directory = key::session_dir(&config.state);
    create_private_dir(&directory)?;
    let id = hex_encode(&Keypair::generate().node_id().0[..16]);
    let authorized_keys = directory.join(format!("{id}.authorized_keys"));
    let config_path = directory.join(format!("{id}.sshd_config"));
    let line = key::public_line(&key::public_blob(&hello.client_pubkey));
    write_mode_600(&authorized_keys, format!("{line}\n").as_bytes()).map_err(|error| {
        let _ = std::fs::remove_dir(&directory);
        KeyError::from(error)
    })?;
    let rendered = config::render_sshd_config(host_key, &authorized_keys, &config.accounts);
    if let Err(error) = write_mode_600(&config_path, rendered.as_bytes()) {
        let _ = std::fs::remove_file(&authorized_keys);
        let _ = std::fs::remove_dir(&directory);
        return Err(error.into());
    }
    Ok(SessionFiles {
        authorized_keys,
        config: config_path,
    })
}

fn create_private_dir(path: &Path) -> io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path)
}

fn write_mode_600(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(bytes)
}

async fn spawn_sshd(
    config: &PeerConfig,
    clock: &EngineHandle,
    config_path: &Path,
) -> Result<(ProcessOutputStream, ProcessStdin), ServeError> {
    let sshd = config.sshd.as_deref().ok_or(ServeError::Spawn)?;
    let (program, arguments) = config::sshd_command(sshd, config_path);
    let spec = ProcessSpec {
        command: program.to_string_lossy().into_owned(),
        args: arguments
            .iter()
            .map(|argument| argument.to_string_lossy().into_owned())
            .collect(),
        env: HashMap::new(),
        working_dir: None,
        label: Some("bridge-sshd".to_owned()),
    };
    let blocking = clock.blocking_work_sender();
    let (mut output, stdin) =
        spawn_process_stream(&blocking, spec).map_err(|_| ServeError::Spawn)?;
    match output.recv().await {
        Some(ProcessOutput::Started { .. }) => Ok((output, stdin)),
        Some(ProcessOutput::SpawnFailed { .. }) | Some(ProcessOutput::Error { .. }) => {
            let _ = output.cancel();
            Err(ServeError::Spawn)
        }
        Some(_) => {
            let _ = output.cancel();
            Err(ServeError::Spawn)
        }
        None => {
            let _ = output.cancel();
            Err(ServeError::Spawn)
        }
    }
}

async fn tunnel(
    output: &mut ProcessOutputStream,
    stdin: &mut ProcessStdin,
    client: &mut (impl AsyncRead + Unpin),
    peer: &mut (impl AsyncWrite + Unpin),
    clock: &EngineHandle,
    idle: Duration,
) -> Result<(), ServeError> {
    let (activity, mut activity_rx) = watch::channel(());
    let up_activity = activity.clone();
    let down_activity = activity.clone();
    let up = async {
        let mut buffer = vec![0u8; 16 * 1024];
        loop {
            let read = client.read(&mut buffer).await?;
            if read == 0 {
                break;
            }
            up_activity.send_replace(());
            stdin.write_all(buffer[..read].to_vec()).await?;
        }
        stdin.close().await?;
        Ok::<(), io::Error>(())
    };
    let down = async {
        loop {
            match output.recv().await {
                Some(ProcessOutput::Stdout(bytes)) => {
                    if !bytes.is_empty() {
                        down_activity.send_replace(());
                    }
                    peer.write_all(&bytes).await?;
                }
                Some(ProcessOutput::Stderr(bytes)) => {
                    // `sshd -e` diagnostics belong on the peer's stderr,
                    // never in the SSH byte stream, and never count as
                    // session activity.
                    let _ = io::stderr().write_all(&bytes);
                }
                Some(ProcessOutput::Started { .. }) => {}
                Some(ProcessOutput::Exited { status }) => {
                    if matches!(status, ExitStatus::Unknown) {
                        return Err(io::Error::other("sshd exited without status"));
                    }
                    break;
                }
                Some(ProcessOutput::SpawnFailed { error })
                | Some(ProcessOutput::Error { error }) => {
                    return Err(io::Error::other(error));
                }
                None => break,
            }
        }
        peer.shutdown().await
    };
    tokio::pin!(up, down);
    let mut up_done = false;
    loop {
        tokio::select! {
            result = &mut up, if !up_done => {
                result?;
                up_done = true;
            }
            result = &mut down => {
                result?;
                return Ok(());
            }
            changed = activity_rx.changed() => {
                // Any activity restarts the silence window below.
                let _ = changed;
            }
            _ = clock.timer(idle) => {
                return Err(ServeError::Idle);
            }
        }
    }
}

async fn write_refusal(
    writer: &mut (impl AsyncWrite + Unpin),
    reply: BridgeReply,
) -> Result<(), ServeError> {
    wire::write_reply(writer, &reply).await?;
    writer.flush().await?;
    Ok(())
}

fn denied(reason: &str) -> BridgeReply {
    BridgeReply::Denied {
        reason: reason.to_owned(),
    }
}

fn unavailable(reason: &str) -> BridgeReply {
    BridgeReply::Unavailable {
        reason: reason.to_owned(),
    }
}

/// Bridge advertisement for `Describe`. `None` when the peer cannot serve a
/// session at all (no sshd or no accounts).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg(test)]
pub struct BridgeInfo {
    pub version: u16,
    pub sshd_version: String,
    pub accounts: Vec<String>,
}

#[cfg(test)]
pub fn describe_info(config: &PeerConfig) -> Option<BridgeInfo> {
    config.available().then(|| BridgeInfo {
        version: wire::PROTOCOL_VERSION,
        sshd_version: config.sshd_version.clone(),
        accounts: config.accounts.clone(),
    })
}
