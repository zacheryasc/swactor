use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
#[cfg(not(test))]
use distribution::types::MemberState;
#[cfg(not(test))]
use iroh::PublicKey;
#[cfg(test)]
use iroh::PublicKey;
#[cfg(not(test))]
use iroh::endpoint::{ConnectOptions, Connection, RecvStream, SendStream};
#[cfg(not(test))]
use iroh::{EndpointAddr, RelayUrl};
use iroh_driver::IrohDriver;
use swactor_engine::BlockingWorkSender;
use swactor_engine::{EngineHandle, TaskSpawner};
use swactor_process::spawn_terminal_stream;
use swactor_process::{
    ExitStatus, ProcessOutput, ProcessOutputStream, ProcessSpec, TerminalInput, TerminalSize,
};
#[cfg(not(target_os = "linux"))]
use swactor_process::{ProcessStdin, spawn_process_stream};
use tokio::io::{AsyncRead, AsyncWrite};

#[cfg(not(test))]
use crate::build_info;
#[cfg(not(test))]
use crate::cluster::Membership;
#[cfg(not(test))]
use crate::local_control::{self, Listener, LocalStream};
use crate::observability::{Observability, SessionGuard};
use crate::protocol::{
    Family, Frame, MAX_DATA, SessionKind, SessionReader, ShellWire, read_frame, read_frame_reusing,
    session_reader, write_frame, write_wire,
};
use switchboard::access::{Access, Capability};
use switchboard::authority::{self, Authority, StreamLease};

#[cfg(not(test))]
use timing::{Role, StartupSpan, Timings, selected_path};
use timing::{Span, Stage, Stages, measure};

#[cfg(all(not(test), target_os = "linux"))]
mod contained;
#[cfg(all(not(test), target_os = "linux"))]
mod linux;
mod timing;
#[cfg(not(test))]
mod transport;
#[cfg(all(not(test), target_os = "linux"))]
pub(crate) use linux::run_helper as run_containment_helper;

#[cfg(not(test))]
pub const ALPN: &[u8] = b"swactor/shell/1";
pub(crate) const REUSABLE_ALPN: &[u8] = b"swactor/shell/2";

#[cfg(not(test))]
pub(crate) use transport::Connections;

pub struct Service {
    #[cfg(all(not(test), target_os = "linux"))]
    pub runtime: swactor::runtime::Runtime,
    #[cfg(all(not(test), target_os = "linux"))]
    pub next_lease: std::sync::atomic::AtomicU64,
    #[cfg(all(not(test), target_os = "linux"))]
    pub host_admin: bool,
    #[cfg(not(test))]
    pub tasks: TaskSpawner,
    pub clock: EngineHandle,
    pub driver: Arc<IrohDriver>,
    #[cfg(not(test))]
    pub membership: Membership,
    pub access: Access,
    /// Production authority shared by every service. `None` only in the
    /// in-process test fixtures, which drive the pure gate predicates.
    pub authority: Option<Arc<Authority>>,
    #[cfg(not(test))]
    pub peer_map: distribution::peer_record_actor::PeerMap,
    #[cfg(not(test))]
    pub relay: Option<RelayUrl>,
    #[cfg(not(test))]
    pub names: Arc<crate::names::NameBindings>,
    pub name: String,
    pub shell: String,
    pub observability: Observability,
    #[cfg(not(test))]
    pub measurement: crate::measurement::Source,
    #[cfg(not(test))]
    pub measurement_lease: crate::measurement::LeaseSlot,
    #[cfg(not(test))]
    pub connections: Connections,
    #[cfg(not(test))]
    pub copy_slots: tokio::sync::Semaphore,
}

enum SessionRequest {
    Login,
    Exec {
        program: String,
        args: Vec<String>,
    },
    Shell {
        command: Option<String>,
        env: Vec<(String, String)>,
        cwd: Option<String>,
    },
}

/// Empty answer for a peer that predates the feature query.
#[cfg(not(test))]
pub(crate) fn empty_features_reply() -> Frame {
    use crate::sshshim::features;
    Frame::FeaturesReply {
        protocol: features::PROTOCOL_VERSION,
        features: 0,
    }
}

/// Native capabilities this build answers. Copy remains delegated, so
/// `NATIVE_COPY` is deliberately absent.
pub(crate) fn features_reply() -> Frame {
    use crate::sshshim::features;
    Frame::FeaturesReply {
        protocol: features::PROTOCOL_VERSION,
        features: features::NATIVE_V2 | features::SHELL_OPEN_V2 | features::KEEPALIVE,
    }
}

/// Dial controls carried by `ShellOpenV2`; v1 requests keep the historical
/// semantics: one attempt, no deadline, no address-family filter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ShellDial {
    pub(crate) timeout: Option<Duration>,
    pub(crate) attempts: u16,
    pub(crate) family: Family,
}

impl ShellDial {
    pub(crate) fn from_frame(frame: &Frame) -> Self {
        match frame {
            Frame::ShellOpenV2 {
                connect_timeout_ms,
                connection_attempts,
                family,
                ..
            } => Self {
                timeout: (*connect_timeout_ms != 0)
                    .then(|| Duration::from_millis(u64::from(*connect_timeout_ms))),
                attempts: *connection_attempts,
                family: *family,
            },
            _ => Self {
                timeout: None,
                attempts: 1,
                family: Family::Any,
            },
        }
    }
}

/// Keep only direct addresses of the requested family. `Any` preserves every
/// advertised address. A pinned family with no match is a hard failure.
pub(crate) fn filter_family(
    addrs: &[std::net::SocketAddr],
    family: Family,
) -> Result<Vec<std::net::SocketAddr>> {
    let selected: Vec<_> = addrs
        .iter()
        .copied()
        .filter(|addr| match family {
            Family::Any => true,
            Family::Inet => addr.is_ipv4(),
            Family::Inet6 => addr.is_ipv6(),
        })
        .collect();
    if family != Family::Any && selected.is_empty() {
        bail!("peer has no address for the requested family");
    }
    Ok(selected)
}

/// One connection attempt: dial and open the shell stream.
pub(crate) trait DialAttempt {
    type Output;
    fn run(&mut self) -> impl Future<Output = Result<Self::Output>> + Send;
}

/// Retry the dial `max(1, attempts)` times. The shell request and `Ready`
/// handshake run after this loop, so a lost `Ready` can never replay a
/// command. The attempt owns its dial deadline so the audited timer boundary
/// stays at the concrete network operation.
pub(crate) async fn run_dial_attempts<A>(attempts: u16, attempt: &mut A) -> Result<A::Output>
where
    A: DialAttempt + Send,
    A::Output: Send,
{
    let total = attempts.max(1);
    let mut last_error = None;
    for _ in 0..total {
        match attempt.run().await {
            Ok(output) => return Ok(output),
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("connection attempts exhausted")))
}

#[cfg(not(test))]
struct DirectSession {
    wire: transport::ShellStream,
    _guard: ConnectionGuard,
    _registration: iroh_driver::ConnectionRegistration,
}

#[cfg(not(test))]
enum OpenedShell {
    Cached(Arc<transport::ShellConnection>, transport::ShellStream),
    Direct(DirectSession),
}

/// One native dial attempt. The correlated v2 open and `Ready` wait run once,
/// after the retry loop.
#[cfg(not(test))]
struct V2Attempt<'a> {
    service: &'a Service,
    peer: PublicKey,
    family: Family,
    dial: ShellDial,
}

#[cfg(not(test))]
impl V2Attempt<'_> {
    /// Dials and opens the QUIC stream once. Retries cover only this
    /// connection phase; the shell request is written after the loop so a
    /// lost `Ready` can never replay a command.
    async fn attempt_once(&mut self) -> Result<DirectSession> {
        let address = self.service.dial_address(self.peer, self.family).await?;
        let connection = self.service.connect_addr(address, false).await?;
        if !family_path_ok(&connection, self.family) {
            connection.close(1u32.into(), b"address family mismatch");
            bail!("peer connected over the wrong address family");
        }
        let registration = self
            .service
            .driver
            .transport_observer()
            .register(&connection);
        let (send, recv) = connection.open_bi().await?;
        Ok(DirectSession {
            wire: transport::ShellStream { send, recv },
            _guard: ConnectionGuard(connection),
            _registration: registration,
        })
    }
}

#[cfg(not(test))]
impl DialAttempt for V2Attempt<'_> {
    type Output = DirectSession;

    async fn run(&mut self) -> Result<DirectSession> {
        let clock = self.service.clock.clone();
        let timeout = self.dial.timeout;
        match timeout {
            Some(limit) => clock
                .timeout(limit, self.attempt_once())
                .await
                .map_err(|_| anyhow::anyhow!("remote node connection timed out"))?,
            None => self.attempt_once().await,
        }
    }
}

/// The selected direct path must match a pinned family. Relay paths are
/// family-agnostic from the peer's perspective and are accepted.
#[cfg(not(test))]
fn family_path_ok(connection: &Connection, family: Family) -> bool {
    if family == Family::Any {
        return true;
    }
    connection
        .paths()
        .iter()
        .filter(|path| path.is_selected())
        .all(|path| match path.remote_addr() {
            iroh::TransportAddr::Ip(addr) => match family {
                Family::Any => true,
                Family::Inet => addr.is_ipv4(),
                Family::Inet6 => addr.is_ipv6(),
            },
            _ => true,
        })
}

#[cfg(not(test))]
impl OpenedShell {
    fn connection(&self) -> Connection {
        match self {
            Self::Cached(connection, _) => connection.transport().clone(),
            Self::Direct(session) => session._guard.0.clone(),
        }
    }

    fn wire(&mut self) -> &mut transport::ShellStream {
        match self {
            Self::Cached(_, wire) => wire,
            Self::Direct(session) => &mut session.wire,
        }
    }
}

impl Service {
    #[cfg(not(test))]
    pub async fn run(self: Arc<Self>) -> Result<()> {
        let mut listener = Some(
            local_control::bind()
                .await
                .context("start local control socket")?,
        );
        let mut ingress = self.driver.ingress_changed();
        loop {
            let accepted = [ALPN, REUSABLE_ALPN]
                .into_iter()
                .flat_map(|alpn| self.driver.drain_accepted_for_alpn(alpn));
            for (peer, connection) in accepted {
                // Transport admission is a prerequisite, never a capability.
                // The shared authority records the connection and owns the
                // lifecycle slot the request path keys streams against.
                let authority = self
                    .authority
                    .as_ref()
                    .context("production shell service has no authority")?
                    .clone();
                let Some(authorization) =
                    authority.authorize_connection(&PublicKey::from_bytes(&peer.0)?, None)
                else {
                    connection.close(1u32.into(), b"admission denied");
                    continue;
                };
                let conn_slot = authorization.connection_id();
                authorization.spawn(&self.tasks, connection.clone());
                let service = self.clone();
                let registration = self.driver.transport_observer().register(&connection);
                self.tasks.spawn(async move {
                    let _registration = registration;
                    while let Ok((mut send, mut recv)) = connection.accept_bi().await {
                        let service = service.clone();
                        let connection = connection.clone();
                        service.tasks.clone().spawn(async move {
                            #[cfg(target_os = "linux")]
                            let result = service
                                .request(conn_slot, &connection, &mut recv, &mut send)
                                .await;
                            #[cfg(not(target_os = "linux"))]
                            let result = tokio::select! {
                                result = service.request(conn_slot, &connection, &mut recv, &mut send) => result,
                                _ = connection.closed() => return,
                            };
                            if let Err(error) = result {
                                eprintln!("Remote shell: {error:#}");
                                let _ = write_frame(&mut send, &error_frame(error)).await;
                            }
                            let _ = send.finish();
                        });
                    }
                });
            }
            tokio::select! {
                changed = ingress.changed() => { changed.context("shell transport closed")?; }
                accepted = accept_local(&mut listener) => {
                    let stream = accepted?;
                    let service = self.clone();
                    self.tasks.spawn(async move {
                        if let Err(error) = service.local_session(stream).await {
                            eprintln!("Local control: {error:#}");
                        }
                    });
                }
            }
        }
    }

    pub(crate) async fn request(
        &self,
        #[cfg(not(test))] conn_slot: u32,
        #[cfg(not(test))] connection: &Connection,
        #[cfg(not(test))] recv: &mut RecvStream,
        #[cfg(not(test))] send: &mut SendStream,
        #[cfg(test)] recv: &mut (impl AsyncRead + Unpin),
        #[cfg(test)] send: &mut impl ShellWire,
        #[cfg(test)] conn_slot: u32,
        #[cfg(test)] peer: &PublicKey,
    ) -> Result<()> {
        #[cfg(not(test))]
        let peer = connection.remote_id();
        #[cfg(test)]
        let peer = *peer;
        #[cfg(not(test))]
        let node_authority = self
            .authority
            .as_ref()
            .context("production shell service has no authority")?
            .clone();
        #[cfg(test)]
        let node_authority = self.authority.clone();
        let mut stream_lease: Option<StreamLease> = None;
        // One deadline covers the whole preamble, including any number of
        // capability queries before the opening request.
        let mut features_answered = false;
        let request = self
            .clock
            .timeout(Duration::from_secs(10), async {
                loop {
                    let Some(request) = read_frame(recv).await? else {
                        if features_answered {
                            return Ok::<Option<Frame>, anyhow::Error>(None);
                        }
                        bail!("shell request closed");
                    };
                    if !matches!(request, Frame::Features) {
                        return Ok(Some(request));
                    }
                    features_answered = true;
                    write_frame(send, &features_reply()).await?;
                }
            })
            .await
            .map_err(|_| anyhow::anyhow!("shell request timed out"))??;
        let Some(mut request) = request else {
            return Ok(());
        };
        #[cfg(not(test))]
        let mut session_id = None;
        if let Frame::SessionId(id) = request {
            // Check before echoing anything: an unauthorized peer must not
            // receive an application response on a denied stream.
            // A session-id pre-negotiation is a permission probe, not a
            // stream: the real shell/copy stream is opened only once the
            // request type is known.
            if !authority::stream_allowed(&self.access, &peer, Capability::Shell, true) {
                #[cfg(not(test))]
                connection.close(1u32.into(), b"unauthorized: shell capability required");
                return Ok(());
            }
            #[cfg(not(test))]
            {
                session_id = Some(id);
            }
            write_frame(send, &Frame::SessionId(id)).await?;
            request = self
                .clock
                .timeout(Duration::from_secs(10), read_frame(recv))
                .await
                .map_err(|_| anyhow::anyhow!("session request timed out"))??
                .context("session request closed")?;
        }
        if matches!(&request, Frame::CopyPut { .. } | Frame::CopyGet { .. }) {
            #[cfg(not(test))]
            let mut lease =
                node_authority.begin_stream(conn_slot, Capability::Copy, &node_authority.node());
            #[cfg(test)]
            let mut lease = node_authority.as_ref().and_then(|authority| {
                authority.begin_stream(conn_slot, Capability::Copy, &authority.node())
            });
            let authorized = match lease.as_mut() {
                Some(lease) => lease.start(),
                #[cfg(test)]
                None => authority::stream_allowed(&self.access, &peer, Capability::Copy, true),
                #[cfg(not(test))]
                None => false,
            };
            if !authorized {
                #[cfg(not(test))]
                connection.close(1u32.into(), b"unauthorized: copy capability required");
                return Ok(());
            }
            stream_lease = lease;
        }
        let (target, size, session_request) = match request {
            request @ (Frame::Echo(_) | Frame::Sample { .. }) => {
                // Telemetry frames can ride the reusable shell transport. The
                // model has no telemetry stream capability: telemetry is a
                // connection gate, covered by the dedicated telemetry ALPN and
                // its production trace. This frame-level re-check is the
                // declared abstraction in PRODUCTION_MAPPING.md.
                if !authority::stream_allowed(&self.access, &peer, Capability::Telemetry, true) {
                    // Reject this auxiliary stream without cancelling unrelated
                    // authorized sessions on the same shell connection.
                    return Ok(());
                }
                if let Some(lease) = stream_lease.as_ref() {
                    let _ = lease.effect();
                }
                return self.observability.respond(request, recv, send).await;
            }
            Frame::Describe => {
                write_frame(send, &Frame::Name(self.name.clone())).await?;
                return Ok(());
            }
            #[cfg(not(test))]
            request @ (Frame::CopyPut { .. } | Frame::CopyGet { .. }) => {
                let _slot = self
                    .copy_slots
                    .try_acquire()
                    .context("file copy capacity exhausted")?;
                if let Some(lease) = stream_lease.as_ref() {
                    let _ = lease.effect();
                }
                return crate::file_copy::serve(
                    true,
                    &self.driver.listen_addr(),
                    request,
                    recv,
                    send,
                    &self.clock,
                )
                .await;
            }
            Frame::Open { target } => (target, None, SessionRequest::Login),
            Frame::OpenTerminal { target, size } => (target, Some(size), SessionRequest::Login),
            Frame::Exec {
                target,
                program,
                args,
            } => (target, None, SessionRequest::Exec { program, args }),
            Frame::ShellOpen {
                target,
                command,
                pty,
                size,
                env,
                cwd,
            } => {
                ensure!(
                    pty == size.is_some(),
                    "shell open terminal size must match its PTY flag"
                );
                (
                    target,
                    size,
                    SessionRequest::Shell {
                        command: command.map(|parts| parts.join(" ")),
                        env,
                        cwd,
                    },
                )
            }
            Frame::ShellOpenV2 {
                target,
                command,
                terminal,
                env,
                cwd,
                ..
            } => (
                target,
                terminal,
                SessionRequest::Shell { command, env, cwd },
            ),
            _ => bail!("expected a shell or exec open request"),
        };
        ensure!(
            target == self.driver.listen_addr(),
            "shell request targets another node"
        );
        #[cfg(not(test))]
        let shell_stream =
            node_authority.begin_stream(conn_slot, Capability::Shell, &node_authority.node());
        #[cfg(test)]
        let shell_stream = node_authority.as_ref().and_then(|authority| {
            authority.begin_stream(conn_slot, Capability::Shell, &authority.node())
        });
        let shell_authorized = match shell_stream.as_ref() {
            Some(lease) => lease.start(),
            #[cfg(test)]
            None => authority::stream_allowed(&self.access, &peer, Capability::Shell, true),
            #[cfg(not(test))]
            None => false,
        };
        if !shell_authorized {
            #[cfg(not(test))]
            connection.close(1u32.into(), b"unauthorized: shell capability required");
            return Ok(());
        }
        #[cfg(not(test))]
        let session_lease =
            node_authority.begin_session(peer, Capability::Shell, &node_authority.node());
        #[cfg(test)]
        let session_lease = node_authority.as_ref().and_then(|authority| {
            authority.begin_session(peer, Capability::Shell, &authority.node())
        });
        let session_authorized = match session_lease.as_ref() {
            Some(_) => true,
            #[cfg(test)]
            None => authority::session_allowed(&self.access, &peer, Capability::Shell, true),
            #[cfg(not(test))]
            None => false,
        };
        if !session_authorized {
            #[cfg(not(test))]
            connection.close(1u32.into(), b"unauthorized: shell capability required");
            return Ok(());
        }
        if let Some(lease) = session_lease.as_ref() {
            let _ = lease.effect();
        }
        if let Some(stream) = shell_stream.as_ref() {
            let _ = stream.effect();
        }
        let spec = match session_request {
            SessionRequest::Exec { program, args } => ProcessSpec {
                command: program,
                args,
                env: Default::default(),
                working_dir: None,
                label: Some("remote-exec".to_owned()),
            },
            SessionRequest::Shell { command, env, cwd } => {
                let mut spec = match command {
                    Some(command) => shell_command_spec(&self.shell, &command),
                    None => shell_spec(&self.shell, size.is_some()),
                };
                spec.env.extend(env);
                spec.working_dir = cwd.map(std::path::PathBuf::from);
                spec
            }
            SessionRequest::Login => shell_spec(&self.shell, size.is_some()),
        };
        #[cfg(not(test))]
        let mut timings = Timings::enabled(Role::Member, session_id);
        #[cfg(all(not(test), target_os = "linux"))]
        if !self.host_admin {
            let result = self
                .serve_contained(
                    connection,
                    target.parse()?,
                    (recv, send),
                    spec,
                    size,
                    timings.as_mut(),
                )
                .await;
            if let Some(timings) = timings.as_mut() {
                timings.path_at_end = Some(selected_path(connection));
            }
            return result;
        }
        self.serve_direct(
            #[cfg(not(test))]
            connection,
            (recv, send),
            spec,
            size,
            #[cfg(not(test))]
            timings.as_mut(),
        )
        .await
    }

    async fn serve_direct(
        &self,
        #[cfg(not(test))] connection: &Connection,
        (recv, send): (&mut (impl AsyncRead + Unpin), &mut impl ShellWire),
        spec: ProcessSpec,
        size: Option<TerminalSize>,
        #[cfg(not(test))] mut timings: Option<&mut Timings>,
    ) -> Result<()> {
        let result = async {
            let mut session = {
                #[cfg(not(test))]
                let _submit = StartupSpan::start(
                    timings
                        .as_mut()
                        .map(|timings| &mut timings.launch_submit_us),
                );
                start_session(self.clock.blocking_work_sender(), spec, size)?
            };
            {
                #[cfg(not(test))]
                let _confirm = StartupSpan::start(
                    timings
                        .as_mut()
                        .map(|timings| &mut timings.launch_confirm_us),
                );
                match session
                    .events
                    .process
                    .recv()
                    .await
                    .context("remote shell ended before starting")?
                {
                    ProcessOutput::Started { .. } => {}
                    ProcessOutput::SpawnFailed { error } | ProcessOutput::Error { error } => {
                        bail!("{error}")
                    }
                    _ => bail!("remote shell ended before starting"),
                }
            }
            write_frame(send, &Frame::Ready).await?;
            #[cfg(not(test))]
            if let Some(timings) = timings.as_mut() {
                timings.path_at_ready = Some(selected_path(connection));
            }
            #[cfg(not(test))]
            let disconnected = connection.closed();
            #[cfg(test)]
            let disconnected = std::future::pending::<()>();
            let (ack_sender, mut ack_receiver) = tokio::sync::mpsc::unbounded_channel();
            tokio::select! {
                _ = disconnected => Ok(()),
                result = receive_input_acked(recv, &mut session.input, &ack_sender) => result,
                result = session_output_acked(
                    send,
                    &mut session.events,
                    &mut ack_receiver,
                    #[cfg(not(test))]
                    timings.as_deref_mut(),
                ) => result,
            }
        }
        .await;
        #[cfg(not(test))]
        if let Some(timings) = timings.as_mut() {
            timings.path_at_end = Some(selected_path(connection));
        }
        result
    }

    #[cfg(not(test))]
    async fn dial(&self, peer: PublicKey, reusable: bool) -> Result<Connection> {
        let mut address = EndpointAddr::new(peer);
        if let Some(relay) = &self.relay {
            address = address.with_relay_url(relay.clone());
        }
        self.clock
            .timeout(
                Duration::from_secs(10),
                self.connect_addr(address, reusable),
            )
            .await
            .map_err(|_| anyhow::anyhow!("remote node connection timed out"))?
    }

    #[cfg(not(test))]
    async fn connect_addr(&self, address: EndpointAddr, reusable: bool) -> Result<Connection> {
        let (alpn, options) = if reusable {
            (
                REUSABLE_ALPN,
                ConnectOptions::new().with_additional_alpns(vec![ALPN.to_vec()]),
            )
        } else {
            (ALPN, ConnectOptions::new())
        };
        let connecting = self
            .driver
            .endpoint()
            .connect_with_opts(address, alpn, options)
            .await?;
        Ok(connecting.await?)
    }

    /// Resolve the peer's known direct addresses and apply the address-family
    /// filter before dialing. `remote_info` only returns recently-used
    /// addresses, so a pinned family with none is a hard failure rather than a
    /// silent fallback to another family.
    #[cfg(not(test))]
    async fn dial_address(&self, peer: PublicKey, family: Family) -> Result<EndpointAddr> {
        let mut address = EndpointAddr::new(peer);
        if let Some(relay) = &self.relay {
            address = address.with_relay_url(relay.clone());
        }
        let mut direct = Vec::new();
        if let Some(info) = self.driver.endpoint().remote_info(peer).await {
            for entry in info.into_addrs() {
                if let iroh::TransportAddr::Ip(addr) = entry.into_addr() {
                    direct.push(addr);
                }
            }
        }
        for addr in filter_family(&direct, family)? {
            address = address.with_ip_addr(addr);
        }
        Ok(address)
    }

    #[cfg(not(test))]
    async fn describe(&self, peer: PublicKey) -> Result<String> {
        let connection = ConnectionGuard(self.dial(peer, false).await?);
        let _registration = self.observability.register_connection(&connection.0);
        self.clock
            .timeout(Duration::from_secs(3), async {
                let (mut send, mut recv) = connection.0.open_bi().await?;
                write_frame(&mut send, &Frame::Describe).await?;
                match read_frame(&mut recv).await? {
                    Some(Frame::Name(name)) => Ok(name),
                    Some(Frame::Error(error)) => bail!("{error}"),
                    _ => bail!("invalid node description"),
                }
            })
            .await
            .map_err(|_| anyhow::anyhow!("node description timed out"))?
    }

    #[cfg(not(test))]
    async fn resolve(&self, target: &str) -> Result<PublicKey> {
        if let Ok(peer) = target.parse::<PublicKey>() {
            return Ok(peer);
        }
        let names = self.names.clone();
        if let Some(peer) = names.lookup(target) {
            return Ok(peer);
        }
        let peers: Vec<_> = self
            .membership
            .borrow()
            .iter()
            .filter(|(peer, state)| {
                **state == MemberState::Alive
                    && **peer != self.driver.node_id()
                    && self
                        .access
                        .is_admitted(&PublicKey::from_bytes(&peer.0).expect("node identity"))
            })
            .map(|(peer, _)| *peer)
            .collect();
        let mut found = None;
        for peer in peers {
            let peer = PublicKey::from_bytes(&peer.0)?;
            if let Ok(name) = self.describe(peer).await
                && name == target
            {
                ensure!(
                    found.is_none(),
                    "multiple nodes named {target}; use the full public node ID"
                );
                found = Some(peer);
            }
        }
        let peer = found.with_context(|| {
            format!(
                "no reachable node named {target}; check the dashboard or use its public node ID"
            )
        })?;
        self.update_name(target.to_owned(), Some(peer)).await?;
        Ok(peer)
    }

    #[cfg(not(test))]
    async fn update_name(&self, name: String, peer: Option<PublicKey>) -> Result<()> {
        let names = self.names.clone();
        let (done, receive) = tokio::sync::oneshot::channel();
        self.clock
            .blocking_work_sender()
            .submit(Box::new(move || {
                let result = match peer {
                    Some(peer) => names.remember(name, peer).map(|_| ()),
                    None => names.forget(&name),
                };
                let _ = done.send(result);
            }))
            .map_err(|_| anyhow::anyhow!("node engine stopped before persisting the name"))?;
        receive.await.context("name persistence stopped")?
    }

    #[cfg(not(test))]
    async fn local_session(&self, mut stream: LocalStream) -> Result<()> {
        let mut raw_response = false;
        let result = async {
            let mut described = false;
            let mut request = loop {
                let request = self
                    .clock
                    .timeout(Duration::from_secs(10), read_frame(&mut stream))
                    .await
                    .map_err(|_| anyhow::anyhow!("local shell request timed out"))??
                    .context("local shell request closed")?;
                match request {
                    Frame::Describe => {
                        // The client probes the daemon build before opening a
                        // session, so a stale daemon fails with a restart
                        // instruction instead of a frame-level parse error.
                        write_frame(&mut stream, &Frame::Version(build_info::VERSION.to_owned()))
                            .await?;
                        described = true;
                    }
                    Frame::Features => {
                        write_frame(&mut stream, &features_reply()).await?;
                    }
                    Frame::BridgeOpen { peer, probe } => {
                        let peer = PublicKey::from_bytes(&peer)?;
                        let address = self.dial_address(peer, Family::Any).await?;
                        raw_response = true;
                        return crate::sshshim::bridge::relay_local(
                            &self.driver, &self.clock, address, probe, &mut stream,
                        ).await;
                    }
                    Frame::FeatureQuery { target } => {
                        let reply = async {
                            let peer = self.resolve(&target).await?;
                            let (_transport, mut wire) = self.open_session(peer).await?;
                            let reply = self
                                .clock
                                .timeout(Duration::from_secs(10), async {
                                    write_frame(&mut wire.send, &Frame::Features).await?;
                                    read_frame(&mut wire.recv).await
                                })
                                .await
                                .map_err(|_| anyhow::anyhow!("feature query timed out"))??;
                            Ok::<Frame, anyhow::Error>(match reply {
                                Some(reply @ Frame::FeaturesReply { .. }) => reply,
                                Some(Frame::Error(_)) | None => empty_features_reply(),
                                Some(_) => bail!("peer sent an invalid feature reply"),
                            })
                        }
                        .await
                        .unwrap_or_else(|_| empty_features_reply());
                        write_frame(&mut stream, &reply).await?;
                        return Ok(());
                    }
                    Frame::MeasureBegin { run_id, level } => {
                        return crate::measurement::serve(
                            &self.measurement, &self.measurement_lease, described,
                            &mut stream, run_id, level,
                        ).await;
                    }
                    Frame::ForgetName { name } => {
                        self.update_name(name, None).await?;
                        write_frame(&mut stream, &Frame::Ready).await?;
                        return Ok(());
                    }
                    Frame::Admin(bytes) => {
                        let authority = self
                            .authority
                            .as_ref()
                            .context("production shell service has no authority")?
                            .clone();
                        let peer_map = self.peer_map.clone();
                        let name = self.name.clone();
                        let (done, receive) = tokio::sync::oneshot::channel();
                        self.clock
                            .blocking_work_sender()
                            .submit(Box::new(move || {
                                let _ = done.send(crate::admin::handle(
                                    &authority,
                                    &peer_map,
                                    &name,
                                    &bytes,
                                ));
                            }))
                            .map_err(|_| anyhow::anyhow!("node engine stopped before admin command"))?;
                        let response = receive
                            .await
                            .context("admin task stopped unexpectedly")??;
                        write_frame(&mut stream, &Frame::AdminResult(response)).await?;
                        return Ok(());
                    }
                    mut request @ (Frame::CopyPut { .. } | Frame::CopyGet { .. }) => {
                        let _slot = self.copy_slots.try_acquire().context("file copy capacity exhausted")?;
                        let target = match &mut request {
                            Frame::CopyPut { target, .. } | Frame::CopyGet { target, .. } => target,
                            _ => unreachable!(),
                        };
                        let peer = self.resolve(target).await?;
                        *target = peer.to_string();
                        let (_transport, mut wire) = self.open_session(peer).await?;
                        return crate::file_copy::relay(
                            &mut stream, &mut wire.recv, &mut wire.send, request, &mut raw_response, &self.clock,
                        ).await;
                    }
                    request @ (Frame::Open { .. }
                    | Frame::Exec { .. }
                    | Frame::OpenTerminal { .. }
                    | Frame::ShellOpen { .. }
                    | Frame::ShellOpenV2 { .. }) => break request,
                    _ => bail!("expected a shell or exec open request"),
                }
            };
            let exec = matches!(request, Frame::Exec { .. })
                || matches!(
                    &request,
                    Frame::ShellOpen {
                        command: Some(_),
                        ..
                    }
                )
                || matches!(
                    &request,
                    Frame::ShellOpenV2 {
                        command: Some(_),
                        ..
                    }
                );
            let (target, terminal) = match &mut request {
                Frame::Open { target } | Frame::Exec { target, .. } => (target, false),
                Frame::OpenTerminal { target, .. } => (target, true),
                Frame::ShellOpen { target, pty, .. } => (target, *pty),
                Frame::ShellOpenV2 { target, terminal, .. } => (target, terminal.is_some()),
                _ => bail!("expected a shell or exec open request"),
            };
            let peer = self.resolve(target).await?;
            *target = peer.to_string();
            let observation = self.observability.session(peer.to_string(), exec);
            let mut timings = Timings::enabled(Role::Operator, Some(observation.id()));
            let v2 = matches!(request, Frame::ShellOpenV2 { .. });
            let dial = ShellDial::from_frame(&request);
            let mut opened = if v2 {
                let mut attempt = V2Attempt {
                    service: self,
                    peer,
                    family: dial.family,
                    dial,
                };
                let direct = {
                    let _dial =
                        StartupSpan::start(timings.as_mut().map(|timings| &mut timings.dial_us));
                    run_dial_attempts(dial.attempts, &mut attempt).await?
                };
                OpenedShell::Direct(direct)
            } else {
                let (transport, wire) = {
                    let _dial =
                        StartupSpan::start(timings.as_mut().map(|timings| &mut timings.dial_us));
                    self.open_session(peer).await?
                };
                OpenedShell::Cached(transport, wire)
            };
            let connection = opened.connection();
            if let Some(timings) = timings.as_mut() {
                timings.path_at_dial = Some(selected_path(&connection));
            }
            match &mut opened {
                OpenedShell::Direct(direct) => {
                    let startup = {
                        let _ready = StartupSpan::start(
                            timings.as_mut().map(|timings| &mut timings.ready_us),
                        );
                        self.start_remote(&mut direct.wire, &mut stream, observation.id(), &request)
                            .await
                    };
                    startup?;
                }
                OpenedShell::Cached(transport, wire) => {
                    let startup = {
                        let _ready = StartupSpan::start(
                            timings.as_mut().map(|timings| &mut timings.ready_us),
                        );
                        self.start_remote(wire, &mut stream, observation.id(), &request)
                            .await
                    };
                    if let Err(error) = startup {
                        // A later explicit request can redial. Never replay
                        // this request or close the transport out from under
                        // an active sibling.
                        self.connections.forget(transport);
                        return Err(error);
                    }
                }
            }
            if let Some(timings) = timings.as_mut() {
                timings.path_at_ready = Some(selected_path(&connection));
            }
            observation.ready();
            write_frame(&mut stream, &Frame::Ready).await?;
            let (mut local_read, mut local_write) = local_control::split(&mut stream);
            let wire = opened.wire();
            let result = tokio::select! {
                result = forward_input(&mut local_read, &mut wire.send, terminal, Some(&observation)) => result,
                result = self.forward_output(&mut wire.recv, &mut local_write, Some(&observation), timings.as_mut()) => result,
            };
            if let Some(timings) = timings.as_mut() {
                timings.path_at_end = Some(selected_path(&connection));
            }
            result
        }
        .await;
        if let Err(error) = result {
            if raw_response {
                // Never inject shell frames into raw file or SSH bytes.
                return Err(error);
            }
            write_frame(&mut stream, &error_frame(error)).await?;
        }
        Ok(())
    }

    #[cfg(not(test))]
    async fn start_remote(
        &self,
        wire: &mut transport::ShellStream,
        local: &mut LocalStream,
        id: u64,
        request: &Frame,
    ) -> Result<()> {
        write_frame(&mut wire.send, &Frame::SessionId(id)).await?;
        write_frame(&mut wire.send, request).await?;
        let correlation = self
            .clock
            .timeout(Duration::from_secs(10), read_frame(&mut wire.recv))
            .await
            .map_err(|_| anyhow::anyhow!("session correlation timed out"))??;
        ensure!(
            correlation == Some(Frame::SessionId(id)),
            "session correlation mismatch"
        );
        self.await_startup(&mut wire.recv, local).await
    }

    pub(crate) async fn await_startup<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
        &self,
        remote: &mut R,
        local: &mut W,
    ) -> Result<()> {
        // One absolute admission deadline; watchdog ticks borrow the same read,
        // including any partially consumed header or payload.
        let admission = self
            .clock
            .timeout(Duration::from_secs(30), read_frame(remote));
        tokio::pin!(admission);
        loop {
            match self
                .clock
                .timeout(Duration::from_secs(1), &mut admission)
                .await
            {
                Ok(result) => {
                    let frame = result
                        .map_err(|_| anyhow::anyhow!("remote shell startup timed out"))??
                        .context("remote shell disconnected during startup")?;
                    return match frame {
                        Frame::Ready => Ok(()),
                        Frame::Error(error) => bail!("{error}"),
                        _ => bail!("invalid remote shell opening response"),
                    };
                }
                Err(_) => write_frame(local, &Frame::Ping).await?,
            }
        }
    }

    pub(crate) async fn forward_output<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
        &self,
        remote: &mut R,
        local: &mut W,
        observation: Option<&SessionGuard>,
        #[cfg(not(test))] timings: Option<&mut Timings>,
    ) -> Result<()> {
        #[cfg(not(test))]
        if let Some(timings) = timings {
            return self
                .forward_output_inner(remote, local, observation, &mut timings.output)
                .await;
        }
        self.forward_output_inner(remote, local, observation, &mut Stages::<()>::default())
            .await
    }

    async fn forward_output_inner<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
        &self,
        remote: &mut R,
        local: &mut W,
        observation: Option<&SessionGuard>,
        stages: &mut Stages<impl Stage>,
    ) -> Result<()> {
        let idle = Duration::from_secs(1);
        let mut deadline = self.clock.now() + idle;
        let mut watchdog = self.clock.timer(idle);
        let mut remote = SessionReader::new(remote);
        loop {
            let result = {
                let incoming = remote.next();
                tokio::pin!(incoming);
                let mut waiting = stages.read.start();
                let result = loop {
                    tokio::select! {
                        biased;
                        () = &mut watchdog => {
                            // Progress moves the deadline, not the timer registration.
                            // Recheck only when the outstanding timer fires.
                            let remaining = deadline
                                .to_instant()
                                .saturating_duration_since(self.clock.now().to_instant());
                            let delay = if remaining.is_zero() {
                                // The read remains pinned, but this wait belongs to local IPC.
                                waiting.pause();
                                measure(
                                    &mut stages.watchdog_write,
                                    write_frame(local, &Frame::Ping),
                                )
                                .await?;
                                waiting.resume();
                                deadline = self.clock.now() + idle;
                                idle
                            } else {
                                remaining
                            };
                            watchdog = self.clock.timer(delay);
                        }
                        result = &mut incoming => break result,
                    }
                };
                waiting.finish();
                result
            };
            let packet = result?.context("remote shell disconnected")?;
            let done = matches!(
                packet.kind,
                SessionKind::Control(Frame::Exit(_) | Frame::Error(_))
            );
            // A live peer's acquittal travels as control and must not be
            // mistaken for stdout data.
            ensure!(
                done || matches!(
                    packet.kind,
                    SessionKind::Stdout
                        | SessionKind::Stderr
                        | SessionKind::Control(Frame::KeepaliveAck)
                ),
                "invalid remote shell output"
            );
            measure(&mut stages.write, packet.forward(local)).await?;
            if let Some(observation) = observation {
                observation.forwarded(&packet.kind, packet.payload().len());
            }
            if done {
                return Ok(());
            }
            deadline = self.clock.now() + idle;
        }
    }
}

/// The account shell run for one non-interactive session command.
pub(crate) fn shell_command_spec(shell: &str, command: &str) -> ProcessSpec {
    let args = shell_command_args(shell, command);
    ProcessSpec {
        command: shell.to_owned(),
        args,
        env: Default::default(),
        working_dir: None,
        label: Some("remote-shell".to_owned()),
    }
}

#[cfg(not(windows))]
fn shell_command_args(_shell: &str, command: &str) -> Vec<String> {
    vec!["-c".to_owned(), command.to_owned()]
}

#[cfg(windows)]
fn shell_command_args(shell: &str, command: &str) -> Vec<String> {
    let name = std::path::Path::new(shell)
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .unwrap_or(shell);
    if name.eq_ignore_ascii_case("cmd") || name.eq_ignore_ascii_case("cmd.exe") {
        vec!["/C".to_owned(), command.to_owned()]
    } else {
        vec![
            "-NoLogo".to_owned(),
            "-NoProfile".to_owned(),
            "-Command".to_owned(),
            command.to_owned(),
        ]
    }
}

pub(crate) fn shell_spec(shell: &str, terminal: bool) -> ProcessSpec {
    let args: &[&str] = if cfg!(windows) {
        if terminal {
            &[
                "-NoLogo",
                "-NoProfile",
                "-NoExit",
                "-Command",
                "Set-PSReadLineOption -EditMode Emacs; \
                 if ((Get-Command Set-PSReadLineOption).Parameters.ContainsKey('PredictionSource')) { \
                 Set-PSReadLineOption -PredictionSource None }",
            ]
        } else {
            &[
                "-NoLogo",
                "-NoProfile",
                "-InputFormat",
                "Text",
                "-OutputFormat",
                "Text",
                "-Command",
                "-",
            ]
        }
    } else if terminal {
        &["-l", "-i"]
    } else {
        &[]
    };
    ProcessSpec {
        command: shell.to_owned(),
        args: args.iter().map(|arg| (*arg).to_owned()).collect(),
        env: if terminal {
            [("TERM".to_owned(), "xterm-256color".to_owned())].into()
        } else {
            Default::default()
        },
        working_dir: None,
        label: Some("remote-shell".to_owned()),
    }
}

pub(crate) enum ShellInput {
    #[cfg(target_os = "linux")]
    Direct(Option<tokio::net::unix::pipe::Sender>),
    #[cfg(not(target_os = "linux"))]
    Pipe(ProcessStdin),
    Terminal(TerminalInput),
}

impl ShellInput {
    pub(crate) async fn write_chunk(&mut self, bytes: &mut Vec<u8>) -> io::Result<()> {
        match self {
            #[cfg(target_os = "linux")]
            Self::Direct(input) => {
                let sender = input.as_mut().ok_or(io::ErrorKind::BrokenPipe)?;
                tokio::io::AsyncWriteExt::write_all(sender, bytes).await
            }
            #[cfg(not(target_os = "linux"))]
            Self::Pipe(input) => input.write_all(std::mem::take(bytes)).await,
            Self::Terminal(input) => input.write_all(std::mem::take(bytes)).await,
        }
    }

    #[cfg(all(test, unix))]
    pub(crate) async fn resize(&mut self, size: TerminalSize) -> io::Result<()> {
        match self {
            Self::Terminal(input) => input.resize(size).await,
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "pipe session has no terminal size",
            )),
        }
    }
}

#[cfg(not(test))]
struct ConnectionGuard(Connection);
#[cfg(not(test))]
impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.0.close(0u32.into(), b"shell request complete");
    }
}

pub(crate) struct ShellSession {
    pub(crate) input: ShellInput,
    pub(crate) events: ShellOutput,
}

pub(crate) struct ShellOutput {
    pub(crate) process: ProcessOutputStream,
    #[cfg(target_os = "linux")]
    pipes: Option<[tokio::net::unix::pipe::Receiver; 2]>,
}

impl From<ProcessOutputStream> for ShellOutput {
    fn from(process: ProcessOutputStream) -> Self {
        Self {
            process,
            #[cfg(target_os = "linux")]
            pipes: None,
        }
    }
}

#[cfg(target_os = "linux")]
fn start_pipe(
    blocking: &BlockingWorkSender,
    spec: ProcessSpec,
    resources: swactor_process::ProcessSpawnResources,
) -> Result<ShellSession> {
    use tokio::net::unix::pipe::pipe;

    // Child stdio stays blocking. The session task drives the opposite ends;
    // the supervisor still owns the process group, parent-death signal and reap.
    let (send, stdin) = pipe()?;
    let (stdout, out) = pipe()?;
    let (stderr, err) = pipe()?;
    let process = swactor_process::spawn_process_with_stdio(
        blocking,
        spec,
        resources,
        [
            stdin.into_blocking_fd()?,
            stdout.into_blocking_fd()?,
            stderr.into_blocking_fd()?,
        ],
    )
    .map_err(|error| anyhow::anyhow!("start remote shell: {error}"))?;
    Ok(ShellSession {
        input: ShellInput::Direct(Some(send)),
        events: ShellOutput {
            process,
            pipes: Some([out, err]),
        },
    })
}

pub(crate) fn start_session(
    blocking: BlockingWorkSender,
    spec: ProcessSpec,
    size: Option<TerminalSize>,
) -> Result<ShellSession> {
    let (events, input) = match size {
        Some(size) => spawn_terminal_stream(&blocking, spec, size)
            .map(|(events, input)| (events, ShellInput::Terminal(input))),
        #[cfg(target_os = "linux")]
        None => {
            return start_pipe(
                &blocking,
                spec,
                swactor_process::ProcessSpawnResources::new(),
            );
        }
        #[cfg(not(target_os = "linux"))]
        None => spawn_process_stream(&blocking, spec)
            .map(|(events, input)| (events, ShellInput::Pipe(input))),
    }
    .map_err(|error| anyhow::anyhow!("start remote shell: {error}"))?;
    Ok(ShellSession {
        input,
        events: events.into(),
    })
}

#[cfg(test)]
pub(crate) async fn receive_input<R: AsyncRead + Unpin>(
    reader: &mut R,
    input: &mut ShellInput,
) -> Result<()> {
    receive_input_inner(reader, input, None).await
}

/// Admitted-session input pump: `Keepalive` queues an ack for the output pump,
/// which owns the only writer. Process stdin is never touched.
pub(crate) async fn receive_input_acked<R: AsyncRead + Unpin>(
    reader: &mut R,
    input: &mut ShellInput,
    acks: &tokio::sync::mpsc::UnboundedSender<()>,
) -> Result<()> {
    receive_input_inner(reader, input, Some(acks)).await
}

async fn receive_input_inner<R: AsyncRead + Unpin>(
    reader: &mut R,
    input: &mut ShellInput,
    acks: Option<&tokio::sync::mpsc::UnboundedSender<()>>,
) -> Result<()> {
    let mut closed = false;
    let mut reader = session_reader(reader);
    let mut storage = Vec::new();
    loop {
        let Some(frame) = read_frame_reusing(&mut reader, &mut storage).await? else {
            bail!("shell input disconnected");
        };
        if matches!(&frame, Frame::Keepalive) {
            if let Some(acks) = acks {
                let _ = acks.send(());
            } else {
                bail!("invalid shell input frame");
            }
            continue;
        }
        let result = match frame {
            Frame::Stdin(mut bytes) if !closed => {
                let result = input.write_chunk(&mut bytes).await;
                storage = bytes;
                result
            }
            Frame::StdinClosed if !closed => {
                closed = true;
                match input {
                    #[cfg(target_os = "linux")]
                    ShellInput::Direct(input) => {
                        drop(input.take());
                        Ok(())
                    }
                    #[cfg(not(target_os = "linux"))]
                    ShellInput::Pipe(input) => input.close().await,
                    // Returning drops the session's process guard; a terminal
                    // cannot half-close its input without hanging its shell.
                    ShellInput::Terminal(_) => return Ok(()),
                }
            }
            Frame::Resize(size) if !closed => match input {
                ShellInput::Terminal(input) => input.resize(size).await,
                _ => bail!("resize requires a terminal session"),
            },
            _ => bail!("invalid shell input frame"),
        };
        match result {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::BrokenPipe => {
                // The real process exit (possibly nonzero) is authoritative.
                // The enclosing request still observes transport cancellation.
                return std::future::pending().await;
            }
            Err(error) => return Err(error).context("write remote shell input"),
        }
    }
}

#[cfg(test)]
pub(crate) async fn session_output<W: ShellWire>(
    writer: &mut W,
    events: &mut ShellOutput,
    #[cfg(not(test))] timings: Option<&mut Timings>,
) -> Result<()> {
    #[cfg(not(test))]
    if let Some(timings) = timings {
        return session_output_inner(writer, events, None, &mut timings.output).await;
    }
    session_output_inner(writer, events, None, &mut Stages::<()>::default()).await
}

/// Owns the session writer and serializes `KeepaliveAck` frames with process
/// output. Acks are queued by the input pump; stdin/stdout data never changes.
pub(crate) async fn session_output_acked<W: ShellWire>(
    writer: &mut W,
    events: &mut ShellOutput,
    acks: &mut tokio::sync::mpsc::UnboundedReceiver<()>,
    #[cfg(not(test))] timings: Option<&mut Timings>,
) -> Result<()> {
    #[cfg(not(test))]
    if let Some(timings) = timings {
        return session_output_inner(writer, events, Some(acks), &mut timings.output).await;
    }
    session_output_inner(writer, events, Some(acks), &mut Stages::<()>::default()).await
}

async fn session_output_inner<W: ShellWire>(
    writer: &mut W,
    events: &mut ShellOutput,
    acks: Option<&mut tokio::sync::mpsc::UnboundedReceiver<()>>,
    stages: &mut Stages<impl Stage>,
) -> Result<()> {
    let code = drain_output_with_acks(writer, events, acks, stages).await?;
    measure(&mut stages.write, write_frame(writer, &Frame::Exit(code))).await
}

async fn keepalive_ack(
    acks: &mut Option<&mut tokio::sync::mpsc::UnboundedReceiver<()>>,
) -> Option<()> {
    match acks.as_mut() {
        Some(receiver) => receiver.recv().await,
        None => std::future::pending().await,
    }
}

/// Contained-session output pump: writes queued `KeepaliveAck` frames between
/// process-output frames, so the reader side never needs writer access.
#[cfg(not(test))]
pub(in crate::remote_shell) async fn drain_output_acked<W: ShellWire>(
    writer: &mut W,
    events: &mut ShellOutput,
    acks: &mut tokio::sync::mpsc::UnboundedReceiver<()>,
    stages: &mut Stages<impl Stage>,
) -> Result<i32> {
    drain_output_with_acks(writer, events, Some(acks), stages).await
}

async fn drain_output_with_acks<W: ShellWire>(
    writer: &mut W,
    events: &mut ShellOutput,
    mut acks: Option<&mut tokio::sync::mpsc::UnboundedReceiver<()>>,
    stages: &mut Stages<impl Stage>,
) -> Result<i32> {
    #[cfg(target_os = "linux")]
    if let Some([stdout, stderr]) = &events.pipes {
        // Reaping can race unread pipe bytes; EOF can also precede exit.
        // Require both, while still surfacing a supervisor failure promptly.
        let status = async { exit_code(events.process.recv().await) };
        let ((), code) =
            tokio::try_join!(drain_pipes(writer, stdout, stderr, acks, stages), status)?;
        return Ok(code);
    }
    loop {
        let (event, extra) = if let Some(receiver) = acks.as_mut() {
            tokio::select! {
                biased;
                Some(()) = receiver.recv() => {
                    measure(&mut stages.write, write_frame(writer, &Frame::KeepaliveAck)).await?;
                    continue;
                }
                result = measure(&mut stages.read, events.process.recv_batch(MAX_DATA)) => result,
            }
        } else {
            measure(&mut stages.read, events.process.recv_batch(MAX_DATA)).await
        };
        let frame = match event {
            Some(ProcessOutput::Stdout(bytes)) => Frame::Stdout(bytes),
            Some(ProcessOutput::Stderr(bytes)) => Frame::Stderr(bytes),
            status => return exit_code(status),
        };
        measure(&mut stages.write, write_wire(writer, frame, extra)).await?;
    }
}

fn exit_code(event: Option<ProcessOutput>) -> Result<i32> {
    match event.context("remote shell ended without an exit status")? {
        ProcessOutput::Exited { status } => Ok(match status {
            ExitStatus::Code(code) => code,
            ExitStatus::Signal(signal) => 128 + signal,
            ExitStatus::Unknown => 1,
        }),
        ProcessOutput::Error { error } | ProcessOutput::SpawnFailed { error } => bail!("{error}"),
        _ => bail!("expected shell exit status"),
    }
}

#[cfg(target_os = "linux")]
async fn drain_pipes(
    writer: &mut impl ShellWire,
    stdout: &tokio::net::unix::pipe::Receiver,
    stderr: &tokio::net::unix::pipe::Receiver,
    mut acks: Option<&mut tokio::sync::mpsc::UnboundedReceiver<()>>,
    stages: &mut Stages<impl Stage>,
) -> Result<()> {
    enum PipeEvent {
        Ack,
        Ready(bool, io::Result<()>),
    }
    let (mut out_open, mut err_open) = (true, true);
    let mut frame = Vec::new();
    while out_open || err_open {
        let event = measure(&mut stages.read, async {
            tokio::select! {
                biased;
                Some(()) = keepalive_ack(&mut acks) => PipeEvent::Ack,
                ready = stdout.readable(), if out_open => PipeEvent::Ready(false, ready),
                ready = stderr.readable(), if err_open => PipeEvent::Ready(true, ready),
            }
        })
        .await;
        let (err, read) = match event {
            PipeEvent::Ack => {
                measure(&mut stages.write, write_frame(writer, &Frame::KeepaliveAck)).await?;
                continue;
            }
            PipeEvent::Ready(err, ready) => (err, ready),
        };
        let read = read.and_then(|()| {
            let pipe = if err { stderr } else { stdout };
            frame.clear();
            frame.reserve(5 + MAX_DATA);
            frame.extend_from_slice(&[0; 5]);
            pipe.try_read_buf(&mut bytes::BufMut::limit(&mut frame, MAX_DATA))
        });
        match read {
            Ok(0) => {
                if err {
                    err_open = false;
                } else {
                    out_open = false;
                }
            }
            Ok(_) => {
                measure(
                    &mut stages.write,
                    crate::protocol::write_output_buffer(writer, err, &mut frame),
                )
                .await?;
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(error) => return Err(error).context("read shell output pipe"),
        }
    }
    Ok(())
}

pub(crate) async fn forward_input<R: AsyncRead + Unpin, W: ShellWire>(
    reader: &mut R,
    writer: &mut W,
    terminal: bool,
    observation: Option<&SessionGuard>,
) -> Result<()> {
    let mut closed = false;
    let mut stopped = false;
    let mut reader = SessionReader::new(reader);
    loop {
        let packet = reader.next().await?.context("local shell disconnected")?;
        match packet.kind {
            SessionKind::Stdin if !closed => {}
            SessionKind::Control(Frame::StdinClosed) if !closed => closed = true,
            SessionKind::Control(Frame::Resize(_)) if terminal && !closed => {}
            // Liveness probes pass through to the admitting peer; the peer's
            // ack returns on the output path. Neither touches stdin/stdout.
            SessionKind::Control(Frame::Keepalive) => {}
            _ => bail!("invalid local shell input"),
        }
        if !stopped {
            match packet.forward(writer).await {
                Ok(()) => {
                    if let Some(observation) = observation {
                        observation.forwarded(&packet.kind, packet.payload().len());
                    }
                }
                Err(error)
                    if error
                        .downcast_ref::<io::Error>()
                        .and_then(io::Error::get_ref)
                        .and_then(|source| source.downcast_ref::<iroh::endpoint::WriteError>())
                        .is_some_and(|error| {
                            matches!(error, iroh::endpoint::WriteError::Stopped(_))
                        }) =>
                {
                    // A completed command can stop stdin before its Exit reaches
                    // the operator. Drain authoritative output instead; keep
                    // watching local disconnect so cancellation still works.
                    stopped = true;
                }
                Err(error) => return Err(error),
            }
        }
        // Do not finish after StdinClosed: keep observing real IPC disconnect
        // while remote output/Exit drains, even for a long-running final command.
    }
}

#[cfg(not(test))]
async fn accept_local(listener: &mut Option<Listener>) -> Result<LocalStream> {
    match listener {
        Some(listener) => listener.accept().await,
        None => std::future::pending().await,
    }
}

#[cfg(not(test))]
fn error_frame(error: anyhow::Error) -> Frame {
    let mut text = format!("{error:#}");
    let mut end = text.len().min(4096);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    Frame::Error(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::io::{Read, Write};
    use swactor::runtime::Runtime;
    use swactor::runtime::RuntimeParts;
    use swactor_engine::{Engine, TokioBackend, TokioConfig};
    use switchboard::access::Capability;
    use switchboard::authority_trace::AuthorityEvent;
    use tokio::io::AsyncWriteExt;

    const CHILD: &str = "SWITCHBOARD_SHELL_TEST_CHILD";
    const CALLER: [u8; 32] = [7; 32];

    fn caller() -> iroh::PublicKey {
        iroh::SecretKey::from_bytes(&CALLER).public()
    }

    // Mint task capability at each compiler-identified test composition root.
    macro_rules! run {
        ($test:expr) => {{
            let parts = RuntimeParts::new(Default::default());
            let runtime = parts.runtime().clone();
            let engine = Engine::new(
                parts,
                TokioBackend::new(TokioConfig {
                    worker_threads: 2,
                    ..Default::default()
                })
                .unwrap(),
            )
            .unwrap();
            run(&engine, runtime, engine.task_spawner(), $test);
        }};
    }

    macro_rules! run_shell {
        ($shell:expr, $test:expr) => {{
            let parts = RuntimeParts::new(Default::default());
            let runtime = parts.runtime().clone();
            let engine = Engine::new(
                parts,
                TokioBackend::new(TokioConfig {
                    worker_threads: 2,
                    ..Default::default()
                })
                .unwrap(),
            )
            .unwrap();
            run_with_shell(&engine, runtime, engine.task_spawner(), $shell, $test);
        }};
    }

    fn run<F: Future<Output = ()> + Send + 'static>(
        engine: &Engine,
        _runtime: Runtime,
        tasks: TaskSpawner,
        test: impl FnOnce(Arc<Service>) -> F + Send + 'static,
    ) {
        run_with_shell(engine, _runtime, tasks, "", test);
    }

    fn run_with_shell<F: Future<Output = ()> + Send + 'static>(
        engine: &Engine,
        _runtime: Runtime,
        tasks: TaskSpawner,
        shell: &str,
        test: impl FnOnce(Arc<Service>) -> F + Send + 'static,
    ) {
        let driver = Arc::new(
            IrohDriver::with_engine(
                tasks.clone(),
                engine.handle(),
                iroh_driver::IrohDriverConfig {
                    secret_key: None,
                    relay_mode: iroh::RelayMode::Disabled,
                    bind_port: None,
                    node: Default::default(),
                    peer_auth: None,
                    additional_alpns: Vec::new(),
                },
            )
            .unwrap(),
        );
        let node = iroh::PublicKey::from_bytes(&driver.node_id().0).unwrap();
        let access = switchboard::access::Access::in_memory(
            node,
            [(
                caller(),
                std::collections::BTreeSet::from([switchboard::access::Capability::Shell]),
            )],
        );
        let service = Arc::new(Service {
            clock: engine.handle(),
            observability: Observability::new(
                driver.clone(),
                engine.handle(),
                tasks.clone(),
                access.clone(),
            ),
            driver,
            access,
            authority: None,
            name: "test".to_owned(),
            shell: shell.to_owned(),
        });
        crate::test_support::run(tasks, async move {
            test(service.clone()).await;
            service.driver.close().await;
        });
    }

    macro_rules! run_traced {
        ($test:expr) => {{
            let parts = RuntimeParts::new(Default::default());
            let engine = Engine::new(
                parts,
                TokioBackend::new(TokioConfig {
                    worker_threads: 2,
                    ..Default::default()
                })
                .unwrap(),
            )
            .unwrap();
            run_traced(&engine, engine.task_spawner(), $test);
        }};
    }

    fn run_traced<F: Future<Output = ()> + Send + 'static>(
        engine: &Engine,
        tasks: TaskSpawner,
        test: impl FnOnce(Arc<Service>, Arc<Authority>) -> F + Send + 'static,
    ) {
        let driver = Arc::new(
            IrohDriver::with_engine(
                tasks.clone(),
                engine.handle(),
                iroh_driver::IrohDriverConfig {
                    secret_key: None,
                    relay_mode: iroh::RelayMode::Disabled,
                    bind_port: None,
                    node: Default::default(),
                    peer_auth: None,
                    additional_alpns: Vec::new(),
                },
            )
            .unwrap(),
        );
        let node = iroh::PublicKey::from_bytes(&driver.node_id().0).unwrap();
        let access = switchboard::access::Access::in_memory(
            node,
            [(
                caller(),
                std::collections::BTreeSet::from([switchboard::access::Capability::Shell]),
            )],
        );
        let authority = Arc::new(Authority::from_access(access.clone()));
        let service = Arc::new(Service {
            clock: engine.handle(),
            observability: Observability::new(
                driver.clone(),
                engine.handle(),
                tasks.clone(),
                access,
            ),
            driver,
            access: authority.access().clone(),
            authority: Some(authority.clone()),
            name: "test".to_owned(),
            shell: String::new(),
        });
        crate::test_support::run(tasks, async move {
            test(service.clone(), authority).await;
            service.driver.close().await;
        });
    }

    #[test]
    fn traced_dispatch_records_copy_and_shell_lifecycle() {
        run_traced!(|service, authority| async move {
            assert!(authority.connect(1, caller(), None));
            let trace = service.access.authority_trace();

            // Denied copy: the request reaches the service, not a bare predicate.
            let mut denied = Vec::new();
            write_frame(
                &mut denied,
                &Frame::CopyPut {
                    target: service.driver.listen_addr(),
                    path: "/tmp/denied".to_owned(),
                    name: "denied".to_owned(),
                    bytes: 0,
                },
            )
            .await
            .unwrap();
            trace.begin();
            let mut output = Vec::new();
            service
                .request(&mut denied.as_slice(), &mut output, 1, &caller())
                .await
                .unwrap();
            let events = trace.events();
            assert!(events.iter().any(|event| matches!(
                event,
                AuthorityEvent::OpenStream {
                    accepted: false,
                    ..
                }
            )));
            assert!(
                !events
                    .iter()
                    .any(|event| matches!(event, AuthorityEvent::StartStream { .. }))
            );

            // Accepted copy: open, start, effect are recorded from dispatch.
            authority
                .grant(
                    caller(),
                    Some(BTreeSet::from([Capability::Shell, Capability::Copy])),
                    None,
                )
                .unwrap();
            let mut accepted = Vec::new();
            write_frame(
                &mut accepted,
                &Frame::CopyPut {
                    target: service.driver.listen_addr(),
                    path: "/tmp/accepted".to_owned(),
                    name: "accepted".to_owned(),
                    bytes: 0,
                },
            )
            .await
            .unwrap();
            trace.begin();
            let mut output = Vec::new();
            let _ = service
                .request(&mut accepted.as_slice(), &mut output, 1, &caller())
                .await;
            let events = trace.events();
            assert!(
                events.iter().any(|event| matches!(
                    event,
                    AuthorityEvent::OpenStream { accepted: true, .. }
                )),
                "missing open lifecycle event: {events:?}"
            );
            assert!(
                events.iter().any(|event| matches!(
                    event,
                    AuthorityEvent::StartStream { accepted: true, .. }
                )),
                "missing start lifecycle event: {events:?}"
            );
            // Accepted shell: stream and session transitions are recorded
            // before the (deliberately empty) shell command fails.
            let mut shell = Vec::new();
            write_frame(
                &mut shell,
                &Frame::Open {
                    target: service.driver.listen_addr(),
                },
            )
            .await
            .unwrap();
            trace.begin();
            let mut output = Vec::new();
            let _ = service
                .request(&mut shell.as_slice(), &mut output, 1, &caller())
                .await;
            let events = trace.events();
            for wanted in [
                |event: &AuthorityEvent| {
                    matches!(event, AuthorityEvent::OpenStream { accepted: true, .. })
                },
                |event: &AuthorityEvent| {
                    matches!(event, AuthorityEvent::StartStream { accepted: true, .. })
                },
                |event: &AuthorityEvent| {
                    matches!(event, AuthorityEvent::StartSession { accepted: true, .. })
                },
                |event: &AuthorityEvent| {
                    matches!(event, AuthorityEvent::EffectSession { allowed: true, .. })
                },
                |event: &AuthorityEvent| {
                    matches!(event, AuthorityEvent::EffectStream { allowed: true, .. })
                },
            ] {
                assert!(
                    events.iter().any(wanted),
                    "missing session event: {events:?}"
                );
            }
        });
    }

    fn child_spec(role: &str) -> ProcessSpec {
        ProcessSpec {
            command: std::env::current_exe()
                .unwrap()
                .to_string_lossy()
                .into_owned(),
            args: vec![
                "--exact".to_owned(),
                "remote_shell::tests::controlled_child".to_owned(),
                "--nocapture".to_owned(),
            ],
            env: [(CHILD.to_owned(), role.to_owned())].into(),
            working_dir: None,
            label: Some("remote-shell".to_owned()),
        }
    }

    #[test]
    fn controlled_child() {
        let Ok(role) = std::env::var(CHILD) else {
            return;
        };
        let mut input = std::io::stdin().lock();
        input.read_exact(&mut [0]).unwrap();
        match role.as_str() {
            "overflow" => {
                let mut output = std::io::stdout().lock();
                // Exceeds the native-reader admission bound, without requiring
                // any actor mailbox to transport the burst.
                for _ in 0..1024 {
                    output.write_all(&[b'x'; 4096]).unwrap();
                }
                output.flush().unwrap();
                let mut eof = Vec::new();
                input.read_to_end(&mut eof).unwrap();
            }
            "echo" => {
                std::io::stdout().write_all(b"OUT_LIVE\n").unwrap();
                std::io::stdout().flush().unwrap();
                std::io::stderr().write_all(b"ERR_LIVE\n").unwrap();
                std::io::stderr().flush().unwrap();
                let mut rest = Vec::new();
                input.read_to_end(&mut rest).unwrap();
                std::io::stdout().write_all(&rest).unwrap();
                std::io::stdout().flush().unwrap();
            }
            "exit" => {
                std::io::stdout().write_all(b"OUT_TAIL\n").unwrap();
                std::io::stdout().flush().unwrap();
                std::io::stderr().write_all(b"ERR_TAIL\n").unwrap();
                std::io::stderr().flush().unwrap();
            }
            _ => panic!("unknown child role"),
        }
        std::process::exit(23);
    }

    #[cfg(target_os = "linux")]
    struct ChildIdentity(std::os::fd::OwnedFd);
    #[cfg(target_os = "linux")]
    impl ChildIdentity {
        fn open(pid: u32) -> Self {
            use std::os::fd::FromRawFd;
            // SAFETY: pidfd_open retains this exact live process identity.
            let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) } as i32;
            assert!(fd >= 0, "pidfd_open: {}", io::Error::last_os_error());
            Self(unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) })
        }
        fn wait(&self) {
            use std::os::fd::AsRawFd;
            let mut fd = libc::pollfd {
                fd: self.0.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: a single valid pollfd, retained until poll completes.
            assert_eq!(
                unsafe { libc::poll(&mut fd, 1, 5_000) },
                1,
                "child survived session cleanup"
            );
            assert_ne!(fd.revents & libc::POLLIN, 0);
        }
    }

    #[cfg(windows)]
    struct ChildIdentity(std::os::windows::io::OwnedHandle);
    #[cfg(windows)]
    impl ChildIdentity {
        fn open(pid: u32) -> Self {
            use std::os::windows::io::FromRawHandle;
            use windows_sys::Win32::System::Threading::{OpenProcess, PROCESS_SYNCHRONIZE};
            // SAFETY: the returned handle owns a reference to the exact process.
            let handle = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
            assert!(
                !handle.is_null(),
                "OpenProcess: {}",
                io::Error::last_os_error()
            );
            Self(unsafe { std::os::windows::io::OwnedHandle::from_raw_handle(handle) })
        }
        fn wait(&self) {
            use std::os::windows::io::AsRawHandle;
            use windows_sys::Win32::{
                Foundation::WAIT_OBJECT_0, System::Threading::WaitForSingleObject,
            };
            // SAFETY: the owned process handle remains valid throughout the wait.
            assert_eq!(
                unsafe { WaitForSingleObject(self.0.as_raw_handle(), 5_000) },
                WAIT_OBJECT_0
            );
        }
    }

    #[test]
    fn partial_startup_and_output_frames_survive_watchdog_ticks() {
        run!(|service| async move {
            let (mut remote, mut member) = tokio::io::duplex(32);
            let (mut local, mut client) = tokio::io::duplex(32);
            let ready = service.await_startup(&mut remote, &mut local);
            let peer = async {
                member.write_all(&[3, 0]).await.unwrap();
                assert_eq!(read_frame(&mut client).await.unwrap(), Some(Frame::Ping));
                member.write_all(&[0, 0, 0]).await.unwrap();
            };
            let (result, ()) = tokio::join!(ready, peer);
            result.unwrap();
            let output = service.forward_output(&mut remote, &mut local, None);
            let peer = async {
                member.write_all(&[5, 0, 0, 0, 3, b'a']).await.unwrap();
                assert_eq!(read_frame(&mut client).await.unwrap(), Some(Frame::Ping));
                member.write_all(b"bc").await.unwrap();
                assert_eq!(
                    read_frame(&mut client).await.unwrap(),
                    Some(Frame::Stdout(b"abc".to_vec()))
                );
                write_frame(&mut member, &Frame::Stderr(b"error".to_vec()))
                    .await
                    .unwrap();
                assert_eq!(
                    read_frame(&mut client).await.unwrap(),
                    Some(Frame::Stderr(b"error".to_vec()))
                );
                write_frame(&mut member, &Frame::Exit(23)).await.unwrap();
                assert_eq!(
                    read_frame(&mut client).await.unwrap(),
                    Some(Frame::Exit(23))
                );
            };
            let (result, ()) = tokio::join!(output, peer);
            result.unwrap();
        });
    }

    #[test]
    fn idle_watchdog_detects_local_loss_during_startup_and_output() {
        run!(|service| async move {
            let (mut remote, _member) = tokio::io::duplex(32);
            let (mut local, client) = tokio::io::duplex(32);
            drop(client);
            assert!(
                service
                    .await_startup(&mut remote, &mut local)
                    .await
                    .is_err()
            );
            assert!(
                service
                    .forward_output(&mut remote, &mut local, None)
                    .await
                    .is_err()
            );
        });
    }

    #[cfg(unix)]
    #[test]
    fn shell_open_applies_environment_and_working_directory() {
        run_shell!("/bin/sh", |service| async move {
            let (mut client, mut request) = tokio::io::duplex(512);
            write_frame(
                &mut client,
                &Frame::ShellOpen {
                    target: service.driver.listen_addr(),
                    command: Some(vec!["printf %s \"$FOO\"; pwd".to_owned()]),
                    pty: false,
                    size: None,
                    env: vec![("FOO".to_owned(), "bar".to_owned())],
                    cwd: Some("/".to_owned()),
                },
            )
            .await
            .unwrap();
            let mut output = Vec::new();
            service
                .request(&mut request, &mut output, 0, &caller())
                .await
                .unwrap();
            drop(client);
            let mut reader = output.as_slice();
            assert_eq!(read_frame(&mut reader).await.unwrap(), Some(Frame::Ready));
            let mut stdout = Vec::new();
            let mut stderr = Vec::new();
            let status = loop {
                match read_frame(&mut reader).await.unwrap().unwrap() {
                    Frame::Stdout(bytes) => stdout.extend(bytes),
                    Frame::Stderr(bytes) => stderr.extend(bytes),
                    Frame::Exit(status) => break status,
                    frame => panic!("unexpected shell frame {frame:?}"),
                }
            };
            assert_eq!(status, 0);
            assert_eq!(stdout, b"bar/\n");
            assert!(stderr.is_empty());
        });
    }

    #[cfg(unix)]
    #[test]
    fn shell_open_pty_runs_command_through_the_account_shell() {
        run_shell!("/bin/sh", |service| async move {
            let (mut client, mut request) = tokio::io::duplex(512);
            write_frame(
                &mut client,
                &Frame::ShellOpen {
                    target: service.driver.listen_addr(),
                    command: Some(vec!["printf 'FOO=%s\\n' \"$FOO\"; stty size".to_owned()]),
                    pty: true,
                    size: Some(TerminalSize { rows: 24, cols: 80 }),
                    env: vec![("FOO".to_owned(), "bar".to_owned())],
                    cwd: None,
                },
            )
            .await
            .unwrap();
            let mut output = Vec::new();
            service
                .request(&mut request, &mut output, 0, &caller())
                .await
                .unwrap();
            drop(client);
            let mut reader = output.as_slice();
            assert_eq!(read_frame(&mut reader).await.unwrap(), Some(Frame::Ready));
            let mut stdout = Vec::new();
            let status = loop {
                match read_frame(&mut reader).await.unwrap().unwrap() {
                    Frame::Stdout(bytes) => stdout.extend(bytes),
                    Frame::Stderr(_) => {}
                    Frame::Exit(status) => break status,
                    frame => panic!("unexpected shell frame {frame:?}"),
                }
            };
            assert_eq!(status, 0);
            assert!(
                stdout.windows(9).any(|window| window == b"FOO=bar\r\n"),
                "{stdout:?}"
            );
            assert!(
                stdout.windows(7).any(|window| window == b"24 80\r\n"),
                "{stdout:?}"
            );
        });
    }

    #[cfg(unix)]
    #[test]
    fn shell_open_binary_stdio_and_exit_status_are_unchanged() {
        run_shell!("/bin/sh", |service| async move {
            let (mut client, mut request) = tokio::io::duplex(512);
            write_frame(
                &mut client,
                &Frame::ShellOpen {
                    target: service.driver.listen_addr(),
                    command: Some(vec!["cat; exit 23".to_owned()]),
                    pty: false,
                    size: None,
                    env: Vec::new(),
                    cwd: None,
                },
            )
            .await
            .unwrap();
            write_frame(&mut client, &Frame::Stdin(vec![0, 255, 10]))
                .await
                .unwrap();
            write_frame(&mut client, &Frame::StdinClosed).await.unwrap();
            let mut output = Vec::new();
            service
                .request(&mut request, &mut output, 0, &caller())
                .await
                .unwrap();
            drop(client);
            let mut reader = output.as_slice();
            assert_eq!(read_frame(&mut reader).await.unwrap(), Some(Frame::Ready));
            let mut stdout = Vec::new();
            let status = loop {
                match read_frame(&mut reader).await.unwrap().unwrap() {
                    Frame::Stdout(bytes) => stdout.extend(bytes),
                    Frame::Stderr(_) => {}
                    Frame::Exit(status) => break status,
                    frame => panic!("unexpected shell frame {frame:?}"),
                }
            };
            assert_eq!(stdout, [0, 255, 10]);
            assert_eq!(status, 23);
        });
    }

    #[test]
    fn revoked_capability_denies_a_new_shell_request() {
        run!(|service| async move {
            service
                .access
                .revoke(caller(), Some(BTreeSet::from([Capability::Shell])))
                .unwrap();
            assert!(!service.access.allows(&caller(), Capability::Shell));
            let mut request = Vec::new();
            write_frame(
                &mut request,
                &Frame::Open {
                    target: service.driver.listen_addr(),
                },
            )
            .await
            .unwrap();
            let mut output = Vec::new();
            service
                .request(&mut request.as_slice(), &mut output, 0, &caller())
                .await
                .unwrap();
            assert!(output.is_empty(), "denied request produced a response");
            service
                .access
                .grant(caller(), Some(BTreeSet::from([Capability::Shell])), None)
                .unwrap();
            assert!(service.access.allows(&caller(), Capability::Shell));
        });
    }

    #[test]
    fn invalid_opening_order_and_target_never_start_a_shell() {
        run!(|service| async move {
            for frame in [
                Frame::Stdin(b"bad".to_vec()),
                Frame::Open {
                    target: "wrong-node".to_owned(),
                },
                Frame::OpenTerminal {
                    target: "wrong-node".to_owned(),
                    size: TerminalSize { rows: 24, cols: 80 },
                },
                Frame::Exec {
                    target: "wrong-node".to_owned(),
                    program: "/bin/sh".to_owned(),
                    args: vec!["-c".to_owned(), "exit 0".to_owned()],
                },
                Frame::ShellOpen {
                    target: "wrong-node".to_owned(),
                    command: Some(vec!["exit 0".to_owned()]),
                    pty: false,
                    size: None,
                    env: Vec::new(),
                    cwd: None,
                },
            ] {
                let mut bytes = Vec::new();
                write_frame(&mut bytes, &frame).await.unwrap();
                let mut output = Vec::new();
                assert!(
                    service
                        .request(&mut bytes.as_slice(), &mut output, 0, &caller())
                        .await
                        .is_err()
                );
                assert!(output.is_empty());
            }
        });
    }

    #[test]
    fn daemon_eof_is_forwarded_without_finishing_the_request() {
        run!(|_| async move {
            let (mut source, mut local) = tokio::io::duplex(32);
            let (mut remote, mut member) = tokio::io::duplex(32);
            let pump = forward_input(&mut local, &mut remote, false, None);
            let peer = async {
                write_frame(&mut source, &Frame::Stdin(b"command".to_vec()))
                    .await
                    .unwrap();
                assert_eq!(
                    read_frame(&mut member).await.unwrap(),
                    Some(Frame::Stdin(b"command".to_vec()))
                );
                write_frame(&mut source, &Frame::StdinClosed).await.unwrap();
                assert_eq!(
                    read_frame(&mut member).await.unwrap(),
                    Some(Frame::StdinClosed)
                );
                // Closing the actual socket, unlike StdinClosed, must end the pump.
                drop(source);
            };
            let (result, ()) = tokio::join!(pump, peer);
            assert!(result.unwrap_err().to_string().contains("disconnected"));
        });
    }

    #[test]
    fn stopped_quic_input_preserves_remote_exit_and_local_cancellation() {
        run!(|service| async move {
            let endpoint = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .alpns(vec![b"exec-regression".to_vec()])
                .bind()
                .await
                .unwrap();
            let mut address = iroh::EndpointAddr::new(endpoint.id());
            for mut socket in endpoint.bound_sockets() {
                if socket.ip().is_unspecified() {
                    socket.set_ip(if socket.is_ipv4() {
                        std::net::Ipv4Addr::LOCALHOST.into()
                    } else {
                        std::net::Ipv6Addr::LOCALHOST.into()
                    });
                }
                address = address.with_ip_addr(socket);
            }
            let client_endpoint = service.driver.endpoint();
            let (client, server) = tokio::join!(
                client_endpoint.connect(address, b"exec-regression"),
                async { endpoint.accept().await.unwrap().await.unwrap() },
            );
            let client = client.unwrap();
            let (mut send, mut recv) = client.open_bi().await.unwrap();
            write_frame(&mut send, &Frame::Describe).await.unwrap();
            let (mut remote_send, mut remote_recv) = server.accept_bi().await.unwrap();
            assert_eq!(
                read_frame(&mut remote_recv).await.unwrap(),
                Some(Frame::Describe)
            );
            // Multiple owned native chunks are one ordinary byte frame on
            // the wire. Exercise QUIC's real write path, including binary data.
            write_wire(
                &mut send,
                Frame::Stdin(vec![0; 70]),
                [vec![255; 13], vec![7], Vec::new()],
            )
            .await
            .unwrap();
            assert_eq!(
                read_frame(&mut remote_recv).await.unwrap(),
                Some(Frame::Stdin([vec![0; 70], vec![255; 13], vec![7]].concat()))
            );
            remote_recv.stop(0u32.into()).unwrap();
            assert_eq!(send.stopped().await.unwrap(), Some(0u32.into()));
            for frame in [Frame::Stdout(b"completed".to_vec()), Frame::Exit(23)] {
                write_frame(&mut remote_send, &frame).await.unwrap();
            }
            remote_send.finish().unwrap();
            let (mut source, mut local) = tokio::io::duplex(256);
            write_frame(&mut source, &Frame::Stdin(vec![3; 128]))
                .await
                .unwrap();
            write_frame(&mut source, &Frame::StdinClosed).await.unwrap();
            let input = forward_input(&mut local, &mut send, false, None);
            tokio::pin!(input);
            let mut output = Vec::new();
            tokio::select! {
                biased;
                result = &mut input => panic!("stopped stdin masked remote exit: {result:?}"),
                result = service.forward_output(&mut recv, &mut output, None) => result.unwrap(),
            }
            let mut bytes = output.as_slice();
            assert_eq!(
                read_frame(&mut bytes).await.unwrap(),
                Some(Frame::Stdout(b"completed".to_vec()))
            );
            assert_eq!(read_frame(&mut bytes).await.unwrap(), Some(Frame::Exit(23)));
            drop(source);
            assert!(
                input
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("disconnected")
            );
            client.close(0u32.into(), b"test done");
            server.close(0u32.into(), b"test done");
            endpoint.close().await;
        });
    }

    #[test]
    fn daemon_resize_requires_terminal_mode_and_preserves_frame_order() {
        engine_test!({
            let size = TerminalSize {
                rows: 40,
                cols: 120,
            };
            let frames = [
                Frame::Stdin(b"\x1b[A\x03".to_vec()),
                Frame::Resize(size),
                Frame::StdinClosed,
            ];
            let mut source = Vec::new();
            for frame in &frames {
                write_frame(&mut source, frame).await.unwrap();
            }
            let mut output = Vec::new();
            assert!(
                forward_input(&mut source.as_slice(), &mut output, true, None)
                    .await
                    .is_err()
            );
            let mut reader = output.as_slice();
            for frame in &frames {
                assert_eq!(read_frame(&mut reader).await.unwrap().as_ref(), Some(frame));
            }
            assert_eq!(read_frame(&mut reader).await.unwrap(), None);
            output.clear();
            let mut resize = Vec::new();
            write_frame(&mut resize, &Frame::Resize(size))
                .await
                .unwrap();
            assert!(
                forward_input(&mut resize.as_slice(), &mut output, false, None)
                    .await
                    .is_err()
            );
            assert!(output.is_empty());
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn terminal_session_keeps_shell_state_and_applies_resize() {
        run!(|service| async move {
            let mut session = start_session(
                service.clock.blocking_work_sender(),
                shell_spec("/bin/sh", true),
                Some(TerminalSize { rows: 24, cols: 80 }),
            )
            .unwrap();
            assert!(matches!(
                session.events.process.recv().await.unwrap(),
                ProcessOutput::Started { .. }
            ));
            let (mut source, mut reader) = tokio::io::duplex(128);
            let (mut writer, mut destination) = tokio::io::duplex(128);
            let pump = async {
                tokio::select! {
                    result = receive_input(&mut reader, &mut session.input) => panic!("input preempted terminal output: {result:?}"),
                    result = session_output(&mut writer, &mut session.events) => result.unwrap(),
                }
            };
            let peer = async {
                write_frame(
                    &mut source,
                    &Frame::Stdin(
                        b"value=41\nstty size\nprintf '%s\\n' \"$((value + 1))\"\n".to_vec(),
                    ),
                )
                .await
                .unwrap();
                let mut bytes = Vec::new();
                loop {
                    match read_frame(&mut destination).await.unwrap().unwrap() {
                        Frame::Stdout(data) => bytes.extend(data),
                        frame => panic!("unexpected terminal output {frame:?}"),
                    }
                    if bytes.windows(7).any(|s| s == b"24 80\r\n")
                        && bytes.windows(4).any(|s| s == b"42\r\n")
                    {
                        break;
                    }
                }
                write_frame(
                    &mut source,
                    &Frame::Resize(TerminalSize {
                        rows: 50,
                        cols: 132,
                    }),
                )
                .await
                .unwrap();
                write_frame(
                    &mut source,
                    &Frame::Stdin(
                        b"stty size\nprintf '%s\\n' \"$((value + 2))\" >&2\nexit 23\n".to_vec(),
                    ),
                )
                .await
                .unwrap();
                bytes.clear();
                loop {
                    match read_frame(&mut destination).await.unwrap().unwrap() {
                        Frame::Stdout(data) => bytes.extend(data),
                        Frame::Exit(code) => {
                            assert_eq!(code, 23);
                            break;
                        }
                        frame => panic!("unexpected terminal output {frame:?}"),
                    }
                }
                assert!(bytes.windows(8).any(|s| s == b"50 132\r\n"));
                assert!(bytes.windows(4).any(|s| s == b"43\r\n"));
            };
            tokio::join!(pump, peer);
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn terminal_eof_cancels_instead_of_leaving_an_interactive_child() {
        run!(|service| async move {
            let mut session = start_session(
                service.clock.blocking_work_sender(),
                shell_spec("/bin/sh", true),
                Some(TerminalSize { rows: 24, cols: 80 }),
            )
            .unwrap();
            let ProcessOutput::Started { pid } = session.events.process.recv().await.unwrap()
            else {
                panic!("not started");
            };
            let identity = ChildIdentity::open(pid);
            let mut bytes = Vec::new();
            write_frame(&mut bytes, &Frame::StdinClosed).await.unwrap();
            receive_input(&mut bytes.as_slice(), &mut session.input)
                .await
                .unwrap();
            drop(session);
            identity.wait();
        });
    }

    #[test]
    fn member_output_remains_live_and_eof_drains_the_real_exit() {
        run!(|service| async move {
            let mut session = start_session(
                service.clock.blocking_work_sender(),
                child_spec("echo"),
                None,
            )
            .unwrap();
            assert!(matches!(
                session.events.process.recv().await.unwrap(),
                ProcessOutput::Started { .. }
            ));
            // The start gate already granted this session; revoking the
            // capability must not re-check or cancel the in-flight effect.
            service.access.revoke(caller(), None).unwrap();
            let (mut source, mut reader) = tokio::io::duplex(64);
            let (mut writer, mut destination) = tokio::io::duplex(64);
            let pump = async {
                tokio::select! {
                    result = receive_input(&mut reader, &mut session.input) => panic!("stdin preempted output: {result:?}"),
                    result = session_output(&mut writer, &mut session.events) => result.unwrap(),
                }
            };
            let peer = async {
                write_frame(&mut source, &Frame::Stdin(b"x".to_vec()))
                    .await
                    .unwrap();
                let (mut out, mut err) = (Vec::new(), Vec::new());
                while !out.ends_with(b"OUT_LIVE\n") || !err.ends_with(b"ERR_LIVE\n") {
                    match read_frame(&mut destination).await.unwrap().unwrap() {
                        Frame::Stdout(bytes) => out.extend(bytes),
                        Frame::Stderr(bytes) => err.extend(bytes),
                        frame => panic!("early terminal event {frame:?}"),
                    }
                }
                write_frame(&mut source, &Frame::Stdin(b"after eof".to_vec()))
                    .await
                    .unwrap();
                write_frame(&mut source, &Frame::StdinClosed).await.unwrap();
                loop {
                    match read_frame(&mut destination).await.unwrap().unwrap() {
                        Frame::Stdout(bytes) => out.extend(bytes),
                        Frame::Exit(23) => break,
                        frame => panic!("unexpected final frame {frame:?}"),
                    }
                }
                assert!(out.ends_with(b"after eof"));
                assert_eq!(err, b"ERR_LIVE\n");
            };
            tokio::join!(pump, peer);
        });
    }

    #[cfg(any(target_os = "linux", windows))]
    #[test]
    fn broken_stdin_does_not_mask_a_real_nonzero_exit() {
        run!(|service| async move {
            let mut session = start_session(
                service.clock.blocking_work_sender(),
                child_spec("exit"),
                None,
            )
            .unwrap();
            let ProcessOutput::Started { pid } = session.events.process.recv().await.unwrap()
            else {
                panic!("not started");
            };
            let identity = ChildIdentity::open(pid);
            session.input.write_chunk(&mut b"x".to_vec()).await.unwrap();
            identity.wait();
            let (mut source, mut reader) = tokio::io::duplex(32);
            write_frame(&mut source, &Frame::Stdin(b"too late".to_vec()))
                .await
                .unwrap();
            let mut bytes = Vec::new();
            tokio::select! {
                biased;
                result = receive_input(&mut reader, &mut session.input) => panic!("input masked exit: {result:?}"),
                result = session_output(&mut bytes, &mut session.events) => result.unwrap(),
            }
            let mut reader = bytes.as_slice();
            let (mut out, mut err) = (Vec::new(), Vec::new());
            while let Some(frame) = read_frame(&mut reader).await.unwrap() {
                match frame {
                    Frame::Stdout(bytes) => out.extend(bytes),
                    Frame::Stderr(bytes) => err.extend(bytes),
                    Frame::Exit(code) => {
                        assert_eq!(code, 23);
                        assert!(out.ends_with(b"OUT_TAIL\n"));
                        assert!(err.ends_with(b"ERR_TAIL\n"));
                        assert!(reader.is_empty(), "frames after exit");
                        return;
                    }
                    frame => panic!("unexpected frame {frame:?}"),
                }
            }
            panic!("missing real exit status");
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn saturated_pipe_write_settles_when_output_owner_cancels() {
        use std::os::fd::AsRawFd;
        run!(|service| async move {
            let mut session = start_session(
                service.clock.blocking_work_sender(),
                child_spec("overflow"),
                None,
            )
            .unwrap();
            let Some(ProcessOutput::Started { pid }) = session.events.process.recv().await else {
                panic!("child did not start")
            };
            let identity = ChildIdentity::open(pid);
            let ShellInput::Direct(Some(pipe)) = &session.input else {
                unreachable!()
            };
            // The child reads only one trigger byte before blocking on output.
            let capacity = unsafe { libc::fcntl(pipe.as_raw_fd(), libc::F_GETPIPE_SZ) };
            assert!(capacity > 0);
            let mut data = vec![b'x'; capacity as usize + 2];
            pipe.writable().await.unwrap();
            let mut written = 0;
            loop {
                match pipe.try_write(&data) {
                    Ok(count) => written += count,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                    result => panic!("filling child pipe: {result:?}"),
                }
            }
            assert!(written > 0);
            let write = session.input.write_chunk(&mut data);
            tokio::pin!(write);
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(write.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            drop(session.events);
            identity.wait();
            assert_eq!(write.await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        });
    }

    #[cfg(any(target_os = "linux", windows))]
    #[test]
    fn unconsumed_output_backpressures_and_owner_drop_reaps_the_child() {
        run!(|service| async move {
            let mut session = start_session(
                service.clock.blocking_work_sender(),
                child_spec("overflow"),
                None,
            )
            .unwrap();
            let ProcessOutput::Started { pid } = session.events.process.recv().await.unwrap()
            else {
                panic!("not started");
            };
            let identity = ChildIdentity::open(pid);
            session.input.write_chunk(&mut b"x".to_vec()).await.unwrap();
            // The independent stream owner releases blocked output even while
            // the caller retains the input endpoint.
            drop(session.events);
            identity.wait();
            #[cfg(target_os = "linux")]
            {
                use std::os::fd::AsRawFd;
                let ShellInput::Direct(Some(pipe)) = &session.input else {
                    unreachable!()
                };
                // A concurrent fork can hold the CLOEXEC read end until exec.
                // Child exit and the kernel's last-reader notification need not coincide.
                let mut fd = libc::pollfd {
                    fd: pipe.as_raw_fd(),
                    events: 0,
                    revents: 0,
                };
                // SAFETY: pipe owns fd for the duration of the bounded poll.
                assert_eq!(unsafe { libc::poll(&mut fd, 1, 5_000) }, 1);
                assert_ne!(fd.revents & libc::POLLERR, 0, "stdin still has a reader");
            }
            assert!(
                session
                    .input
                    .write_chunk(&mut b"late".to_vec())
                    .await
                    .is_err()
            );
        });
    }
    #[test]
    fn features_reply_advertises_native_v2_surface() {
        use crate::sshshim::features;
        let Frame::FeaturesReply {
            protocol,
            features: bits,
        } = features_reply()
        else {
            panic!("features reply has the wrong frame type");
        };
        assert_eq!(protocol, features::PROTOCOL_VERSION);
        assert_eq!(
            bits,
            features::NATIVE_V2 | features::SHELL_OPEN_V2 | features::KEEPALIVE
        );
        assert_eq!(bits & features::NATIVE_COPY, 0);
    }

    #[test]
    fn v2_dial_policy_is_parsed_from_the_open_frame() {
        let dial = ShellDial::from_frame(&Frame::ShellOpenV2 {
            target: "member".to_owned(),
            command: None,
            terminal: None,
            env: Vec::new(),
            cwd: None,
            connect_timeout_ms: 2_500,
            connection_attempts: 0,
            family: Family::Inet6,
        });
        assert_eq!(dial.timeout, Some(Duration::from_millis(2_500)));
        assert_eq!(dial.attempts, 0);
        assert_eq!(dial.family, Family::Inet6);

        let dial = ShellDial::from_frame(&Frame::Open {
            target: "member".to_owned(),
        });
        assert_eq!(dial.timeout, None);
        assert_eq!(dial.attempts, 1);
        assert_eq!(dial.family, Family::Any);

        let dial = ShellDial::from_frame(&Frame::ShellOpenV2 {
            target: "member".to_owned(),
            command: None,
            terminal: None,
            env: Vec::new(),
            cwd: None,
            connect_timeout_ms: 0,
            connection_attempts: 3,
            family: Family::Inet,
        });
        assert_eq!(dial.timeout, None, "zero disables the dial deadline");
        assert_eq!(dial.attempts, 3);
        assert_eq!(dial.family, Family::Inet);
    }

    #[test]
    fn address_family_filter_is_a_hard_filter() {
        let v4: std::net::SocketAddr = "192.0.2.1:22".parse().unwrap();
        let v6: std::net::SocketAddr = "[2001:db8::1]:22".parse().unwrap();
        assert_eq!(filter_family(&[v4, v6], Family::Any).unwrap(), vec![v4, v6]);
        assert_eq!(filter_family(&[v4, v6], Family::Inet).unwrap(), vec![v4]);
        assert_eq!(filter_family(&[v4, v6], Family::Inet6).unwrap(), vec![v6]);
        assert!(filter_family(&[v6], Family::Inet).is_err());
        assert!(filter_family(&[], Family::Inet6).is_err());
    }

    struct ScriptedDial {
        outcomes: &'static [bool],
        calls: usize,
    }

    impl DialAttempt for ScriptedDial {
        type Output = usize;

        fn run(&mut self) -> impl Future<Output = Result<usize>> + Send {
            self.calls += 1;
            let call = self.calls;
            let ok = self.outcomes.get(call - 1).copied().unwrap_or(false);
            async move {
                if ok {
                    Ok(call)
                } else {
                    bail!("attempt {call} failed")
                }
            }
        }
    }

    #[test]
    fn dial_retries_only_before_ready() {
        run!(|_service| async move {
            let mut dial = ScriptedDial {
                outcomes: &[false, false, true],
                calls: 0,
            };
            assert_eq!(run_dial_attempts(3, &mut dial).await.unwrap(), 3);
            assert_eq!(dial.calls, 3);

            let mut dial = ScriptedDial {
                outcomes: &[true, true],
                calls: 0,
            };
            assert_eq!(run_dial_attempts(5, &mut dial).await.unwrap(), 1);
            assert_eq!(dial.calls, 1);

            let mut dial = ScriptedDial {
                outcomes: &[],
                calls: 0,
            };
            assert!(run_dial_attempts(0, &mut dial).await.is_err());
            assert_eq!(dial.calls, 1);

            let mut dial = ScriptedDial {
                outcomes: &[false, false],
                calls: 0,
            };
            assert!(run_dial_attempts(2, &mut dial).await.is_err());
            assert_eq!(dial.calls, 2);
        });
    }

    #[test]
    fn features_query_precedes_a_v2_open() {
        run_shell!("/bin/sh", |service| async move {
            let (mut client, mut request) = tokio::io::duplex(512);
            write_frame(&mut client, &Frame::Features).await.unwrap();
            write_frame(
                &mut client,
                &Frame::ShellOpenV2 {
                    target: service.driver.listen_addr(),
                    command: Some("exit 0".to_owned()),
                    terminal: None,
                    env: Vec::new(),
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
            )
            .await
            .unwrap();
            write_frame(&mut client, &Frame::StdinClosed).await.unwrap();
            let mut output = Vec::new();
            service
                .request(&mut request, &mut output, 0, &caller())
                .await
                .unwrap();
            drop(client);
            let mut reader = output.as_slice();
            assert_eq!(
                read_frame(&mut reader).await.unwrap(),
                Some(features_reply())
            );
            assert_eq!(read_frame(&mut reader).await.unwrap(), Some(Frame::Ready));
            loop {
                match read_frame(&mut reader).await.unwrap().unwrap() {
                    Frame::Stdout(bytes) | Frame::Stderr(bytes) => {
                        assert!(bytes.is_empty(), "unexpected shell output");
                    }
                    Frame::Exit(0) => break,
                    frame => panic!("unexpected shell frame {frame:?}"),
                }
            }
        });
    }

    #[cfg(unix)]
    #[test]
    fn keepalive_is_acked_without_touching_shell_io() {
        run_shell!("/bin/sh", |service| async move {
            let (mut client, mut request) = tokio::io::duplex(512);
            write_frame(
                &mut client,
                &Frame::ShellOpenV2 {
                    target: service.driver.listen_addr(),
                    command: Some("cat; exit 0".to_owned()),
                    terminal: None,
                    env: Vec::new(),
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
            )
            .await
            .unwrap();
            write_frame(&mut client, &Frame::Keepalive).await.unwrap();
            write_frame(&mut client, &Frame::StdinClosed).await.unwrap();
            let mut output = Vec::new();
            service
                .request(&mut request, &mut output, 0, &caller())
                .await
                .unwrap();
            drop(client);
            let mut reader = output.as_slice();
            assert_eq!(read_frame(&mut reader).await.unwrap(), Some(Frame::Ready));
            let mut acked = false;
            let mut stdout = Vec::new();
            loop {
                match read_frame(&mut reader).await.unwrap().unwrap() {
                    Frame::KeepaliveAck => {
                        assert!(!acked, "duplicate keepalive ack");
                        acked = true;
                    }
                    Frame::Stdout(bytes) => stdout.extend(bytes),
                    Frame::Stderr(_) => {}
                    Frame::Exit(0) => break,
                    frame => panic!("unexpected shell frame {frame:?}"),
                }
            }
            assert!(acked, "keepalive was not acknowledged");
            assert!(
                stdout.is_empty(),
                "keepalive leaked into shell stdin/stdout: {stdout:?}"
            );
        });
    }

    #[cfg(unix)]
    #[test]
    fn v2_terminal_is_a_pty() {
        run_shell!("/bin/sh", |service| async move {
            let (mut client, mut request) = tokio::io::duplex(512);
            write_frame(
                &mut client,
                &Frame::ShellOpenV2 {
                    target: service.driver.listen_addr(),
                    command: Some("stty size".to_owned()),
                    terminal: Some(TerminalSize { rows: 24, cols: 80 }),
                    env: Vec::new(),
                    cwd: None,
                    connect_timeout_ms: 0,
                    connection_attempts: 0,
                    family: Family::Any,
                },
            )
            .await
            .unwrap();
            let mut output = Vec::new();
            service
                .request(&mut request, &mut output, 0, &caller())
                .await
                .unwrap();
            drop(client);
            let mut reader = output.as_slice();
            assert_eq!(read_frame(&mut reader).await.unwrap(), Some(Frame::Ready));
            let mut stdout = Vec::new();
            loop {
                match read_frame(&mut reader).await.unwrap().unwrap() {
                    Frame::Stdout(bytes) => stdout.extend(bytes),
                    Frame::Stderr(_) => {}
                    Frame::Exit(0) => break,
                    frame => panic!("unexpected shell frame {frame:?}"),
                }
            }
            assert!(
                stdout.windows(7).any(|window| window == b"24 80\r\n"),
                "{stdout:?}"
            );
        });
    }

    #[test]
    fn peer_closing_after_features_is_a_clean_probe() {
        run!(|service| async move {
            let mut input = Vec::new();
            write_frame(&mut input, &Frame::Features).await.unwrap();
            let mut output = Vec::new();
            service
                .request(&mut input.as_slice(), &mut output, 0, &caller())
                .await
                .unwrap();
            let mut output = output.as_slice();
            assert_eq!(
                read_frame(&mut output).await.unwrap(),
                Some(features_reply())
            );
            assert_eq!(read_frame(&mut output).await.unwrap(), None);
        });
    }

    #[test]
    fn unknown_frame_is_a_protocol_error() {
        run!(|service| async move {
            let bytes = [u8::MAX, 0, 0, 0, 0];
            let mut input = bytes.as_slice();
            let mut output = Vec::new();
            let error = service
                .request(&mut input, &mut output, 0, &caller())
                .await
                .unwrap_err();
            assert!(
                format!("{error:#}").contains("unknown shell frame 255"),
                "{error:#}"
            );
            assert!(output.is_empty());
        });
    }
}

#[cfg(test)]
mod observation_forwarding_tests {
    use super::*;
    #[test]
    fn successful_forwarding_counts_payload_once() {
        let engine = swactor_engine::Engine::new(
            swactor::runtime::RuntimeParts::new(Default::default()),
            swactor_engine::TokioBackend::new(Default::default()).unwrap(),
        )
        .unwrap();
        let obs = Observability::for_test(
            engine.handle(),
            engine.task_spawner(),
            iroh::SecretKey::generate().public(),
        );
        crate::test_support::run(engine.task_spawner(), async move {
            let guard = obs.session("peer".into(), false);
            let mut source = Vec::new();
            write_frame(&mut source, &Frame::Stdin(vec![7; 4096]))
                .await
                .unwrap();
            write_frame(&mut source, &Frame::StdinClosed).await.unwrap();
            let mut forwarded = Vec::new();
            // EOF ends the local owner, but the already-forwarded chunk counts.
            assert!(
                forward_input(&mut source.as_slice(), &mut forwarded, false, Some(&guard))
                    .await
                    .is_err()
            );
            let snapshot = obs.snapshots(1, 1);
            assert_eq!(snapshot[1].1["rows"][0]["stdin_bytes"], 4096);
            assert_eq!(snapshot[2].1["stdin_bytes"], 4096);
            assert_eq!(
                read_frame(&mut forwarded.as_slice()).await.unwrap(),
                Some(Frame::Stdin(vec![7; 4096]))
            );
            drop(guard);
            assert_eq!(obs.snapshots(2, 2)[1].1["rows"][0]["state"], "cancelled");
        });
    }
}
