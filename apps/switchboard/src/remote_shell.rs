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
    Frame, MAX_DATA, SessionKind, SessionReader, ShellWire, read_frame, read_frame_reusing,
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
        let mut request = self
            .clock
            .timeout(Duration::from_secs(10), read_frame(recv))
            .await
            .map_err(|_| anyhow::anyhow!("shell request timed out"))??
            .context("shell request closed")?;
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
        let (target, size, exec) = match request {
            request @ (Frame::Echo(_) | Frame::Sample { .. }) => {
                // Telemetry frames can ride the reusable shell transport. The
                // model has no telemetry stream capability: telemetry is a
                // connection gate, covered by the dedicated telemetry ALPN and
                // its production trace. This frame-level re-check is the
                // declared abstraction in PRODUCTION_MAPPING.md.
                if !authority::stream_allowed(&self.access, &peer, Capability::Telemetry, true) {
                    #[cfg(not(test))]
                    connection.close(1u32.into(), b"unauthorized: telemetry capability required");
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
            Frame::Open { target } => (target, None, None),
            Frame::OpenTerminal { target, size } => (target, Some(size), None),
            Frame::Exec {
                target,
                program,
                args,
            } => (target, None, Some((program, args))),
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
        let spec = match exec {
            Some((command, args)) => ProcessSpec {
                command,
                args,
                env: Default::default(),
                working_dir: None,
                label: Some("remote-exec".to_owned()),
            },
            None => shell_spec(&self.shell, size.is_some()),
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
            tokio::select! {
                _ = disconnected => Ok(()),
                result = receive_input(recv, &mut session.input) => result,
                result = session_output(
                    send,
                    &mut session.events,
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
        let (alpn, options) = if reusable {
            (
                REUSABLE_ALPN,
                ConnectOptions::new().with_additional_alpns(vec![ALPN.to_vec()]),
            )
        } else {
            (ALPN, ConnectOptions::new())
        };
        self.clock
            .timeout(Duration::from_secs(10), async {
                let connecting = self
                    .driver
                    .endpoint()
                    .connect_with_opts(address, alpn, options)
                    .await?;
                Ok::<_, anyhow::Error>(connecting.await?)
            })
            .await
            .map_err(|_| anyhow::anyhow!("remote node connection timed out"))?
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
        let mut raw_download = false;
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
                            &mut stream, &mut wire.recv, &mut wire.send, request, &mut raw_download, &self.clock,
                        ).await;
                    }
                    request @ (Frame::Open { .. }
                    | Frame::Exec { .. }
                    | Frame::OpenTerminal { .. }) => break request,
                    _ => bail!("expected a shell or exec open request"),
                }
            };
            let exec = matches!(request, Frame::Exec { .. });
            let (target, terminal) = match &mut request {
                Frame::Open { target } | Frame::Exec { target, .. } => (target, false),
                Frame::OpenTerminal { target, .. } => (target, true),
                _ => bail!("expected a shell or exec open request"),
            };
            let peer = self.resolve(target).await?;
            *target = peer.to_string();
            let observation = self.observability.session(peer.to_string(), exec);
            let mut timings = Timings::enabled(Role::Operator, Some(observation.id()));
            let (transport, mut wire) = {
                let _dial = StartupSpan::start(timings.as_mut().map(|timings| &mut timings.dial_us));
                self.open_session(peer).await?
            };
            let connection = transport.transport();
            if let Some(timings) = timings.as_mut() {
                timings.path_at_dial = Some(selected_path(connection));
            }
            let startup = {
                let _ready = StartupSpan::start(timings.as_mut().map(|timings| &mut timings.ready_us));
                self.start_remote(&mut wire, &mut stream, observation.id(), &request).await
            };
            if let Err(error) = startup {
                // A later explicit request can redial. Never replay this request
                // or close the transport out from under an active sibling.
                self.connections.forget(&transport);
                return Err(error);
            }
            if let Some(timings) = timings.as_mut() {
                timings.path_at_ready = Some(selected_path(connection));
            }
            observation.ready();
            write_frame(&mut stream, &Frame::Ready).await?;
            let (mut local_read, mut local_write) = local_control::split(&mut stream);
            let result = tokio::select! {
                result = forward_input(&mut local_read, &mut wire.send, terminal, Some(&observation)) => result,
                result = self.forward_output(&mut wire.recv, &mut local_write, Some(&observation), timings.as_mut()) => result,
            };
            if let Some(timings) = timings.as_mut() {
                timings.path_at_end = Some(selected_path(connection));
            }
            result
        }
        .await;
        if let Err(error) = result {
            if raw_download {
                // Closing the local stream before CopyDone discards the temp;
                // a framed error inserted here could be mistaken for file data.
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
            ensure!(
                done || matches!(packet.kind, SessionKind::Stdout | SessionKind::Stderr),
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
        &["-i"]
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

pub(crate) async fn receive_input<R: AsyncRead + Unpin>(
    reader: &mut R,
    input: &mut ShellInput,
) -> Result<()> {
    let mut closed = false;
    let mut reader = session_reader(reader);
    let mut storage = Vec::new();
    loop {
        let result = match read_frame_reusing(&mut reader, &mut storage).await? {
            Some(Frame::Stdin(mut bytes)) if !closed => {
                let result = input.write_chunk(&mut bytes).await;
                storage = bytes;
                result
            }
            Some(Frame::StdinClosed) if !closed => {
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
            Some(Frame::Resize(size)) if !closed => match input {
                ShellInput::Terminal(input) => input.resize(size).await,
                _ => bail!("resize requires a terminal session"),
            },
            None => bail!("shell input disconnected"),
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

pub(crate) async fn session_output<W: ShellWire>(
    writer: &mut W,
    events: &mut ShellOutput,
    #[cfg(not(test))] timings: Option<&mut Timings>,
) -> Result<()> {
    #[cfg(not(test))]
    if let Some(timings) = timings {
        return session_output_inner(writer, events, &mut timings.output).await;
    }
    session_output_inner(writer, events, &mut Stages::<()>::default()).await
}

async fn session_output_inner<W: ShellWire>(
    writer: &mut W,
    events: &mut ShellOutput,
    stages: &mut Stages<impl Stage>,
) -> Result<()> {
    let code = drain_output(writer, events, stages).await?;
    measure(&mut stages.write, write_frame(writer, &Frame::Exit(code))).await
}

async fn drain_output<W: ShellWire>(
    writer: &mut W,
    events: &mut ShellOutput,
    stages: &mut Stages<impl Stage>,
) -> Result<i32> {
    #[cfg(target_os = "linux")]
    if let Some([stdout, stderr]) = &events.pipes {
        // Reaping can race unread pipe bytes; EOF can also precede exit.
        // Require both, while still surfacing a supervisor failure promptly.
        let status = async { exit_code(events.process.recv().await) };
        let ((), code) = tokio::try_join!(drain_pipes(writer, stdout, stderr, stages), status)?;
        return Ok(code);
    }
    loop {
        let (event, extra) = measure(&mut stages.read, events.process.recv_batch(MAX_DATA)).await;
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
    stages: &mut Stages<impl Stage>,
) -> Result<()> {
    let (mut out_open, mut err_open) = (true, true);
    let mut frame = Vec::new();
    while out_open || err_open {
        let (err, read) = measure(&mut stages.read, async {
            let (err, ready) = tokio::select! {
                ready = stdout.readable(), if out_open => (false, ready),
                ready = stderr.readable(), if err_open => (true, ready),
            };
            let pipe = if err { stderr } else { stdout };
            let read = ready.and_then(|()| {
                frame.clear();
                frame.reserve(5 + MAX_DATA);
                frame.extend_from_slice(&[0; 5]);
                pipe.try_read_buf(&mut bytes::BufMut::limit(&mut frame, MAX_DATA))
            });
            (err, read)
        })
        .await;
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

    fn run<F: Future<Output = ()> + Send + 'static>(
        engine: &Engine,
        _runtime: Runtime,
        tasks: TaskSpawner,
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
            shell: String::new(),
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
