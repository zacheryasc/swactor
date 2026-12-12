//! Peer side of native forwarding (§6). The service accepts the forwarding
//! ALPN, gates the connection on the existing `shell` authority, dials targets
//! for client-side forwards, and binds/accepts for remote forwards.
//!
//! Nothing here is exposed publicly except [`Service`], [`ALPN`], and the
//! counters: the daemon composition root owns the spawn and ALPN registration.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail, ensure};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use iroh::PublicKey;
use iroh::endpoint::{ConnectOptions, Connection, RecvStream, SendStream};
use iroh::{EndpointAddr, RelayUrl};
use iroh_driver::IrohDriver;
use swactor_engine::{EngineHandle, TaskSpawner};
use switchboard::access::{Access, Capability};
use switchboard::authority::{self, Authority, SessionLease, StreamLease};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, watch};

use super::bind::BoundListener;
use super::limits::{Counters, Limits, ListenerBudget, StreamBudget, StreamPermit};
use super::net::{self, NetRead, NetStream, NetWrite};
use super::wire::{self, Control, Dial, Direction, ErrorCode, Family, ForwardOpen};

pub const ALPN: &[u8] = wire::ALPN;

type Task = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// Borrowed per-open plumbing shared by the control loop and [`Service::open`].
struct OpenContext<'a> {
    session: &'a Session,
    control: &'a mut SendStream,
    control_tx: &'a mpsc::Sender<Control>,
    tasks: &'a mut FuturesUnordered<Task>,
    activity: watch::Sender<()>,
}

/// Map a peer identity to a dialable endpoint address. The daemon supplies a
/// closure that adds its configured relay and current direct paths.
pub type Resolver = Arc<dyn Fn(&PublicKey) -> EndpointAddr + Send + Sync>;

pub struct Service {
    pub tasks: TaskSpawner,
    pub clock: EngineHandle,
    pub driver: Arc<IrohDriver>,
    pub access: Access,
    /// `None` only in pure test fixtures; production always gates through it.
    pub authority: Option<Arc<Authority>>,
    pub resolver: Option<Resolver>,
    pub relay: Option<RelayUrl>,
    pub limits: Limits,
    pub counters: Arc<Counters>,
}

impl Service {
    /// Accept forwarding ALPN sessions and local shim relay connections until
    /// the daemon stops. The local socket lives beside the shell control socket.
    pub async fn run(self: Arc<Self>) -> Result<()> {
        #[cfg(test)]
        {
            let _ = self;
            bail!("the daemon forwarding service is not available in tests; use run_at");
        }
        #[cfg(not(test))]
        {
            #[cfg(unix)]
            let listener = {
                let path = super::mux::default_path()?;
                super::mux::local::Listener::bind(&path).context("start local forwarding socket")?
            };
            let mut ingress = self.driver.ingress_changed();
            loop {
                for (peer, connection) in self.driver.drain_accepted_for_alpn(ALPN) {
                    let peer = PublicKey::from_bytes(&peer.0)?;
                    self.spawn_connection(peer, connection);
                }
                #[cfg(unix)]
                tokio::select! {
                    changed = ingress.changed() => { changed.context("forwarding transport closed")?; }
                    accepted = listener.accept() => {
                        let stream = accepted?;
                        let service = self.clone();
                        self.tasks.spawn(async move {
                            if let Err(error) = super::relay::serve(service, stream).await {
                                eprintln!("Forwarding relay: {error:#}");
                            }
                        });
                    }
                }
                #[cfg(not(unix))]
                ingress
                    .changed()
                    .await
                    .context("forwarding transport closed")?;
            }
        }
    }

    /// Run one local relay listener at a caller-selected path. Tests use this
    /// instead of the daemon's per-user rendezvous.
    #[cfg(unix)]
    pub async fn run_at(self: Arc<Self>, path: std::path::PathBuf) -> Result<()> {
        let listener = super::mux::local::Listener::bind(&path)?;
        let mut ingress = self.driver.ingress_changed();
        loop {
            for (peer, connection) in self.driver.drain_accepted_for_alpn(ALPN) {
                let peer = PublicKey::from_bytes(&peer.0)?;
                self.spawn_connection(peer, connection);
            }
            tokio::select! {
                changed = ingress.changed() => { changed.context("forwarding transport closed")?; }
                accepted = listener.accept() => {
                    let stream = accepted?;
                    let service = self.clone();
                    self.tasks.spawn(async move {
                        if let Err(error) = super::relay::serve(service, stream).await {
                            eprintln!("Forwarding relay: {error:#}");
                        }
                    });
                }
            }
        }
    }

    fn spawn_connection(self: &Arc<Self>, peer: PublicKey, connection: Connection) {
        self.counters.sessions.fetch_add(1, Ordering::Relaxed);
        let service = self.clone();
        self.tasks.spawn(async move {
            let close = connection.clone();
            if let Err(error) = service.serve_connection(peer, connection).await {
                eprintln!("Forwarding: {error:#}");
                close.close(1u32.into(), b"forwarding session failed");
            }
        });
    }

    pub(crate) fn endpoint_addr(&self, peer: &PublicKey) -> EndpointAddr {
        if let Some(resolver) = &self.resolver {
            return resolver(peer);
        }
        let mut address = EndpointAddr::new(*peer);
        if let Some(relay) = &self.relay {
            address = address.with_relay_url(relay.clone());
        }
        address
    }

    async fn dial_target(&self, dial: &Dial, family: Family) -> Result<NetStream> {
        match self
            .clock
            .timeout(self.limits.dial_timeout, net::dial(dial, family))
            .await
        {
            Ok(result) => result,
            Err(_) => {
                self.counters.resets.fetch_add(1, Ordering::Relaxed);
                bail!("forwarding target dial timed out")
            }
        }
    }

    pub(crate) async fn connect(&self, peer: PublicKey) -> Result<Connection> {
        let address = self.endpoint_addr(&peer);
        let connecting = self
            .driver
            .endpoint()
            .connect_with_opts(address, ALPN, ConnectOptions::new())
            .await
            .map_err(|error| anyhow::anyhow!("connect forwarding peer: {error}"))?;
        connecting
            .await
            .map_err(|error| anyhow::anyhow!("connect forwarding peer: {error}"))
    }

    async fn serve_connection(
        self: Arc<Self>,
        peer: PublicKey,
        connection: Connection,
    ) -> Result<()> {
        let (conn_slot, authorization) = match &self.authority {
            Some(authority) => {
                let Some(authorization) =
                    authority.authorize_connection(&peer, Some(Capability::Shell))
                else {
                    connection.close(1u32.into(), b"unauthorized: shell capability required");
                    return Ok(());
                };
                let slot = authorization.connection_id();
                (slot, Some(authorization))
            }
            None => {
                ensure!(
                    authority::stream_allowed(&self.access, &peer, Capability::Shell, true),
                    "unauthorized forwarding peer"
                );
                (0, None)
            }
        };
        if let Some(authorization) = authorization {
            authorization.spawn(&self.tasks, connection.clone());
        }
        let session_lease = self.begin_session(peer)?;
        if let Some(lease) = &session_lease {
            let _ = lease.effect();
        }
        let (send, recv) = connection
            .accept_bi()
            .await
            .context("accept forwarding control stream")?;
        let session = Session::new(&self);
        let stdio = self
            .serve_control(&peer, &connection, conn_slot, session, (send, recv))
            .await?;
        if let Some((send, recv, open, target)) = stdio {
            self.serve_stdio(&peer, conn_slot, send, recv, &open, target)
                .await?;
        }
        drop(session_lease);
        Ok(())
    }

    fn begin_session(&self, peer: PublicKey) -> Result<Option<SessionLease>> {
        let Some(authority) = &self.authority else {
            ensure!(
                authority::session_allowed(&self.access, &peer, Capability::Shell, true),
                "unauthorized forwarding session"
            );
            return Ok(None);
        };
        let lease = authority
            .begin_session(peer, Capability::Shell, &authority.node())
            .context("forwarding session denied by the shell authority")?;
        let _ = lease.effect();
        Ok(Some(lease))
    }

    fn begin_stream(&self, peer: PublicKey, conn_slot: u32) -> Result<Option<StreamLease>> {
        let Some(authority) = &self.authority else {
            ensure!(
                authority::stream_allowed(&self.access, &peer, Capability::Shell, true),
                "unauthorized forwarding stream"
            );
            return Ok(None);
        };
        let lease = authority
            .begin_stream(conn_slot, Capability::Shell, &authority.node())
            .context("forwarding stream denied by the shell authority")?;
        ensure!(lease.start(), "forwarding stream could not start");
        Ok(Some(lease))
    }

    /// Read opens until the control stream ends. A stdio open takes over the
    /// control stream itself, so it is returned to the caller with raw halves.
    async fn serve_control(
        self: &Arc<Self>,
        peer: &PublicKey,
        connection: &Connection,
        conn_slot: u32,
        session: Session,
        streams: (SendStream, RecvStream),
    ) -> Result<Option<(SendStream, RecvStream, ForwardOpen, NetStream)>> {
        let (mut send, mut recv) = streams;
        let (control_tx, mut control_rx) = mpsc::channel::<Control>(64);
        let (activity_tx, mut activity_rx) = watch::channel(());
        let mut tasks: FuturesUnordered<Task> = FuturesUnordered::new();
        let mut opened_any = false;
        loop {
            tokio::select! {
                biased;
                frame = wire::read_control(&mut recv) => {
                    let frame = frame?;
                    let Some(frame) = frame else { break };
                    let Control::Open(open) = frame else {
                        match frame {
                            Control::Reset { id, stream_id } => {
                                session.pending.lock().await.remove(&stream_id);
                                let _ = id;
                                continue;
                            }
                            _ => bail!("unexpected forwarding control frame from peer"),
                        }
                    };
                    opened_any = true;
                    if let Some((open, target)) = self
                        .open(
                            open,
                            OpenContext {
                                session: &session,
                                control: &mut send,
                                control_tx: &control_tx,
                                tasks: &mut tasks,
                                activity: activity_tx.clone(),
                            },
                        )
                        .await?
                    {
                        drop(tasks);
                        return Ok(Some((send, recv, open, target)));
                    }
                }
                Some(frame) = control_rx.recv() => {
                    wire::write_control(&mut send, &frame).await?;
                }
                accepted = connection.accept_bi() => {
                    let (data_send, data_recv) = match accepted {
                        Ok(streams) => streams,
                        Err(_) => break,
                    };
                    let service = self.clone();
                    let peer = *peer;
                    let session = session.clone();
                    let activity = activity_tx.clone();
                    tasks.push(Box::pin(async move {
                        service
                            .serve_data(&peer, conn_slot, session, data_send, data_recv, activity)
                            .await
                    }));
                }
                changed = self.clock.timeout(self.limits.idle, activity_rx.changed()) => {
                    match changed {
                        Ok(Ok(())) => {}
                        _ => bail!("forwarding session idle timeout"),
                    }
                }
                result = tasks.next(), if !tasks.is_empty() => {
                    if let Some(Err(error)) = result {
                        eprintln!("Forwarding task: {error:#}");
                    }
                }
            }
        }
        drop(tasks);
        ensure!(opened_any, "forwarding control stream had no open request");
        Ok(None)
    }

    async fn open(
        self: &Arc<Self>,
        open: ForwardOpen,
        context: OpenContext<'_>,
    ) -> Result<Option<(ForwardOpen, NetStream)>> {
        let OpenContext {
            session,
            control,
            control_tx,
            tasks,
            activity,
        } = context;
        if let Err(error) = open.validate() {
            let _ = wire::write_control(
                control,
                &Control::Error {
                    id: open.id,
                    stream_id: None,
                    code: ErrorCode::Invalid,
                },
            )
            .await;
            return Err(error);
        }
        let mut opens = session.opens.lock().await;
        if opens.len() >= self.limits.max_forwards {
            drop(opens);
            wire::write_control(
                control,
                &Control::Error {
                    id: open.id,
                    stream_id: None,
                    code: ErrorCode::Capacity,
                },
            )
            .await?;
            return Ok(None);
        }
        if opens.contains_key(&open.id) {
            drop(opens);
            wire::write_control(
                control,
                &Control::Error {
                    id: open.id,
                    stream_id: None,
                    code: ErrorCode::Invalid,
                },
            )
            .await?;
            return Ok(None);
        }
        if matches!(open.direction, Direction::Stdio) {
            let has_other = !opens.is_empty();
            drop(opens);
            if has_other {
                wire::write_control(
                    control,
                    &Control::Error {
                        id: open.id,
                        stream_id: None,
                        code: ErrorCode::Invalid,
                    },
                )
                .await?;
                return Ok(None);
            }
            let target = match self.dial_target(&open.dial, open.family).await {
                Ok(target) => target,
                Err(_) => {
                    wire::write_control(
                        control,
                        &Control::Error {
                            id: open.id,
                            stream_id: None,
                            code: ErrorCode::Dial,
                        },
                    )
                    .await?;
                    return Ok(None);
                }
            };
            wire::write_control(
                control,
                &Control::Ready {
                    id: open.id,
                    bound: None,
                },
            )
            .await?;
            return Ok(Some((open, target)));
        }
        match open.direction {
            Direction::Local => {
                opens.insert(open.id, OpenState::Local(open.clone()));
            }
            Direction::Remote => {
                let Some(_listener_permit) = session.listeners.try_acquire() else {
                    drop(opens);
                    wire::write_control(
                        control,
                        &Control::Error {
                            id: open.id,
                            stream_id: None,
                            code: ErrorCode::Capacity,
                        },
                    )
                    .await?;
                    return Ok(None);
                };
                drop(opens);
                let listener = match super::bind::bind(&open.listener, open.family).await {
                    Ok(listener) => listener,
                    Err(error) => {
                        wire::write_control(
                            control,
                            &Control::Error {
                                id: open.id,
                                stream_id: None,
                                code: ErrorCode::Bind,
                            },
                        )
                        .await?;
                        return Err(error);
                    }
                };
                let bound = listener.address();
                let mut opens = session.opens.lock().await;
                opens.insert(open.id, OpenState::Remote(open.clone()));
                drop(opens);
                wire::write_control(control, &Control::Ready { id: open.id, bound }).await?;
                self.counters.listeners.fetch_add(1, Ordering::Relaxed);
                let session = session.clone();
                let control_tx = control_tx.clone();
                let activity = activity.clone();
                let permit = _listener_permit;
                let open_id = open.id;
                tasks.push(Box::pin(async move {
                    let _permit = permit;
                    accept_remote(listener, open_id, session, control_tx, activity).await
                }));
                return Ok(None);
            }
            Direction::Stdio => unreachable!("handled above"),
        }
        drop(opens);
        wire::write_control(
            control,
            &Control::Ready {
                id: open.id,
                bound: None,
            },
        )
        .await?;
        Ok(None)
    }

    async fn serve_data(
        &self,
        peer: &PublicKey,
        conn_slot: u32,
        session: Session,
        mut send: SendStream,
        mut recv: RecvStream,
        activity: watch::Sender<()>,
    ) -> Result<()> {
        let head = wire::read_stream_open(&mut recv).await?;
        let state = {
            let opens = session.opens.lock().await;
            opens.get(&head.open_id).cloned()
        };
        let Some(state) = state else {
            let _ = send.reset(1u32.into());
            return Ok(());
        };
        let lease = match self.begin_stream(*peer, conn_slot) {
            Ok(lease) => lease,
            Err(error) => {
                let _ = send.reset(1u32.into());
                return Err(error);
            }
        };
        let result = match state {
            OpenState::Local(open) => {
                let Some(_permit) = session.budget.try_acquire() else {
                    let _ = send.reset(1u32.into());
                    return Ok(());
                };
                let dial = match (&open.dial, &head.dial) {
                    (Dial::Socks5, Some(dial)) => dial,
                    (Dial::Socks5, None) => {
                        let _ = send.reset(1u32.into());
                        return Ok(());
                    }
                    (dial, None) => dial,
                    (_, Some(_)) => {
                        let _ = send.reset(1u32.into());
                        return Ok(());
                    }
                };
                let target = match self.dial_target(dial, open.family).await {
                    Ok(target) => target,
                    Err(error) => {
                        let _ = send.reset(1u32.into());
                        return Err(error);
                    }
                };
                self.pump_socket(peer, target, recv, send, activity).await
            }
            OpenState::Remote(_) => {
                let Some((target, _permit)) = session.pending.lock().await.remove(&head.stream_id)
                else {
                    let _ = send.reset(1u32.into());
                    return Ok(());
                };
                self.pump_socket(peer, target, recv, send, activity).await
            }
            OpenState::Stdio(_) => {
                let _ = send.reset(1u32.into());
                return Ok(());
            }
        };
        drop(lease);
        result
    }

    async fn pump_socket(
        &self,
        _peer: &PublicKey,
        target: crate::sshshim::forward::net::NetStream,
        recv: RecvStream,
        send: SendStream,
        activity: watch::Sender<()>,
    ) -> Result<()> {
        let (read, write) = target.split();
        let counters = self.counters.clone();
        let buffer = self.limits.buffer;
        let to_target =
            pump_quic_to_socket(recv, write, counters.clone(), activity.clone(), buffer);
        let from_target = pump_socket_to_quic(read, send, counters, activity, buffer);
        let (to_target, from_target) = tokio::join!(to_target, from_target);
        to_target?;
        from_target?;
        Ok(())
    }

    async fn serve_stdio(
        &self,
        peer: &PublicKey,
        conn_slot: u32,
        send: SendStream,
        recv: RecvStream,
        _open: &ForwardOpen,
        target: NetStream,
    ) -> Result<()> {
        let _lease = self.begin_stream(*peer, conn_slot)?;
        self.pump_socket(peer, target, recv, send, watch::channel(()).0)
            .await
    }
}

async fn accept_remote(
    listener: BoundListener,
    open_id: u64,
    session: Session,
    control: mpsc::Sender<Control>,
    activity: watch::Sender<()>,
) -> Result<()> {
    loop {
        let accepted = listener.accept().await?;
        let Some(permit) = session.budget.try_acquire() else {
            continue;
        };
        let stream_id =
            (session.next_stream.fetch_add(1, Ordering::Relaxed)) | wire::REMOTE_STREAM_BIT;
        session.pending.lock().await.insert(
            stream_id,
            (
                crate::sshshim::forward::net::NetStream::from_accepted(accepted),
                permit,
            ),
        );
        let _ = activity.send(());
        if control
            .send(Control::Accept {
                id: open_id,
                stream_id,
            })
            .await
            .is_err()
        {
            session.pending.lock().await.remove(&stream_id);
            return Ok(());
        }
    }
}

#[derive(Clone)]
struct Session {
    opens: Arc<tokio::sync::Mutex<HashMap<u64, OpenState>>>,
    pending: Arc<
        tokio::sync::Mutex<HashMap<u64, (crate::sshshim::forward::net::NetStream, StreamPermit)>>,
    >,
    budget: StreamBudget,
    listeners: ListenerBudget,
    next_stream: Arc<AtomicU64>,
}

impl Session {
    fn new(service: &Service) -> Self {
        Self {
            opens: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            pending: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            budget: StreamBudget::new(service.limits.max_streams, service.counters.clone()),
            listeners: ListenerBudget::new(service.limits.max_listeners),
            next_stream: Arc::new(AtomicU64::new(1)),
        }
    }
}

#[derive(Clone)]
enum OpenState {
    Local(ForwardOpen),
    Remote(ForwardOpen),
    Stdio(ForwardOpen),
}

async fn pump_socket_to_quic(
    mut read: NetRead,
    mut send: SendStream,
    counters: Arc<Counters>,
    activity: watch::Sender<()>,
    buffer: usize,
) -> Result<()> {
    let mut buffer = vec![0; buffer];
    loop {
        let count = match read.read(&mut buffer).await {
            Ok(count) => count,
            Err(error) => {
                let _ = send.reset(1u32.into());
                counters.resets.fetch_add(1, Ordering::Relaxed);
                return Err(error.into());
            }
        };
        if count == 0 {
            let _ = send.finish();
            return Ok(());
        }
        send.write_all(&buffer[..count]).await?;
        counters
            .bytes_to_client
            .fetch_add(count as u64, Ordering::Relaxed);
        let _ = activity.send(());
    }
}

async fn pump_quic_to_socket(
    mut recv: RecvStream,
    mut write: NetWrite,
    counters: Arc<Counters>,
    activity: watch::Sender<()>,
    buffer: usize,
) -> Result<()> {
    let mut buffer = vec![0; buffer];
    loop {
        let count = match recv.read(&mut buffer).await {
            Ok(Some(count)) => count,
            Ok(None) => {
                let _ = write.shutdown().await;
                return Ok(());
            }
            Err(error) => {
                let _ = write.shutdown().await;
                counters.resets.fetch_add(1, Ordering::Relaxed);
                return Err(error.into());
            }
        };
        if count == 0 {
            let _ = write.shutdown().await;
            return Ok(());
        }
        write.write_all(&buffer[..count]).await?;
        counters
            .bytes_from_client
            .fetch_add(count as u64, Ordering::Relaxed);
        let _ = activity.send(());
    }
}
