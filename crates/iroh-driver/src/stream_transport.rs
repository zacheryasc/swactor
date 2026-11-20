//! Iroh-specific implementation of the data-plane SPSC stream transport port.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use data_plane::byte_ring::{Endpoint as RingEndpoint, FlowError, RecordKind, RingProbe};
use data_plane::namespace::StreamIncarnation;
use data_plane::stream_transport::{
    LocalStreamTransport, StreamPeerDescriptor, StreamSinkRequest, StreamSourceRequest,
    StreamTransport, StreamTransportEvent, StreamTransportNotifier,
};
use iroh::endpoint::{Connection, RecvStream, SendStream};
use iroh::{Endpoint as IrohEndpoint, EndpointAddr};
use parking_lot::Mutex;
use swactor_engine::{EngineHandle, TaskSpawner};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;

pub const STREAM_ALPN: &[u8] = b"swactor/data-plane-spsc/1";
const PREAMBLE_LEN: usize = 16;
const RECORD_HEADER_LEN: usize = 5;
const MAX_PENDING_INBOUND: usize = 256;
const PENDING_INBOUND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

#[derive(Clone)]
struct TaskControl {
    wake: mpsc::Sender<()>,
    cancelled: Arc<AtomicBool>,
    cancellation: Arc<tokio::sync::Notify>,
}

impl TaskControl {
    fn pair() -> (Self, mpsc::Receiver<()>) {
        let (wake, receiver) = mpsc::channel(1);
        (
            Self {
                wake,
                cancelled: Arc::new(AtomicBool::new(false)),
                cancellation: Arc::new(tokio::sync::Notify::new()),
            },
            receiver,
        )
    }

    fn progress(&self) {
        // The bounded channel is the coalescing state. A separate pending flag
        // can lose a wake when progress races the receiver consuming its token.
        let _ = self.wake.try_send(());
    }

    fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.cancellation.notify_one();
        self.progress();
    }

    async fn cancelled(&self) {
        if !self.cancelled.load(Ordering::Acquire) {
            self.cancellation.notified().await;
        }
    }

    async fn wait(&self, receiver: &mut mpsc::Receiver<()>) -> bool {
        if self.cancelled.load(Ordering::Acquire) {
            return false;
        }
        if receiver.recv().await.is_none() {
            return false;
        }
        !self.cancelled.load(Ordering::Acquire)
    }
}

struct PendingSink {
    endpoint: RingEndpoint,
    notifier: Arc<dyn StreamTransportNotifier>,
}

struct PendingInbound {
    stream: RecvStream,
    connection: Connection,
    token: u64,
}

/// Closed transport operations, never arbitrary futures or task authority.
enum StreamCommand {
    Accept(Connection),
    Sink {
        incarnation: StreamIncarnation,
        recv: RecvStream,
        pending: PendingSink,
        control: TaskControl,
        receiver: mpsc::Receiver<()>,
    },
    Source {
        request: StreamSourceRequest,
        peer: EndpointAddr,
        control: TaskControl,
        receiver: mpsc::Receiver<()>,
    },
    ExpirePending {
        incarnation: StreamIncarnation,
        token: u64,
    },
}

impl StreamCommand {
    fn start(self, tasks: &TaskSpawner, transport: IrohStreamTransport) {
        match self {
            Self::Accept(connection) => transport.run_accept_connection(tasks, connection),
            Self::Sink {
                incarnation,
                recv,
                pending,
                control,
                receiver,
            } => {
                tasks.spawn(run_sink(
                    incarnation,
                    recv,
                    pending.endpoint,
                    pending.notifier,
                    control,
                    receiver,
                ));
            }
            Self::Source {
                request,
                peer,
                control,
                receiver,
            } => {
                tasks.spawn(run_source(
                    request.incarnation,
                    transport.inner.endpoint.clone(),
                    peer,
                    request.endpoint,
                    request.notifier,
                    control,
                    receiver,
                ));
            }
            Self::ExpirePending { incarnation, token } => {
                tasks.spawn(async move {
                    transport.inner.engine.timer(PENDING_INBOUND_TIMEOUT).await;
                    let mut state = transport.inner.state.lock();
                    if state
                        .pending_inbound
                        .get(&incarnation)
                        .is_some_and(|pending| pending.token == token)
                    {
                        state.pending_inbound.remove(&incarnation);
                    }
                });
            }
        }
    }
}

#[derive(Default)]
struct TransportState {
    pending_sinks: BTreeMap<StreamIncarnation, PendingSink>,
    pending_inbound: BTreeMap<StreamIncarnation, PendingInbound>,
    controls: BTreeMap<StreamIncarnation, Vec<TaskControl>>,
    source_probes: BTreeMap<StreamIncarnation, RingProbe>,
    sink_probes: BTreeMap<StreamIncarnation, RingProbe>,
    local_incarnations: BTreeSet<StreamIncarnation>,
    next_pending_token: u64,
    // Incarnation identities are never reused by an authority. Retain exact
    // fences for this endpoint lifetime: elapsed time cannot prove a delayed
    // stream belongs to a live owner.
    retired: BTreeSet<StreamIncarnation>,
}

struct Inner {
    engine: EngineHandle,
    endpoint: IrohEndpoint,
    state: Mutex<TransportState>,
    local: LocalStreamTransport,
}

/// Actor-safe transport command port installed into `HostDataPlaneConfig`.
/// Only its external engine-hosted command owner retains task authority.
#[derive(Clone)]
pub struct IrohStreamTransport {
    inner: Arc<Inner>,
    commands: mpsc::UnboundedSender<StreamCommand>,
}

/// Read-only resource observation without transport command or task authority.
#[derive(Clone)]
pub struct IrohStreamResourceProbe {
    inner: Arc<Inner>,
}

impl Inner {
    fn resource_snapshot(&self) -> serde_json::Value {
        let state = self.state.lock();
        serde_json::json!({
            "pending_sinks": state.pending_sinks.len(),
            "pending_inbound": state.pending_inbound.len(),
            "active_controls": state.controls.values().map(Vec::len).sum::<usize>(),
            "source_probes": state.source_probes.len(),
            "sink_probes": state.sink_probes.len(),
            "local_incarnations": state.local_incarnations.len(),
            "retired_incarnations": state.retired.len(),
        })
    }
}

impl IrohStreamResourceProbe {
    pub fn resource_snapshot(&self) -> serde_json::Value {
        self.inner.resource_snapshot()
    }
}

impl IrohStreamTransport {
    pub fn new(tasks: TaskSpawner, engine: EngineHandle, endpoint: IrohEndpoint) -> Self {
        let inner = Arc::new(Inner {
            engine,
            endpoint,
            local: LocalStreamTransport::new(),
            state: Mutex::new(TransportState::default()),
        });
        let (commands, mut receiver) = mpsc::unbounded_channel::<StreamCommand>();
        let weak_inner = Arc::downgrade(&inner);
        let weak_commands = commands.downgrade();
        let owner_tasks = tasks.clone();
        tasks.spawn(async move {
            while let Some(command) = receiver.recv().await {
                let (Some(inner), Some(commands)) = (weak_inner.upgrade(), weak_commands.upgrade())
                else {
                    break;
                };
                command.start(&owner_tasks, IrohStreamTransport { inner, commands });
            }
        });
        Self { inner, commands }
    }

    /// Current ownership, read under the same lock as install/terminate.
    /// Retired identity fences are history, not live transport resources.
    pub fn resource_snapshot(&self) -> serde_json::Value {
        self.inner.resource_snapshot()
    }

    pub fn resource_probe(&self) -> IrohStreamResourceProbe {
        IrohStreamResourceProbe {
            inner: Arc::clone(&self.inner),
        }
    }

    pub(crate) fn accept_connection(&self, connection: Connection) {
        let _ = self.commands.send(StreamCommand::Accept(connection));
    }

    fn run_accept_connection(self, tasks: &TaskSpawner, connection: Connection) {
        let transport = self;
        tasks.spawn(async move {
            while let Ok(mut recv) = connection.accept_uni().await {
                let mut preamble = [0_u8; PREAMBLE_LEN];
                if !transport
                    .inner
                    .engine
                    .timeout(PENDING_INBOUND_TIMEOUT, recv.read_exact(&mut preamble))
                    .await
                    .is_ok_and(|result| result.is_ok())
                {
                    continue;
                }
                let incarnation = decode_incarnation(preamble);
                let mut recv = Some(recv);
                let (pending, retained) = {
                    let mut state = transport.inner.state.lock();
                    if state.retired.contains(&incarnation) {
                        continue;
                    }
                    if let Some(pending) = state.pending_sinks.remove(&incarnation) {
                        (Some(pending), None)
                    } else if !state.pending_inbound.contains_key(&incarnation)
                        && state.pending_inbound.len() < MAX_PENDING_INBOUND
                    {
                        state.next_pending_token = state.next_pending_token.wrapping_add(1);
                        let token = state.next_pending_token;
                        state.pending_inbound.insert(
                            incarnation,
                            PendingInbound {
                                stream: recv.take().expect("unclaimed inbound stream"),
                                connection: connection.clone(),
                                token,
                            },
                        );
                        (None, Some(token))
                    } else {
                        (None, None)
                    }
                };
                if let Some(token) = retained {
                    transport.schedule_pending_timeout(incarnation, token);
                }
                if let Some(pending) = pending {
                    transport.start_sink(
                        incarnation,
                        recv.expect("matched inbound stream"),
                        pending,
                    );
                }
            }
            // A closed owner cannot complete unmatched incarnations. Remove
            // only its streams; another connection may already have rejoined.
            transport
                .inner
                .state
                .lock()
                .pending_inbound
                .retain(|_, pending| pending.connection.stable_id() != connection.stable_id());
        });
    }

    fn start_sink(&self, incarnation: StreamIncarnation, recv: RecvStream, pending: PendingSink) {
        let (control, receiver) = TaskControl::pair();
        {
            let mut state = self.inner.state.lock();
            if !state.sink_probes.contains_key(&incarnation) {
                // Termination raced the accepted stream's transfer out of
                // pending_sinks. Hand back quiescence, never revive its task.
                drop(state);
                drop(recv);
                let _ = pending.endpoint;
                pending.notifier.notify(StreamTransportEvent::Quiesced);
                return;
            }
            state
                .controls
                .entry(incarnation)
                .or_default()
                .push(control.clone());
        }
        let _ = self.commands.send(StreamCommand::Sink {
            incarnation,
            recv,
            pending,
            control,
            receiver,
        });
    }

    fn schedule_pending_timeout(&self, incarnation: StreamIncarnation, token: u64) {
        let _ = self
            .commands
            .send(StreamCommand::ExpirePending { incarnation, token });
    }

    fn progress_controls(&self, incarnation: StreamIncarnation) {
        if let Some(controls) = self.inner.state.lock().controls.get(&incarnation) {
            for control in controls {
                control.progress();
            }
        }
    }
    fn install_local_source(&self, mut request: StreamSourceRequest) -> Result<(), String> {
        let incarnation = request.incarnation;
        let pending = {
            let mut state = self.inner.state.lock();
            if state.retired.contains(&incarnation) {
                return Err("iroh stream incarnation is retired".to_owned());
            }
            state.local_incarnations.insert(incarnation);
            state.pending_inbound.remove(&incarnation);
            state.sink_probes.remove(&incarnation);
            state.pending_sinks.remove(&incarnation)
        };
        request.peer = self.inner.local.descriptor()?;
        if let Err(error) = self.inner.local.install_source(request) {
            self.inner
                .state
                .lock()
                .local_incarnations
                .remove(&incarnation);
            return Err(error);
        }
        if let Some(pending) = pending
            && let Err(error) = self.inner.local.install_sink(StreamSinkRequest {
                incarnation,
                endpoint: pending.endpoint,
                notifier: pending.notifier,
            })
        {
            self.inner.local.terminate(incarnation);
            self.inner
                .state
                .lock()
                .local_incarnations
                .remove(&incarnation);
            return Err(error);
        }
        Ok(())
    }
}

impl StreamTransport for IrohStreamTransport {
    fn descriptor(&self) -> Result<StreamPeerDescriptor, String> {
        serde_json::to_vec(&self.inner.endpoint.addr())
            .map(StreamPeerDescriptor)
            .map_err(|error| format!("encode iroh stream endpoint: {error}"))
    }

    fn install_source(&self, request: StreamSourceRequest) -> Result<(), String> {
        let peer: EndpointAddr = serde_json::from_slice(&request.peer.0)
            .map_err(|error| format!("decode iroh stream endpoint: {error}"))?;
        if peer.id == self.inner.endpoint.id() {
            return self.install_local_source(request);
        }
        let (control, receiver) = TaskControl::pair();
        let probe = request.endpoint.probe();
        {
            let mut state = self.inner.state.lock();
            if state.retired.contains(&request.incarnation) {
                return Err("iroh stream incarnation is retired".to_owned());
            }
            if state.source_probes.contains_key(&request.incarnation) {
                return Err("iroh stream source is already installed".to_owned());
            }
            state
                .controls
                .entry(request.incarnation)
                .or_default()
                .push(control.clone());
            state.source_probes.insert(request.incarnation, probe);
        }
        let _ = self.commands.send(StreamCommand::Source {
            request,
            peer,
            control,
            receiver,
        });
        Ok(())
    }

    fn install_sink(&self, request: StreamSinkRequest) -> Result<(), String> {
        let incarnation = request.incarnation;
        if self
            .inner
            .state
            .lock()
            .local_incarnations
            .contains(&incarnation)
        {
            return self.inner.local.install_sink(request);
        }
        let probe = request.endpoint.probe();
        let mut pending = Some(PendingSink {
            endpoint: request.endpoint,
            notifier: request.notifier,
        });
        let inbound = {
            let mut state = self.inner.state.lock();
            if state.retired.contains(&incarnation) {
                return Err("iroh stream incarnation is retired".to_owned());
            }
            if state.sink_probes.contains_key(&incarnation) {
                return Err("iroh stream sink is already installed".to_owned());
            }
            state.sink_probes.insert(incarnation, probe);
            if let Some(inbound) = state.pending_inbound.remove(&incarnation) {
                Some(inbound.stream)
            } else {
                state
                    .pending_sinks
                    .insert(incarnation, pending.take().expect("pending sink available"));
                None
            }
        };
        if let Some(inbound) = inbound {
            self.start_sink(
                incarnation,
                inbound,
                pending.expect("inbound stream retains pending sink"),
            );
        }
        Ok(())
    }

    fn source_progress(&self, incarnation: StreamIncarnation) {
        if self
            .inner
            .state
            .lock()
            .local_incarnations
            .contains(&incarnation)
        {
            self.inner.local.source_progress(incarnation);
            return;
        }
        self.progress_controls(incarnation);
    }

    fn sink_progress(&self, incarnation: StreamIncarnation) {
        if self
            .inner
            .state
            .lock()
            .local_incarnations
            .contains(&incarnation)
        {
            self.inner.local.sink_progress(incarnation);
            return;
        }
        self.progress_controls(incarnation);
    }

    fn source_has_capacity(&self, incarnation: StreamIncarnation) -> bool {
        if self
            .inner
            .state
            .lock()
            .local_incarnations
            .contains(&incarnation)
        {
            return self.inner.local.source_has_capacity(incarnation);
        }
        self.inner
            .state
            .lock()
            .source_probes
            .get(&incarnation)
            .is_some_and(RingProbe::has_capacity)
    }

    fn sink_has_data(&self, incarnation: StreamIncarnation) -> bool {
        if self
            .inner
            .state
            .lock()
            .local_incarnations
            .contains(&incarnation)
        {
            return self.inner.local.sink_has_data(incarnation);
        }
        self.inner
            .state
            .lock()
            .sink_probes
            .get(&incarnation)
            .is_some_and(RingProbe::has_data)
    }

    fn terminate(&self, incarnation: StreamIncarnation) {
        let (local, pending, _inbound, controls) = {
            let mut state = self.inner.state.lock();
            state.retired.insert(incarnation);
            let local = state.local_incarnations.remove(&incarnation);
            let pending = state.pending_sinks.remove(&incarnation);
            let inbound = state.pending_inbound.remove(&incarnation);
            let controls = state.controls.remove(&incarnation).unwrap_or_default();
            state.source_probes.remove(&incarnation);
            state.sink_probes.remove(&incarnation);
            (local, pending, inbound, controls)
        };
        if local {
            self.inner.local.terminate(incarnation);
            return;
        }
        if let Some(pending) = pending {
            let _ = pending.endpoint;
            pending.notifier.notify(StreamTransportEvent::Quiesced);
        }
        for control in controls {
            control.cancel();
        }
    }
}

async fn run_source(
    incarnation: StreamIncarnation,
    endpoint: IrohEndpoint,
    peer: EndpointAddr,
    mut source: RingEndpoint,
    notifier: Arc<dyn StreamTransportNotifier>,
    control: TaskControl,
    mut receiver: mpsc::Receiver<()>,
) {
    let operation = async {
        let connection = endpoint
            .connect(peer, STREAM_ALPN)
            .await
            .map_err(|error| format!("connect stream incarnation: {error}"))?;
        let mut send = crate::edge_transport::ResetOnDrop(
            connection
                .open_uni()
                .await
                .map_err(|error| format!("open stream incarnation: {error}"))?,
        );
        send.write_all(&encode_incarnation(incarnation))
            .await
            .map_err(|error| format!("write stream preamble: {error}"))?;
        send.flush()
            .await
            .map_err(|error| format!("flush stream preamble: {error}"))?;
        notifier.notify(StreamTransportEvent::Ready);

        loop {
            if control.cancelled.load(Ordering::Acquire) {
                return Ok(());
            }
            let mut moved = false;
            while let Some(meta) = source
                .next_record_meta()
                .map_err(|error| format!("inspect source ring: {error:?}"))?
            {
                let view = source
                    .peek_record()
                    .map_err(|error| format!("pin source ring: {error:?}"))?
                    .ok_or_else(|| "source record disappeared after inspection".to_owned())?;
                write_record(&mut send, meta.kind, view.spans())
                    .await
                    .map_err(|error| format!("write {:?} stream record: {error}", meta.kind))?;
                view.release()
                    .map_err(|error| format!("release source ring: {error:?}"))?;
                notifier.notify(StreamTransportEvent::CapacityAvailable);
                moved = true;
                if matches!(meta.kind, RecordKind::Eof | RecordKind::Fault) {
                    send.finish()
                        .map_err(|error| format!("finish stream incarnation: {error}"))?;
                    match send
                        .stopped()
                        .await
                        .map_err(|error| format!("await stream finish: {error}"))?
                    {
                        Some(code) => {
                            return Err(format!("peer stopped stream incarnation: {code}"));
                        }
                        None => return Ok(()),
                    }
                }
            }
            if !moved && !control.wait(&mut receiver).await {
                return Ok(());
            }
        }
    };
    let result = tokio::select! {
        biased;
        _ = control.cancelled() => Ok(()),
        result = operation => result,
    };
    // Quiesced transfers ownership of the ring back to the arena allocator.
    let _ = source;
    if let Err(reason) = result {
        notifier.notify(StreamTransportEvent::Fault(reason));
    }
    notifier.notify(StreamTransportEvent::Quiesced);
}

async fn write_record(
    send: &mut SendStream,
    kind: RecordKind,
    spans: (&[u8], &[u8]),
) -> Result<(), String> {
    let len = spans.0.len() + spans.1.len();
    let len = u32::try_from(len).map_err(|_| "stream record exceeds u32 framing".to_owned())?;
    let mut header = [0_u8; RECORD_HEADER_LEN];
    header[0] = kind.to_byte();
    header[1..].copy_from_slice(&len.to_le_bytes());
    send.write_all(&header)
        .await
        .map_err(|error| error.to_string())?;
    if !spans.0.is_empty() {
        send.write_all(spans.0)
            .await
            .map_err(|error| error.to_string())?;
    }
    if !spans.1.is_empty() {
        send.write_all(spans.1)
            .await
            .map_err(|error| error.to_string())?;
    }
    send.flush().await.map_err(|error| error.to_string())
}

async fn run_sink(
    _incarnation: StreamIncarnation,
    mut recv: RecvStream,
    mut sink: RingEndpoint,
    notifier: Arc<dyn StreamTransportNotifier>,
    control: TaskControl,
    mut receiver: mpsc::Receiver<()>,
) {
    notifier.notify(StreamTransportEvent::Ready);
    let operation = async {
        loop {
            if control.cancelled.load(Ordering::Acquire) {
                return Ok(());
            }
            let mut header = [0_u8; RECORD_HEADER_LEN];
            recv.read_exact(&mut header)
                .await
                .map_err(|error| format!("read stream record header: {error}"))?;
            let kind = RecordKind::from_byte(header[0])
                .ok_or_else(|| format!("invalid stream record kind {}", header[0]))?;
            let len = u64::from(u32::from_le_bytes(header[1..].try_into().unwrap()));
            let mut reservation = loop {
                match sink.reserve_record(kind, len) {
                    Ok(reservation) => break reservation,
                    Err(FlowError::InsufficientSpace { .. }) => {
                        if !control.wait(&mut receiver).await {
                            return Ok(());
                        }
                    }
                    Err(error) => return Err(format!("reserve sink ring: {error:?}")),
                }
            };
            let (first, second) = reservation.spans_mut();
            if !first.is_empty() {
                recv.read_exact(first)
                    .await
                    .map_err(|error| format!("read first stream span: {error}"))?;
            }
            if !second.is_empty() {
                recv.read_exact(second)
                    .await
                    .map_err(|error| format!("read second stream span: {error}"))?;
            }
            reservation
                .commit()
                .map_err(|error| format!("commit sink ring: {error:?}"))?;
            notifier.notify(StreamTransportEvent::DataAvailable);
            if matches!(kind, RecordKind::Eof | RecordKind::Fault) {
                let mut trailing = [0_u8; 1];
                match recv
                    .read(&mut trailing)
                    .await
                    .map_err(|error| format!("read stream finish: {error}"))?
                {
                    None | Some(0) => return Ok(()),
                    Some(_) => return Err("bytes followed terminal stream record".to_owned()),
                }
            }
        }
    };
    let result = tokio::select! {
        biased;
        _ = control.cancelled() => Ok(()),
        result = operation => result,
    };
    drop(recv);
    let _ = sink;
    if let Err(reason) = result {
        notifier.notify(StreamTransportEvent::Fault(reason));
    }
    notifier.notify(StreamTransportEvent::Quiesced);
}

fn encode_incarnation(incarnation: StreamIncarnation) -> [u8; PREAMBLE_LEN] {
    let mut encoded = [0_u8; PREAMBLE_LEN];
    encoded[..8].copy_from_slice(&incarnation.authority_epoch.to_le_bytes());
    encoded[8..].copy_from_slice(&incarnation.revision.to_le_bytes());
    encoded
}

fn decode_incarnation(encoded: [u8; PREAMBLE_LEN]) -> StreamIncarnation {
    StreamIncarnation {
        authority_epoch: u64::from_le_bytes(encoded[..8].try_into().unwrap()),
        revision: u64::from_le_bytes(encoded[8..].try_into().unwrap()),
    }
}
