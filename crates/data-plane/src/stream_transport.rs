//! Replaceable bounded transport port for SPSC stream incarnations.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::{Mutex, MutexGuard};
use serde::{Deserialize, Serialize};

use crate::byte_ring::{Endpoint, FlowError};
use crate::namespace::StreamIncarnation;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamPeerDescriptor(pub Vec<u8>);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StreamTransportEvent {
    Ready,
    DataAvailable,
    CapacityAvailable,
    /// All endpoint access has stopped and transport-held endpoints are dropped.
    /// Fault reports the error; it does not replace this terminal observation.
    Quiesced,
    Fault(String),
}

pub trait StreamTransportNotifier: Send + Sync + 'static {
    fn notify(&self, event: StreamTransportEvent);
}

pub struct StreamSourceRequest {
    pub incarnation: StreamIncarnation,
    pub peer: StreamPeerDescriptor,
    pub endpoint: Endpoint,
    pub notifier: Arc<dyn StreamTransportNotifier>,
}

pub struct StreamSinkRequest {
    pub incarnation: StreamIncarnation,
    pub endpoint: Endpoint,
    pub notifier: Arc<dyn StreamTransportNotifier>,
}

/// Transport effect boundary. Namespace, terminal, reconnection, and lease
/// policy stay in the data-plane actors that invoke this port.
pub trait StreamTransport: Send + Sync + 'static {
    fn descriptor(&self) -> Result<StreamPeerDescriptor, String>;
    fn install_source(&self, request: StreamSourceRequest) -> Result<(), String>;
    fn install_sink(&self, request: StreamSinkRequest) -> Result<(), String>;
    fn source_progress(&self, incarnation: StreamIncarnation);
    fn sink_progress(&self, incarnation: StreamIncarnation);
    fn source_has_capacity(&self, _incarnation: StreamIncarnation) -> bool {
        false
    }
    fn sink_has_data(&self, _incarnation: StreamIncarnation) -> bool {
        false
    }
    fn terminate(&self, incarnation: StreamIncarnation);
}

#[derive(Default)]
struct LocalPort {
    // Quiescence drops the endpoint but keeps its notifier for final delivery.
    endpoint: Option<Endpoint>,
    notifier: Option<Arc<dyn StreamTransportNotifier>>,
}

// Ready can only precede progress, and fault/quiescence can only follow it.
// Counting identical progress pairs preserves every wake without growing a
// notification queue when a concurrent or reentrant callback is slow.
#[derive(Default, PartialEq)]
struct LocalEvents {
    ready: bool,
    progress: usize,
    fault: Option<String>,
    quiesced: bool,
}

#[derive(Default)]
struct LocalTransfer {
    source: LocalPort,
    sink: LocalPort,
    ready: bool,
    retired: bool,
    publishing: bool,
    pending: LocalEvents,
}

impl LocalTransfer {
    fn publish(mut state: MutexGuard<'_, Self>) {
        if state.publishing || state.pending == LocalEvents::default() {
            return;
        }
        state.publishing = true;
        let (source, sink) = (state.source.notifier.clone(), state.sink.notifier.clone());
        while state.pending != LocalEvents::default() {
            let events = std::mem::take(&mut state.pending);
            MutexGuard::unlocked(&mut state, || {
                if let (Some(source), Some(sink)) = (&source, &sink) {
                    if events.ready {
                        source.notify(StreamTransportEvent::Ready);
                        sink.notify(StreamTransportEvent::Ready);
                    }
                    for _ in 0..events.progress {
                        source.notify(StreamTransportEvent::CapacityAvailable);
                        sink.notify(StreamTransportEvent::DataAvailable);
                    }
                    if let Some(reason) = events.fault {
                        source.notify(StreamTransportEvent::Fault(reason.clone()));
                        sink.notify(StreamTransportEvent::Fault(reason));
                    }
                }
                if events.quiesced {
                    for notifier in [&source, &sink].into_iter().flatten() {
                        notifier.notify(StreamTransportEvent::Quiesced);
                    }
                }
            });
        }
        state.publishing = false;
    }
}

type TransferSlot = Arc<Mutex<LocalTransfer>>;

static NEXT_LOCAL_TRANSPORT: AtomicU64 = AtomicU64::new(1);

/// Direct in-process adapter. Host composition shares one instance between
/// sessions on a node. Payload bytes copy once from the source ring spans to
/// the destination ring spans; no payload-sized staging allocation exists.
pub struct LocalStreamTransport {
    id: u64,
    transfers: Mutex<BTreeMap<StreamIncarnation, TransferSlot>>,
}

impl Default for LocalStreamTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalStreamTransport {
    pub fn new() -> Self {
        Self {
            id: NEXT_LOCAL_TRANSPORT.fetch_add(1, Ordering::Relaxed),
            transfers: Mutex::new(BTreeMap::new()),
        }
    }

    fn lookup(&self, incarnation: StreamIncarnation) -> Option<TransferSlot> {
        self.transfers.lock().get(&incarnation).cloned()
    }

    fn install(
        &self,
        incarnation: StreamIncarnation,
        endpoint: Endpoint,
        notifier: Arc<dyn StreamTransportNotifier>,
        port: fn(&mut LocalTransfer) -> &mut LocalPort,
        duplicate: &'static str,
    ) -> Result<(), String> {
        loop {
            let slot = self
                .transfers
                .lock()
                .entry(incarnation)
                .or_default()
                .clone();
            // Never wait on a stream while holding the registry. If a
            // terminator won this race, retry against the new registration.
            let mut transfer = slot.lock();
            if transfer.retired {
                continue;
            }
            let port = port(&mut transfer);
            if port.endpoint.is_some() {
                return Err(duplicate.to_owned());
            }
            port.endpoint = Some(endpoint);
            port.notifier = Some(notifier);
            self.drive(incarnation, transfer);
            return Ok(());
        }
    }

    fn retire(&self, incarnation: StreamIncarnation, transfer: &mut LocalTransfer) {
        // Only a live slot, under its own lock, can remove itself. Stale
        // lookups cannot touch the endpoints or remove a replacement slot.
        transfer.source.endpoint = None;
        transfer.sink.endpoint = None;
        transfer.retired = true;
        transfer.pending.quiesced = true;
        self.transfers.lock().remove(&incarnation);
    }

    fn drive(&self, incarnation: StreamIncarnation, mut state: MutexGuard<'_, LocalTransfer>) {
        let mut fault = None;
        let mut terminal_moved = false;
        {
            let transfer = &mut *state;
            let (Some(source), Some(sink)) =
                (&mut transfer.source.endpoint, &mut transfer.sink.endpoint)
            else {
                return;
            };
            if !transfer.ready {
                transfer.ready = true;
                transfer.pending.ready = true;
            }

            let mut moved = false;
            loop {
                let meta = match source.next_record_meta() {
                    Ok(Some(meta)) => meta,
                    Ok(None) => break,
                    Err(error) => {
                        fault = Some(format_flow_error(error));
                        break;
                    }
                };
                let mut destination = match sink.reserve_record(meta.kind, meta.len) {
                    Ok(destination) => destination,
                    Err(FlowError::InsufficientSpace { .. }) => break,
                    Err(error) => {
                        fault = Some(format_flow_error(error));
                        break;
                    }
                };
                let source_view = match source.peek_record() {
                    Ok(Some(view)) => view,
                    Ok(None) => {
                        fault = Some("source record disappeared after inspection".to_owned());
                        break;
                    }
                    Err(error) => {
                        fault = Some(format_flow_error(error));
                        break;
                    }
                };
                let (source_first, source_second) = source_view.spans();
                let (destination_first, destination_second) = destination.spans_mut();
                copy_spans(
                    source_first,
                    source_second,
                    destination_first,
                    destination_second,
                );
                if let Err(error) = destination.commit() {
                    fault = Some(format_flow_error(error));
                    break;
                }
                if let Err(error) = source_view.release() {
                    fault = Some(format_flow_error(error));
                    break;
                }
                moved = true;
                if matches!(
                    meta.kind,
                    crate::byte_ring::RecordKind::Eof | crate::byte_ring::RecordKind::Fault
                ) {
                    terminal_moved = true;
                    break;
                }
            }

            if moved {
                transfer.pending.progress += 1;
            }
            if terminal_moved || fault.is_some() {
                transfer.pending.fault = fault;
                self.retire(incarnation, transfer);
            }
        }
        LocalTransfer::publish(state);
    }
}

impl StreamTransport for LocalStreamTransport {
    fn descriptor(&self) -> Result<StreamPeerDescriptor, String> {
        Ok(StreamPeerDescriptor(self.id.to_le_bytes().to_vec()))
    }

    fn install_source(&self, request: StreamSourceRequest) -> Result<(), String> {
        if request.peer.0.as_slice() != self.id.to_le_bytes() {
            return Err("local stream peer belongs to a different transport instance".to_owned());
        }
        self.install(
            request.incarnation,
            request.endpoint,
            request.notifier,
            |transfer| &mut transfer.source,
            "stream source is already installed",
        )
    }

    fn install_sink(&self, request: StreamSinkRequest) -> Result<(), String> {
        self.install(
            request.incarnation,
            request.endpoint,
            request.notifier,
            |transfer| &mut transfer.sink,
            "stream sink is already installed",
        )
    }

    fn source_progress(&self, incarnation: StreamIncarnation) {
        if let Some(slot) = self.lookup(incarnation) {
            self.drive(incarnation, slot.lock());
        }
    }

    fn sink_progress(&self, incarnation: StreamIncarnation) {
        self.source_progress(incarnation);
    }

    fn source_has_capacity(&self, incarnation: StreamIncarnation) -> bool {
        self.lookup(incarnation).is_some_and(|slot| {
            slot.lock()
                .source
                .endpoint
                .as_ref()
                .is_some_and(|source| source.probe().has_capacity())
        })
    }

    fn sink_has_data(&self, incarnation: StreamIncarnation) -> bool {
        self.lookup(incarnation).is_some_and(|slot| {
            slot.lock()
                .sink
                .endpoint
                .as_ref()
                .is_some_and(|sink| sink.probe().has_data())
        })
    }

    fn terminate(&self, incarnation: StreamIncarnation) {
        let Some(slot) = self.lookup(incarnation) else {
            return;
        };
        let mut transfer = slot.lock();
        if !transfer.retired {
            self.retire(incarnation, &mut transfer);
            LocalTransfer::publish(transfer);
        }
    }
}

fn copy_spans(
    source_first: &[u8],
    source_second: &[u8],
    destination_first: &mut [u8],
    destination_second: &mut [u8],
) {
    debug_assert_eq!(
        source_first.len() + source_second.len(),
        destination_first.len() + destination_second.len()
    );
    let sources = [source_first, source_second];
    let mut source_index = 0;
    let mut source_offset = 0;
    for destination in [destination_first, destination_second] {
        let mut destination_offset = 0;
        while destination_offset < destination.len() {
            while source_index < sources.len() && source_offset == sources[source_index].len() {
                source_index += 1;
                source_offset = 0;
            }
            let source = sources[source_index];
            let take = (destination.len() - destination_offset).min(source.len() - source_offset);
            destination[destination_offset..destination_offset + take]
                .copy_from_slice(&source[source_offset..source_offset + take]);
            destination_offset += take;
            source_offset += take;
        }
    }
}

fn format_flow_error(error: FlowError) -> String {
    format!("byte ring transport fault: {error:?}")
}
