//! Process-local telemetry endpoint.
//!
//! The endpoint is the stream owner: it allocates numeric channel ids, stores
//! stream/channel metadata, orders producer frames through the mux, and fans
//! catalog-aware events to subscribers.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use crossbeam_channel::{Receiver, RecvError, RecvTimeoutError, Sender, TryRecvError, unbounded};

use serde::{Deserialize, Serialize};
use swactor::process_observer::ProcessOutputObserver;
use swactor::stats::{ActorSnapshot, StatsHook, StatsSnapshotKind};

use crate::emit::ProcessChannelRouter;
use crate::frame::{
    ChannelContent, ChannelDescriptor, ChannelFilter, ChannelId, ChannelRef, FrameDelivery,
    Position, SourceFilter, StreamDescriptor, StreamId, StreamOrigin, SubscriptionRequest,
    TelemetryEvent,
};
use crate::mux::Mux;
use crate::record::{Record, encode_record};
use crate::transport::Delivery;

const DEFAULT_MUX_CAPACITY: usize = 4096;
const DEFAULT_SUBSCRIBER_CAPACITY: usize = 1024;
const DEFAULT_STATS_CHANNEL: &str = "runtime.actors";
const ACTOR_MAILBOX_WARNING: usize = 1_024;
const ACTOR_MAILBOX_RECOVERY: usize = 512;

/// Stable handle identifying a local telemetry subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubscriptionId(pub u64);

/// Drain statistics for one endpoint tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EndpointTick {
    /// Events drained from the endpoint mux.
    pub drained: usize,
    /// Event copies successfully enqueued to subscribers.
    pub delivered: usize,
    /// Event copies dropped because a subscriber queue was full or closed.
    pub dropped_for_subscribers: usize,
    /// Number of subscribers present when the batch was published.
    pub subscribers: usize,
}

/// Snapshot of one subscriber's local fanout state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriberSnapshot {
    pub id: SubscriptionId,
    pub name: String,
    pub dropped: u64,
}

/// Current catalog snapshot delivered at subscription time, filtered by request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TelemetrySnapshot {
    pub streams: Vec<StreamDescriptor>,
    pub channels: Vec<ChannelDescriptor>,
}

/// Channel registration failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChannelRegistrationError {
    ConflictingName { name: String },
}

/// Terminal outcome of an asynchronous subscription receive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriptionRecvError {
    Disconnected,
    Dropped(u64),
}

/// Bounded future-event subscription.
pub struct TelemetrySubscription {
    id: SubscriptionId,
    name: String,
    request: SubscriptionRequest,
    snapshot: TelemetrySnapshot,
    replay: Option<Replay>,
    catalog: Option<Arc<Mutex<ChannelCatalogState>>>,
    rx: Receiver<TelemetryEvent>,
    wake: Arc<Mutex<SubscriptionWake>>,
    fanout: Weak<Mutex<FanoutState>>,
}

impl TelemetrySubscription {
    pub fn id(&self) -> SubscriptionId {
        self.id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn request(&self) -> &SubscriptionRequest {
        &self.request
    }

    pub fn snapshot(&self) -> &TelemetrySnapshot {
        &self.snapshot
    }

    /// Read the current metadata from an endpoint-backed subscription, e.g. to
    /// recover channel declarations lost to overflow. A bare fanout has no catalog.
    pub fn current_snapshot(&self) -> Option<TelemetrySnapshot> {
        Some(
            self.catalog
                .as_ref()?
                .lock()
                .expect("telemetry catalog poisoned")
                .snapshot()
                .telemetry_snapshot(&self.request),
        )
    }

    pub fn dropped(&self) -> u64 {
        self.wake
            .lock()
            .expect("telemetry subscription wake poisoned")
            .dropped
    }

    fn pop_replay(&self) -> Option<TelemetryEvent> {
        let replay = self.replay.as_ref()?;
        let frame = {
            let mut frames = replay.frames.lock().expect("telemetry replay poisoned");
            let frame = frames.pop_front()?;
            // A long-lived collector no longer needs its snapshot allocation.
            if frames.is_empty() {
                *frames = VecDeque::new();
            }
            frame
        };
        Some(TelemetryEvent::Frame(FrameDelivery {
            channel: ChannelRef {
                stream: replay.stream.clone(),
                channel: frame.channel,
            },
            position: frame.position,
            payload: frame.payload.to_vec(),
        }))
    }

    pub fn try_recv(&self) -> Result<TelemetryEvent, TryRecvError> {
        self.pop_replay().map_or_else(|| self.rx.try_recv(), Ok)
    }

    pub fn recv(&self) -> Result<TelemetryEvent, RecvError> {
        self.pop_replay().map_or_else(|| self.rx.recv(), Ok)
    }

    /// Wait for a queued event, overflow, or publisher disconnection without polling.
    pub async fn recv_async(&self) -> Result<TelemetryEvent, SubscriptionRecvError> {
        std::future::poll_fn(|ctx| self.poll_recv_after(ctx, 0)).await
    }

    /// As `recv_async`, but keep receiving after a consumer acknowledges a reported
    /// cumulative drop count. Only one task may wait on a subscription at a time.
    pub fn poll_recv_after(
        &self,
        ctx: &mut Context<'_>,
        acknowledged_drops: u64,
    ) -> Poll<Result<TelemetryEvent, SubscriptionRecvError>> {
        let mut state = self
            .wake
            .lock()
            .expect("telemetry subscription wake poisoned");
        let result = if state.dropped > acknowledged_drops {
            Err(SubscriptionRecvError::Dropped(state.dropped))
        } else {
            match self.try_recv() {
                Ok(event) => Ok(event),
                Err(TryRecvError::Disconnected) => Err(SubscriptionRecvError::Disconnected),
                Err(TryRecvError::Empty) => {
                    if state
                        .waker
                        .as_ref()
                        .is_none_or(|w| !w.will_wake(ctx.waker()))
                    {
                        state.waker = Some(ctx.waker().clone());
                    }
                    return Poll::Pending;
                }
            }
        };
        state.waker = None;
        Poll::Ready(result)
    }

    pub fn recv_timeout(
        &self,
        timeout: std::time::Duration,
    ) -> Result<TelemetryEvent, RecvTimeoutError> {
        self.pop_replay()
            .map_or_else(|| self.rx.recv_timeout(timeout), Ok)
    }

    pub fn drain_available(&self) -> Vec<TelemetryEvent> {
        let mut out = Vec::with_capacity(self.rx.len());
        while let Ok(event) = self.try_recv() {
            out.push(event);
        }
        out
    }
}

impl Drop for TelemetrySubscription {
    fn drop(&mut self) {
        if let Some(fanout) = self.fanout.upgrade() {
            fanout
                .lock()
                .expect("telemetry fanout poisoned")
                .subscribers
                .remove(&self.id);
        }
    }
}

#[derive(Default)]
struct SubscriptionWake {
    waker: Option<Waker>,
    dropped: u64,
}

struct SubscriptionSender {
    tx: Option<Sender<TelemetryEvent>>,
    wake: Arc<Mutex<SubscriptionWake>>,
    capacity: usize,
}

impl Drop for SubscriptionSender {
    fn drop(&mut self) {
        // Close the underlying receiver before waking its async consumer.
        drop(self.tx.take());
        let waker = self
            .wake
            .lock()
            .expect("telemetry subscription wake poisoned")
            .waker
            .take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

struct SubscriberSlot {
    name: String,
    tx: Arc<SubscriptionSender>,
}

fn publish_to_target(
    target: &SubscriptionSender,
    events: impl IntoIterator<Item = TelemetryEvent>,
) -> (usize, usize) {
    let mut delivered = 0;
    let mut dropped = 0;
    let waker = {
        // Serialize producers, not receivers. Only this critical section can
        // increase the queue length; a concurrent receive can only free space.
        let mut state = target
            .wake
            .lock()
            .expect("telemetry subscription wake poisoned");
        let tx = target.tx.as_ref().expect("live subscription sender");
        for event in events {
            if tx.len() < target.capacity && tx.try_send(event).is_ok() {
                delivered += 1;
            } else {
                dropped += 1;
            }
        }
        state.dropped = state.dropped.saturating_add(dropped as u64);
        state.waker.take()
    };
    if let Some(waker) = waker {
        waker.wake();
    }
    (delivered, dropped)
}

struct FanoutState {
    next_id: u64,
    subscribers: BTreeMap<SubscriptionId, SubscriberSlot>,
}

/// Local fanout; future events are broadcast to every subscriber without request filtering.
pub struct DeliveryFanout {
    default_capacity: usize,
    state: Arc<Mutex<FanoutState>>,
}

impl DeliveryFanout {
    pub fn new(default_capacity: usize) -> Self {
        Self {
            default_capacity: default_capacity.max(1),
            state: Arc::new(Mutex::new(FanoutState {
                next_id: 1,
                subscribers: BTreeMap::new(),
            })),
        }
    }

    pub fn subscribe_all(
        &self,
        name: impl Into<String>,
        snapshot: TelemetrySnapshot,
    ) -> TelemetrySubscription {
        self.subscribe(name, SubscriptionRequest::all(), snapshot)
    }

    pub fn subscribe(
        &self,
        name: impl Into<String>,
        request: SubscriptionRequest,
        snapshot: TelemetrySnapshot,
    ) -> TelemetrySubscription {
        self.subscribe_with_capacity(name, request, snapshot, self.default_capacity)
    }

    pub fn subscribe_with_capacity(
        &self,
        name: impl Into<String>,
        request: SubscriptionRequest,
        snapshot: TelemetrySnapshot,
        capacity: usize,
    ) -> TelemetrySubscription {
        let name = name.into();
        // The segment queue obtains storage as needed. `publish_to_target`
        // enforces the exact same per-subscriber bound even for racing publishers.
        let (sender, rx) = unbounded();
        let wake = Arc::new(Mutex::new(SubscriptionWake::default()));
        let tx = Arc::new(SubscriptionSender {
            tx: Some(sender),
            wake: Arc::clone(&wake),
            capacity: capacity.max(1),
        });
        let mut state = self.state.lock().expect("telemetry fanout poisoned");
        let id = SubscriptionId(state.next_id);
        state.next_id = state.next_id.wrapping_add(1).max(1);
        state.subscribers.insert(
            id,
            SubscriberSlot {
                name: name.clone(),
                tx,
            },
        );
        TelemetrySubscription {
            id,
            name,
            request,
            snapshot,
            replay: None,
            catalog: None,
            rx,
            wake,
            fanout: Arc::downgrade(&self.state),
        }
    }

    pub fn subscriber_count(&self) -> usize {
        self.state
            .lock()
            .expect("telemetry fanout poisoned")
            .subscribers
            .len()
    }

    pub fn subscriber_snapshots(&self) -> Vec<SubscriberSnapshot> {
        self.state
            .lock()
            .expect("telemetry fanout poisoned")
            .subscribers
            .iter()
            .map(|(id, slot)| SubscriberSnapshot {
                id: *id,
                name: slot.name.clone(),
                dropped: slot
                    .tx
                    .wake
                    .lock()
                    .expect("telemetry subscription wake poisoned")
                    .dropped,
            })
            .collect()
    }

    pub fn publish(&self, event: TelemetryEvent) -> EndpointTick {
        self.publish_batch(std::iter::once(event))
    }

    pub fn publish_batch(&self, events: impl IntoIterator<Item = TelemetryEvent>) -> EndpointTick {
        let events: Vec<TelemetryEvent> = events.into_iter().collect();
        if events.is_empty() {
            return EndpointTick::default();
        }
        let drained = events.len();

        // Snapshot sender handles while holding the subscriber map lock, then
        // deliver outside the lock so large batches or slow subscribers do not
        // block subscribe/snapshot control-plane operations.
        let (mut targets, subscribers) = {
            let state = self.state.lock().expect("telemetry fanout poisoned");
            let subscribers = state.subscribers.len();
            let targets = state
                .subscribers
                .values()
                .map(|slot| Arc::clone(&slot.tx))
                .collect::<Vec<_>>();
            (targets, subscribers)
        };

        if targets.is_empty() {
            return EndpointTick {
                drained,
                subscribers: 0,
                ..EndpointTick::default()
            };
        }

        let mut delivered = 0;
        let mut dropped = 0;
        let last_target = targets.pop().expect("nonempty fanout targets");
        for target in &targets {
            let (target_delivered, target_dropped) =
                publish_to_target(target, events.iter().cloned());
            delivered += target_delivered;
            dropped += target_dropped;
        }
        let (target_delivered, target_dropped) = publish_to_target(&last_target, events);
        delivered += target_delivered;
        dropped += target_dropped;

        EndpointTick {
            drained,
            delivered,
            dropped_for_subscribers: dropped,
            subscribers,
        }
    }
}

#[derive(Clone, Debug)]
pub struct CatalogSnapshot {
    pub streams: BTreeMap<StreamId, StreamDescriptor>,
    pub channels: BTreeMap<ChannelRef, ChannelDescriptor>,
}

impl CatalogSnapshot {
    /// Apply a subscription request to the initial metadata snapshot only.
    pub fn telemetry_snapshot(&self, request: &SubscriptionRequest) -> TelemetrySnapshot {
        let channels: Vec<ChannelDescriptor> = self
            .channels
            .values()
            .filter(|descriptor| descriptor_matches_request(descriptor, request, self))
            .cloned()
            .collect();
        let mut streams = Vec::new();
        for descriptor in self.streams.values() {
            if !source_matches(&descriptor.stream, Some(descriptor), &request.sources) {
                continue;
            }
            if matches!(request.channels, ChannelFilter::All)
                || channels
                    .iter()
                    .any(|channel| channel.stream == descriptor.stream)
            {
                streams.push(descriptor.clone());
            }
        }
        TelemetrySnapshot { streams, channels }
    }

    pub fn descriptor_for(&self, channel: &ChannelRef) -> Option<&ChannelDescriptor> {
        self.channels.get(channel)
    }

    fn stream_descriptor(&self, stream: &StreamId) -> Option<&StreamDescriptor> {
        self.streams.get(stream)
    }
}

struct ChannelCatalogState {
    stream: StreamDescriptor,
    by_id: BTreeMap<ChannelId, ChannelDescriptor>,
    by_name: BTreeMap<String, ChannelId>,
    next_channel: u32,
}

impl ChannelCatalogState {
    fn new(stream: StreamDescriptor) -> Self {
        Self {
            stream,
            by_id: BTreeMap::new(),
            by_name: BTreeMap::new(),
            next_channel: 1,
        }
    }

    fn snapshot(&self) -> CatalogSnapshot {
        let mut streams = BTreeMap::new();
        streams.insert(self.stream.stream.clone(), self.stream.clone());
        let channels = self
            .by_id
            .iter()
            .map(|(id, desc)| {
                (
                    ChannelRef {
                        stream: self.stream.stream.clone(),
                        channel: *id,
                    },
                    desc.clone(),
                )
            })
            .collect();
        CatalogSnapshot { streams, channels }
    }

    fn try_register_channel(
        &mut self,
        name: String,
        content: ChannelContent,
    ) -> Result<Option<ChannelDescriptor>, ChannelRegistrationError> {
        if let Some(id) = self.by_name.get(&name).copied() {
            let existing = self
                .by_id
                .get(&id)
                .expect("channel name and id maps stay in sync");
            if existing.content == content {
                return Ok(None);
            }
            return Err(ChannelRegistrationError::ConflictingName { name });
        }
        let id = ChannelId(self.next_channel);
        self.next_channel = self.next_channel.wrapping_add(1).max(1);
        let descriptor = ChannelDescriptor {
            stream: self.stream.stream.clone(),
            id,
            name: name.clone(),
            label: None,
            content,
        };
        self.by_name.insert(name, id);
        self.by_id.insert(id, descriptor.clone());
        Ok(Some(descriptor))
    }

    fn id_for_name(&self, name: &str) -> Option<ChannelId> {
        self.by_name.get(name).copied()
    }
}

// A retained suffix belongs to one stream and contains only frames. Store
// the payload and its Arc header together rather than retaining an entire
// catalog-capable event and a second allocation for its Vec.
#[derive(Clone)]
struct RetainedFrame {
    channel: ChannelId,
    position: Position,
    payload: Arc<[u8]>,
}

struct Replay {
    stream: StreamId,
    frames: Mutex<VecDeque<RetainedFrame>>,
}

#[derive(Default)]
struct EndpointDelivery {
    frame_capacity: usize,
    byte_capacity: usize,
    retained_bytes: usize,
    retained: VecDeque<RetainedFrame>,
}

impl EndpointDelivery {
    fn retain(&mut self, events: &[TelemetryEvent]) {
        if self.frame_capacity == 0 || self.byte_capacity == 0 {
            return;
        }
        for event in events {
            let TelemetryEvent::Frame(frame) = event else {
                continue;
            };
            let bytes = frame.payload.len();
            while !self.retained.is_empty()
                && (self.retained.len() >= self.frame_capacity
                    || bytes > self.byte_capacity.saturating_sub(self.retained_bytes))
            {
                let evicted = self.retained.pop_front().expect("nonempty retained queue");
                self.retained_bytes -= evicted.payload.len();
            }
            // An oversize frame cannot fit. Keep its original missing position,
            // rather than renumbering or fabricating an event during replay.
            if bytes <= self.byte_capacity {
                self.retained_bytes += bytes;
                self.retained.push_back(RetainedFrame {
                    channel: frame.channel.channel,
                    position: frame.position,
                    payload: Arc::from(frame.payload.as_slice()),
                });
            }
        }
    }
}

/// Process-local telemetry endpoint.
pub struct TelemetryEndpoint {
    stream: StreamId,
    mux: Arc<Mux>,
    catalog: Arc<Mutex<ChannelCatalogState>>,
    fanout: Arc<DeliveryFanout>,
    delivery: Arc<Mutex<EndpointDelivery>>,
    drained: AtomicU64,
    bitbucketed: AtomicU64,
}

impl TelemetryEndpoint {
    pub fn new(stream: StreamId) -> Self {
        Self::with_capacity(stream, DEFAULT_MUX_CAPACITY, DEFAULT_SUBSCRIBER_CAPACITY)
    }

    pub fn with_capacity(
        stream: StreamId,
        mux_capacity: usize,
        subscriber_capacity: usize,
    ) -> Self {
        Self::with_descriptor(
            StreamDescriptor {
                stream,
                label: None,
                origin: StreamOrigin::RemoteNode,
            },
            mux_capacity,
            subscriber_capacity,
        )
    }

    pub fn with_descriptor(
        descriptor: StreamDescriptor,
        mux_capacity: usize,
        subscriber_capacity: usize,
    ) -> Self {
        let stream = descriptor.stream.clone();
        let mux = Arc::new(Mux::new(stream.clone(), mux_capacity.max(1)));
        Self {
            stream,
            mux,
            catalog: Arc::new(Mutex::new(ChannelCatalogState::new(descriptor))),
            fanout: Arc::new(DeliveryFanout::new(subscriber_capacity)),
            delivery: Arc::new(Mutex::new(EndpointDelivery::default())),
            drained: AtomicU64::new(0),
            bitbucketed: AtomicU64::new(0),
        }
    }

    /// Retain a bounded suffix for explicitly replaying subscriptions.
    ///
    /// Configure this before creating producers. Evicted frames and rejected
    /// mux submissions are not reconstructed; their original gaps remain visible.
    pub fn with_retention(self, frame_capacity: usize, byte_capacity: usize) -> Self {
        {
            let mut delivery = self.delivery.lock().expect("telemetry delivery poisoned");
            delivery.frame_capacity = frame_capacity;
            delivery.byte_capacity = byte_capacity;
        }
        self
    }

    pub fn stream_id(&self) -> &StreamId {
        &self.stream
    }

    pub fn mux(&self) -> &Arc<Mux> {
        &self.mux
    }

    pub fn catalog_snapshot(&self) -> CatalogSnapshot {
        self.catalog
            .lock()
            .expect("telemetry catalog poisoned")
            .snapshot()
    }

    pub fn producer(&self) -> TelemetryProducer {
        TelemetryProducer {
            mux: Arc::clone(&self.mux),
            catalog: Arc::clone(&self.catalog),
            fanout: Arc::clone(&self.fanout),
            delivery: Arc::clone(&self.delivery),
        }
    }

    pub fn try_register_channel(
        &self,
        name: impl Into<String>,
        content: ChannelContent,
    ) -> Result<ChannelId, ChannelRegistrationError> {
        register_channel(
            &self.catalog,
            &self.fanout,
            &self.delivery,
            name.into(),
            content,
        )
    }

    pub fn register_channel(&self, name: impl Into<String>, content: ChannelContent) -> ChannelId {
        self.try_register_channel(name, content.clone())
            .unwrap_or_else(|err| match err {
                ChannelRegistrationError::ConflictingName { name } => {
                    panic!("conflicting telemetry channel registration for {name}")
                }
            })
    }

    pub fn register_record<R: Record>(&self) -> ChannelId {
        self.register_channel(
            R::CHANNEL,
            ChannelContent::MessagePackRecord {
                schema: Some(R::CHANNEL.to_owned()),
            },
        )
    }

    pub fn subscribe(
        &self,
        name: impl Into<String>,
        request: SubscriptionRequest,
    ) -> TelemetrySubscription {
        let _delivery = self.delivery.lock().expect("telemetry delivery poisoned");
        let snapshot = self.catalog_snapshot().telemetry_snapshot(&request);
        let mut subscription = self.fanout.subscribe(name, request, snapshot);
        subscription.catalog = Some(Arc::clone(&self.catalog));
        subscription
    }

    pub fn subscribe_all(&self, name: impl Into<String>) -> TelemetrySubscription {
        self.subscribe(name, SubscriptionRequest::all())
    }

    /// Replay retained frames in position order, then receive live events.
    ///
    /// Replay has its own bounded snapshot, so it cannot fill the live queue
    /// before the subscription is returned. The delivery lock makes the
    /// retained/live boundary atomic with ticks and channel declarations.
    pub fn subscribe_retained(
        &self,
        name: impl Into<String>,
        request: SubscriptionRequest,
    ) -> TelemetrySubscription {
        let delivery = self.delivery.lock().expect("telemetry delivery poisoned");
        let snapshot = self.catalog_snapshot().telemetry_snapshot(&request);
        let mut subscription = self.fanout.subscribe(name, request, snapshot);
        subscription.catalog = Some(Arc::clone(&self.catalog));
        if !delivery.retained.is_empty() {
            subscription.replay = Some(Replay {
                stream: self.stream.clone(),
                frames: Mutex::new(delivery.retained.clone()),
            });
        }
        subscription
    }

    pub fn subscribe_all_with_capacity(
        &self,
        name: impl Into<String>,
        capacity: usize,
    ) -> TelemetrySubscription {
        let _delivery = self.delivery.lock().expect("telemetry delivery poisoned");
        let request = SubscriptionRequest::all();
        let snapshot = self.catalog_snapshot().telemetry_snapshot(&request);
        let mut subscription = self
            .fanout
            .subscribe_with_capacity(name, request, snapshot, capacity);
        subscription.catalog = Some(Arc::clone(&self.catalog));
        subscription
    }

    pub fn subscriber_count(&self) -> usize {
        self.fanout.subscriber_count()
    }

    pub fn subscriber_snapshots(&self) -> Vec<SubscriberSnapshot> {
        self.fanout.subscriber_snapshots()
    }

    /// Drain the mux, retain the configured suffix, and broadcast live events.
    pub fn tick(&self) -> EndpointTick {
        let mut delivery = self.delivery.lock().expect("telemetry delivery poisoned");
        let events = self.drain_events();
        if events.is_empty() {
            return EndpointTick::default();
        }
        delivery.retain(&events);
        let retained = delivery.retained.len().min(events.len());
        self.publish_events(events, retained)
    }

    fn drain_events(&self) -> Vec<TelemetryEvent> {
        self.mux
            .drain()
            .into_iter()
            .map(|frame| {
                TelemetryEvent::Frame(FrameDelivery {
                    channel: ChannelRef {
                        stream: self.stream.clone(),
                        channel: frame.channel,
                    },
                    position: frame.position,
                    payload: frame.payload,
                })
            })
            .collect()
    }

    fn publish_events(&self, events: Vec<TelemetryEvent>, retained: usize) -> EndpointTick {
        let drained = events.len();
        self.drained.fetch_add(drained as u64, Ordering::Relaxed);
        let tick = self.fanout.publish_batch(events);
        if tick.subscribers == 0 {
            self.bitbucketed
                .fetch_add((drained - retained) as u64, Ordering::Relaxed);
        }
        tick
    }

    pub fn assigned(&self) -> u64 {
        self.mux.assigned()
    }

    pub fn mux_dropped(&self) -> u64 {
        self.mux.dropped()
    }

    pub fn drained(&self) -> u64 {
        self.drained.load(Ordering::Relaxed)
    }

    pub fn bitbucketed(&self) -> u64 {
        self.bitbucketed.load(Ordering::Relaxed)
    }
}

/// Cloneable producer handle for code that emits telemetry.
#[derive(Clone)]
pub struct TelemetryProducer {
    mux: Arc<Mux>,
    catalog: Arc<Mutex<ChannelCatalogState>>,
    fanout: Arc<DeliveryFanout>,
    delivery: Arc<Mutex<EndpointDelivery>>,
}

impl TelemetryProducer {
    pub fn stream_id(&self) -> &StreamId {
        self.mux.stream_id()
    }

    pub fn try_register_channel(
        &self,
        name: impl Into<String>,
        content: ChannelContent,
    ) -> Result<ChannelId, ChannelRegistrationError> {
        register_channel(
            &self.catalog,
            &self.fanout,
            &self.delivery,
            name.into(),
            content,
        )
    }

    pub fn register_channel(&self, name: impl Into<String>, content: ChannelContent) -> ChannelId {
        self.try_register_channel(name, content.clone())
            .unwrap_or_else(|err| match err {
                ChannelRegistrationError::ConflictingName { name } => {
                    panic!("conflicting telemetry channel registration for {name}")
                }
            })
    }

    pub fn register_record<R: Record>(&self) -> ChannelId {
        self.register_channel(
            R::CHANNEL,
            ChannelContent::MessagePackRecord {
                schema: Some(R::CHANNEL.to_owned()),
            },
        )
    }

    pub fn channel_id_for_name(&self, name: &str) -> Option<ChannelId> {
        self.catalog
            .lock()
            .expect("telemetry catalog poisoned")
            .id_for_name(name)
    }

    pub fn submit_record<R: Record>(&self, channel: ChannelId, record: &R) -> bool {
        self.mux.submit(channel, record.encode())
    }

    pub fn submit_text(&self, channel: ChannelId, text: impl AsRef<[u8]>) -> bool {
        self.mux.submit(channel, text.as_ref().to_vec())
    }

    pub fn submit_bytes(&self, channel: ChannelId, bytes: Vec<u8>) -> bool {
        self.mux.submit(channel, bytes)
    }

    pub fn submit_text_owned(&self, channel: ChannelId, text: String) -> bool {
        self.mux.submit(channel, text.into_bytes())
    }

    pub fn process_observer_with<F>(&self, channel_for: F) -> Arc<dyn ProcessOutputObserver>
    where
        F: Fn(&str, bool) -> ChannelId + Send + Sync + 'static,
    {
        Arc::new(TelemetryProcessObserver {
            producer: self.clone(),
            channel_for: Arc::new(channel_for),
        })
    }

    pub fn stats_hook(&self) -> Arc<dyn StatsHook> {
        let channel = self.register_channel(
            DEFAULT_STATS_CHANNEL,
            ChannelContent::MessagePackRecord {
                schema: Some(DEFAULT_STATS_CHANNEL.to_owned()),
            },
        );
        self.stats_hook_on(channel)
    }

    pub fn stats_hook_on(&self, channel: ChannelId) -> Arc<dyn StatsHook> {
        Arc::new(TelemetryStatsHook {
            producer: self.clone(),
            channel,
            state: Mutex::new(TelemetryStatsState::default()),
        })
    }
}

fn register_channel(
    catalog: &Arc<Mutex<ChannelCatalogState>>,
    fanout: &Arc<DeliveryFanout>,
    delivery: &Arc<Mutex<EndpointDelivery>>,
    name: String,
    content: ChannelContent,
) -> Result<ChannelId, ChannelRegistrationError> {
    let _delivery = delivery.lock().expect("telemetry delivery poisoned");
    // New channel declarations publish a future event immediately; existing-name
    // reuse only returns the prior id.
    let (id, event) = {
        let mut catalog = catalog.lock().expect("telemetry catalog poisoned");
        match catalog.try_register_channel(name.clone(), content)? {
            Some(descriptor) => (
                descriptor.id,
                Some(TelemetryEvent::ChannelDeclared(descriptor)),
            ),
            None => {
                let id = catalog
                    .id_for_name(&name)
                    .expect("duplicate channel name remains registered");
                (id, None)
            }
        }
    };
    if let Some(event) = event {
        let _ = fanout.publish(event);
    }
    Ok(id)
}

/// Legacy/custom process-output observer adapter that submits stdout/stderr chunks as frames.
pub struct TelemetryProcessObserver {
    producer: TelemetryProducer,
    channel_for: Arc<ProcessChannelRouter>,
}

impl ProcessOutputObserver for TelemetryProcessObserver {
    fn on_output(&self, label: &str, is_stderr: bool, data: &[u8]) {
        self.producer
            .submit_bytes((self.channel_for)(label, is_stderr), data.to_vec());
    }
}

/// Runtime actor observer implementing the census/vital/activity protocol.
pub struct TelemetryStatsHook {
    producer: TelemetryProducer,
    channel: ChannelId,
    state: Mutex<TelemetryStatsState>,
}

#[derive(Default)]
struct TelemetryStatsState {
    sequence: u64,
    workers: BTreeMap<usize, WorkerTelemetryState>,
}

#[derive(Default)]
struct WorkerTelemetryState {
    actors: BTreeMap<String, RetainedActor>,
    last_activity: Option<Instant>,
}

#[derive(Clone)]
struct RetainedActor {
    mailbox_depth: usize,
    mailbox_max_depth: usize,
    last_msg_type: Option<&'static str>,
    actor_type: Option<&'static str>,
    message_type: Option<&'static str>,
    messages_processed: u64,
    poisoned: bool,
    under_pressure: bool,
    activity_baseline: u64,
    message_type_counts: Vec<(&'static str, u64)>,
}

impl RetainedActor {
    fn from_snapshot(snapshot: &ActorSnapshot, previous: Option<&Self>) -> Self {
        let under_pressure = match previous {
            Some(previous) if previous.under_pressure => {
                snapshot.mailbox_depth > ACTOR_MAILBOX_RECOVERY
            }
            _ => snapshot.mailbox_max_depth >= ACTOR_MAILBOX_WARNING,
        };
        Self {
            mailbox_depth: snapshot.mailbox_depth,
            mailbox_max_depth: snapshot.mailbox_max_depth,
            last_msg_type: snapshot.last_msg_type,
            actor_type: snapshot.actor_type,
            message_type: snapshot.message_type,
            messages_processed: snapshot.messages_processed,
            poisoned: snapshot.poisoned,
            under_pressure,
            activity_baseline: previous
                .map(|actor| actor.activity_baseline)
                .unwrap_or(snapshot.messages_processed),
            message_type_counts: snapshot.message_type_counts.clone(),
        }
    }

    fn full_record(&self, address: String) -> RuntimeActorSnapshotRecord {
        RuntimeActorSnapshotRecord {
            address,
            mailbox_depth: self.mailbox_depth,
            last_msg_type: self.last_msg_type,
            actor_type: self.actor_type,
            message_type: self.message_type,
            messages_processed: self.messages_processed,
            poisoned: self.poisoned,
            message_type_counts: self
                .message_type_counts
                .iter()
                .map(|(ty, count)| RuntimeMessageTypeCount { ty, count: *count })
                .collect(),
        }
    }
}

impl StatsHook for TelemetryStatsHook {
    fn on_snapshot(&self, worker_id: usize, snapshots: &[ActorSnapshot], kind: StatsSnapshotKind) {
        let now = Instant::now();
        let generation = self.producer.stream_id().life.0;
        let mut state = self.state.lock().expect("actor telemetry state poisoned");
        let mut payloads = Vec::new();

        {
            let worker = state.workers.entry(worker_id).or_default();
            let previous = std::mem::take(&mut worker.actors);
            let mut current = BTreeMap::new();
            let mut full_state_emitted = BTreeMap::new();

            for snapshot in snapshots {
                let address = snapshot.address.to_full_hex();
                let before = previous.get(&address);
                let actor = RetainedActor::from_snapshot(snapshot, before);
                match before {
                    None => {
                        payloads.push(json_record(
                            "vital",
                            worker_id,
                            serde_json::json!({
                                "event": "started",
                                "actor": actor.full_record(address.clone()),
                            }),
                        ));
                        full_state_emitted.insert(address.clone(), ());
                    }
                    Some(before) => {
                        if before.poisoned != actor.poisoned {
                            payloads.push(json_record(
                                "vital",
                                worker_id,
                                serde_json::json!({
                                    "event": if actor.poisoned { "poisoned" } else { "recovered" },
                                    "actor": actor.full_record(address.clone()),
                                }),
                            ));
                            full_state_emitted.insert(address.clone(), ());
                        }
                        if before.under_pressure != actor.under_pressure {
                            payloads.push(json_record(
                                "vital",
                                worker_id,
                                serde_json::json!({
                                    "event": if actor.under_pressure {
                                        "mailbox_pressure"
                                    } else {
                                        "mailbox_recovered"
                                    },
                                    "actor": actor.full_record(address.clone()),
                                    "warning_depth": ACTOR_MAILBOX_WARNING,
                                    "recovery_depth": ACTOR_MAILBOX_RECOVERY,
                                }),
                            ));
                            full_state_emitted.insert(address.clone(), ());
                        }
                    }
                }
                current.insert(address, actor);
            }

            for (address, actor) in &previous {
                if !current.contains_key(address) {
                    payloads.push(json_record(
                        "vital",
                        worker_id,
                        serde_json::json!({
                            "event": "stopped",
                            "actor": actor.full_record(address.clone()),
                        }),
                    ));
                }
            }

            if kind.census {
                payloads.push(json_record(
                    "census",
                    worker_id,
                    serde_json::json!({
                        "actors": current
                            .iter()
                            .map(|(address, actor)| actor.full_record(address.clone()))
                            .collect::<Vec<_>>(),
                    }),
                ));
            }

            if kind.activity && !kind.census {
                let interval_ms = worker
                    .last_activity
                    .map(|last| now.duration_since(last).as_millis().min(u64::MAX as u128) as u64)
                    .unwrap_or(0);
                let mut actors = Vec::new();
                for (address, actor) in &current {
                    if full_state_emitted.contains_key(address) {
                        continue;
                    }
                    let before = previous.get(address);
                    let delta = actor
                        .messages_processed
                        .saturating_sub(actor.activity_baseline);
                    let mailbox_changed =
                        before.is_none_or(|before| before.mailbox_depth != actor.mailbox_depth);
                    let max_depth = actor.mailbox_max_depth;
                    if delta > 0 || mailbox_changed || max_depth > actor.mailbox_depth {
                        actors.push(RuntimeActorActivityRecord {
                            address: address.clone(),
                            messages_processed_delta: delta,
                            mailbox_depth: actor.mailbox_depth,
                            mailbox_max_depth: max_depth,
                            last_msg_type: actor.last_msg_type,
                            poisoned: actor.poisoned.then_some(true),
                        });
                    }
                }
                if !actors.is_empty() {
                    payloads.push(json_record(
                        "activity",
                        worker_id,
                        serde_json::json!({
                            "interval_ms": interval_ms,
                            "actors": actors,
                        }),
                    ));
                }
            }
            if kind.activity {
                worker.last_activity = Some(now);
            }

            for (address, actor) in &mut current {
                if kind.census
                    || kind.activity
                    || full_state_emitted.contains_key(address)
                    || !previous.contains_key(address)
                {
                    actor.activity_baseline = actor.messages_processed;
                }
            }
            worker.actors = current;
        }

        for mut payload in payloads {
            state.sequence = state.sequence.wrapping_add(1);
            let object = payload
                .as_object_mut()
                .expect("actor telemetry record is an object");
            object.insert("generation".to_owned(), generation.into());
            object.insert("sequence".to_owned(), state.sequence.into());
            let bytes = encode_record(&payload).expect("actor telemetry record serializes");
            self.producer.submit_bytes(self.channel, bytes);
        }
    }
}

fn json_record(
    kind: &'static str,
    worker_id: usize,
    fields: serde_json::Value,
) -> serde_json::Value {
    let mut record = serde_json::json!({
        "protocol": "swactor.actor-telemetry.v1",
        "kind": kind,
        "worker_id": worker_id,
    });
    if let (Some(record), Some(fields)) = (record.as_object_mut(), fields.as_object()) {
        record.extend(fields.clone());
    }
    record
}

#[derive(Debug, Serialize)]
struct RuntimeActorSnapshotRecord {
    address: String,
    mailbox_depth: usize,
    last_msg_type: Option<&'static str>,
    actor_type: Option<&'static str>,
    message_type: Option<&'static str>,
    messages_processed: u64,
    poisoned: bool,
    message_type_counts: Vec<RuntimeMessageTypeCount>,
}

#[derive(Debug, Serialize)]
struct RuntimeActorActivityRecord {
    address: String,
    messages_processed_delta: u64,
    mailbox_depth: usize,
    mailbox_max_depth: usize,
    last_msg_type: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    poisoned: Option<bool>,
}

#[derive(Debug, Serialize)]
struct RuntimeMessageTypeCount {
    ty: &'static str,
    count: u64,
}

fn descriptor_matches_request(
    descriptor: &ChannelDescriptor,
    request: &SubscriptionRequest,
    catalog: &CatalogSnapshot,
) -> bool {
    let stream_descriptor = catalog.stream_descriptor(&descriptor.stream);
    source_matches(&descriptor.stream, stream_descriptor, &request.sources)
        && channel_matches(descriptor, &request.channels)
}

fn source_matches(
    stream: &StreamId,
    descriptor: Option<&StreamDescriptor>,
    filter: &SourceFilter,
) -> bool {
    match filter {
        SourceFilter::All => true,
        SourceFilter::Origin(origin) => descriptor
            .map(|descriptor| descriptor.origin == *origin)
            .unwrap_or(false),
        SourceFilter::Node(node) => &stream.node == node,
        SourceFilter::Stream(target) => stream == target,
    }
}

fn channel_matches(descriptor: &ChannelDescriptor, filter: &ChannelFilter) -> bool {
    match filter {
        ChannelFilter::All => true,
        ChannelFilter::Name(name) => descriptor.name == *name,
        ChannelFilter::Prefix(prefix) => descriptor.name.starts_with(prefix),
        ChannelFilter::Content(kind) => descriptor.content.kind() == *kind,
    }
}

/// Convert a live event back to the legacy transport delivery shape when a
/// stored-stream test or transitional adapter needs it.
pub fn frame_event_to_delivery(event: TelemetryEvent) -> Option<Delivery> {
    match event {
        TelemetryEvent::Frame(delivery) => Some(Delivery::new(
            delivery.channel.stream,
            crate::frame::Frame::new(
                delivery.channel.channel,
                delivery.position,
                delivery.payload,
            ),
        )),
        _ => None,
    }
}
