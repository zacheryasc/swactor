//! Remote telemetry subscriptions owned by the dashboard integration.

use crate::{DashboardHandle, FrameEvent, StreamEvent};
use iroh::EndpointAddr;
use iroh_driver::telemetry_transport::{PullCollectorConfig, spawn_pull_collector_with_sink};
use iroh_driver::{PullCollectorHandle, TelemetryQuicHeader};
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use swactor_engine::{EngineHandle, TaskSpawner};
use telemetry::endpoint::SubscriptionRecvError;
use telemetry::frame::{FrameDelivery, TelemetryEvent};
use telemetry::{
    ChannelDescriptor, ChannelId, DeliveryFanout, Position, StreamDescriptor, StreamId,
    StreamOrigin, SubscriptionRequest, TelemetryEndpoint, TelemetrySnapshot, TelemetrySubscription,
};
use tokio::sync::mpsc;

const BATCH: usize = 64;
// Only needed while catalog metadata is missing. One bad channel must not
// consume unlimited memory or stall all the other producers.
const MAX_WAITING_PER_STREAM: usize = 256;

enum Command {
    Subscribe(EndpointAddr, u64, u64),
    Unsubscribe(u64, u64),
    ObserveLocal(TelemetrySubscription),
}

/// Dropping the integration stops every remote subscription and its publishing task.
pub struct RemoteTelemetry {
    commands: mpsc::UnboundedSender<Command>,
}

impl RemoteTelemetry {
    pub fn new(
        tasks: &TaskSpawner,
        engine: &EngineHandle,
        endpoint: iroh::Endpoint,
        dashboard: DashboardHandle,
    ) -> Self {
        let (commands, requests) = mpsc::unbounded_channel();
        let fanout = Arc::new(DeliveryFanout::new(16_384));
        let subscription = fanout.subscribe_all(
            "dashboard",
            TelemetrySnapshot {
                streams: Vec::new(),
                channels: Vec::new(),
            },
        );
        let (headers_tx, headers_rx) = mpsc::unbounded_channel();
        let subscription_tasks = tasks.clone();
        let engine = engine.clone();
        tasks.spawn(publish_subscriptions(
            dashboard,
            subscription,
            requests,
            headers_rx,
            move |peer, run: u64, node: u64| {
                let mut flow_id = [0; 16];
                flow_id[..8].copy_from_slice(&run.to_le_bytes());
                flow_id[8..].copy_from_slice(&node.to_le_bytes());
                let headers = headers_tx.clone();
                spawn_pull_collector_with_sink(
                    &subscription_tasks,
                    &engine,
                    PullCollectorConfig {
                        endpoint: endpoint.clone(),
                        peer,
                        flow_id,
                        token: Vec::new(),
                        request: SubscriptionRequest::all(),
                        fanout: Arc::clone(&fanout),
                    },
                    move |header| headers.send(header).is_ok(),
                )
            },
        ));
        Self { commands }
    }

    pub fn observe_local(&self, endpoint: &TelemetryEndpoint) {
        let subscription =
            endpoint.subscribe_retained("dashboard-local", SubscriptionRequest::all());
        let _ = self.commands.send(Command::ObserveLocal(subscription));
    }

    pub fn subscribe(&self, peer: EndpointAddr, run_id: u64, node_id: u64) {
        let _ = self
            .commands
            .send(Command::Subscribe(peer, run_id, node_id));
    }

    pub fn unsubscribe(&self, run_id: u64, node_id: u64) {
        let _ = self.commands.send(Command::Unsubscribe(run_id, node_id));
    }
}

async fn publish_subscriptions(
    dashboard: DashboardHandle,
    remote: TelemetrySubscription,
    mut requests: mpsc::UnboundedReceiver<Command>,
    mut headers: mpsc::UnboundedReceiver<TelemetryQuicHeader>,
    connect: impl Fn(EndpointAddr, u64, u64) -> PullCollectorHandle,
) {
    let mut collectors = BTreeMap::<_, (EndpointAddr, PullCollectorHandle)>::new();
    let mut catalog = Catalog::default();
    let mut sources = vec![(remote, 0)];
    let mut next = 0;
    let mut batch = Vec::with_capacity(BATCH);
    let mut work = 0;
    loop {
        // Retained replay and already-queued events don't consume executor I/O
        // budget. Return control even under a continuously ready producer.
        if work >= BATCH {
            tokio::task::yield_now().await;
            work = 0;
        }
        tokio::select! {
            command = requests.recv() => match command {
                None => return,
                Some(Command::Unsubscribe(run, node)) => { collectors.remove(&(run, node)); }
                Some(Command::ObserveLocal(subscription)) => {
                    let snapshot = subscription.snapshot();
                    catalog.metadata(snapshot.streams.iter().cloned(), snapshot.channels.iter().cloned(), &dashboard);
                    sources.push((subscription, 0));
                }
                Some(Command::Subscribe(peer, run, node)) => {
                    let key = (run, node);
                    if !collectors.get(&key).is_some_and(|(old, handle)| old == &peer && !handle.is_finished()) {
                        collectors.remove(&key);
                        let handle = connect(peer.clone(), run, node);
                        collectors.insert(key, (peer, handle));
                    }
                }
            },
            Some(header) = headers.recv() => catalog.header(header, &dashboard),
            (index, result) = poll_fn(|cx| {
                // Register the same task on every empty subscription, rotating
                // the first candidate after each batch so hot sources share it.
                for offset in 0..sources.len() {
                    let index = (next + offset) % sources.len();
                    let (sub, acknowledged) = &sources[index];
                    if let Poll::Ready(result) = sub.poll_recv_after(cx, *acknowledged) {
                        return Poll::Ready((index, result));
                    }
                }
                Poll::Pending
            }) => {
                next = index + 1;
                let (sub, acknowledged) = &mut sources[index];
                match result {
                    Err(SubscriptionRecvError::Disconnected) => {
                        sources.swap_remove(index);
                        continue;
                    }
                    Err(SubscriptionRecvError::Dropped(total)) => {
                        eprintln!("dashboard: {} dropped {} events ({total} total)", sub.name(), total - *acknowledged);
                        *acknowledged = total;
                        // Local overflow can lose the declaration itself, not just a
                        // frame. Remote collectors reconnect and send a fresh header.
                        if let Some(snapshot) = sub.current_snapshot() {
                            catalog.metadata(snapshot.streams, snapshot.channels, &dashboard);
                        }
                    }
                    Ok(event) => batch.push(event),
                }
                while batch.len() < BATCH {
                    let Ok(event) = sub.try_recv() else { break };
                    batch.push(event);
                }
                // A collector sends its header before it publishes events. If
                // both inputs woke this select, install those headers first.
                // Snapshot the header count so later arrivals can't starve commands.
                for _ in 0..headers.len() {
                    if let Ok(header) = headers.try_recv() {
                        catalog.header(header, &dashboard);
                    }
                }
                work += batch.len();
                for event in batch.drain(..) {
                    catalog.event(event, &dashboard);
                }
            }
        }
        work += 1;
    }
}

#[derive(Default)]
struct Catalog(BTreeMap<StreamId, StreamState>);

impl Catalog {
    fn header(&mut self, header: TelemetryQuicHeader, dashboard: &DashboardHandle) {
        self.metadata([header.stream], header.channels, dashboard);
    }

    fn metadata(
        &mut self,
        streams: impl IntoIterator<Item = StreamDescriptor>,
        channels: impl IntoIterator<Item = ChannelDescriptor>,
        dashboard: &DashboardHandle,
    ) {
        for stream in streams {
            self.declare_stream(stream, dashboard);
        }
        // Install the whole header/snapshot before retrying blocked streams.
        let mut retry = Vec::new();
        for channel in channels {
            let state = self.0.entry(channel.stream.clone()).or_default();
            if state
                .waiting
                .first_key_value()
                .is_some_and(|(_, f)| f.channel.channel == channel.id)
            {
                retry.push(channel.stream.clone());
            }
            state.channels.insert(channel.id, channel);
        }
        for stream in retry {
            self.0.get_mut(&stream).unwrap().flush(dashboard);
        }
    }

    fn declare_stream(&mut self, descriptor: StreamDescriptor, dashboard: &DashboardHandle) {
        let state = self.0.entry(descriptor.stream.clone()).or_default();
        state.descriptor = Some(descriptor);
        state.flush(dashboard);
    }

    fn declare_channel(&mut self, channel: ChannelDescriptor, dashboard: &DashboardHandle) {
        let state = self.0.entry(channel.stream.clone()).or_default();
        state.channels.insert(channel.id, channel);
        state.flush(dashboard);
    }

    fn event(&mut self, event: TelemetryEvent, dashboard: &DashboardHandle) {
        match event {
            TelemetryEvent::StreamDeclared(stream) => self.declare_stream(stream, dashboard),
            TelemetryEvent::ChannelDeclared(channel) => self.declare_channel(channel, dashboard),
            TelemetryEvent::StreamEnded(stream) => {
                if let Some(state) = self.0.get_mut(&stream) {
                    // Keep the watermark across reconnect/replay.
                    if !state.waiting.is_empty() {
                        eprintln!(
                            "dashboard: {stream} ended with {} unresolved frames",
                            state.waiting.len()
                        );
                    }
                    *state = StreamState {
                        position: state.position,
                        ..Default::default()
                    };
                }
            }
            TelemetryEvent::Frame(frame) => {
                self.0
                    .entry(frame.channel.stream.clone())
                    .or_default()
                    .frame(frame, dashboard);
            }
        }
    }
}

#[derive(Default)]
struct StreamState {
    descriptor: Option<StreamDescriptor>,
    channels: BTreeMap<ChannelId, ChannelDescriptor>,
    position: Option<Position>,
    waiting: BTreeMap<Position, FrameDelivery>,
}

impl StreamState {
    fn frame(&mut self, frame: FrameDelivery, dashboard: &DashboardHandle) {
        if self.position.is_some_and(|p| frame.position <= p) {
            return;
        }
        let before_waiting = self
            .waiting
            .first_key_value()
            .is_none_or(|(p, _)| frame.position < *p);
        if before_waiting && self.channels.contains_key(&frame.channel.channel) {
            self.publish(frame, dashboard);
            return;
        }
        self.waiting.entry(frame.position).or_insert(frame);
        if self.waiting.len() > MAX_WAITING_PER_STREAM {
            let (_, lost) = self.waiting.pop_first().expect("overfull waiting queue");
            eprintln!(
                "dashboard: {} dropped unresolved position {}",
                lost.channel.stream, lost.position
            );
            self.flush(dashboard);
        }
    }

    fn flush(&mut self, dashboard: &DashboardHandle) {
        while let Some(entry) = self.waiting.first_entry() {
            if !self.channels.contains_key(&entry.get().channel.channel) {
                break;
            }
            let (_, frame) = entry.remove_entry();
            self.publish(frame, dashboard);
        }
    }

    fn publish(&mut self, frame: FrameDelivery, dashboard: &DashboardHandle) {
        let channel = &self.channels[&frame.channel.channel];
        let descriptor = self.descriptor.as_ref();
        let origin = descriptor.map(|descriptor| {
            match descriptor.origin {
                StreamOrigin::Orchestrator => "orchestrator",
                StreamOrigin::Bootstrap => "bootstrap",
                StreamOrigin::RemoteNode => "remote-node",
            }
            .to_owned()
        });
        dashboard.publish(FrameEvent {
            stream: StreamEvent {
                node: frame.channel.stream.node.to_string(),
                life: frame.channel.stream.life.0,
                origin,
                label: descriptor.and_then(|d| d.label.clone()),
            },
            channel: channel.name.clone(),
            position: frame.position.0,
            payload: frame.payload,
            content: channel.content.clone(),
        });
        self.position = Some(frame.position);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Wake, Waker};
    use telemetry::{ChannelContent, ChannelRef, Lifetime};
    use tokio::sync::broadcast;

    #[derive(Default)]
    struct Ready(AtomicBool);

    impl Wake for Ready {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    // Poll the real publishing task only when one of its inputs wakes it.
    // No runtime, timer, socket, sleep, or periodic test-side drain.
    struct Observer {
        task: Pin<Box<dyn Future<Output = ()>>>,
        ready: Arc<Ready>,
        fanout: DeliveryFanout,
        remote: Option<RemoteTelemetry>,
        headers: mpsc::UnboundedSender<TelemetryQuicHeader>,
        frames: broadcast::Receiver<Arc<FrameEvent>>,
    }

    impl Observer {
        fn new() -> Self {
            let dashboard = DashboardHandle::new(Default::default());
            let frames = dashboard.frames.subscribe();
            let fanout = DeliveryFanout::new(128);
            let sub = fanout.subscribe_all(
                "remote",
                TelemetrySnapshot {
                    streams: vec![],
                    channels: vec![],
                },
            );
            let (commands, requests) = mpsc::unbounded_channel();
            let (headers, rx) = mpsc::unbounded_channel();
            let task = Box::pin(publish_subscriptions(
                dashboard,
                sub,
                requests,
                rx,
                |_, _, _| unreachable!("no network subscriptions in this test"),
            ));
            let mut this = Self {
                task,
                ready: Arc::default(),
                fanout,
                remote: Some(RemoteTelemetry { commands }),
                headers,
                frames,
            };
            assert!(this.poll().is_pending());
            assert!(!this.ready.0.load(Ordering::Relaxed));
            this
        }

        fn poll(&mut self) -> Poll<()> {
            let waker = Waker::from(self.ready.clone());
            self.task.as_mut().poll(&mut Context::from_waker(&waker))
        }

        fn deliver(&mut self) {
            assert!(
                self.ready.0.swap(false, Ordering::Relaxed),
                "input did not wake observer"
            );
            assert!(self.poll().is_pending());
            assert!(
                !self.ready.0.load(Ordering::Relaxed),
                "observer did not park"
            );
        }

        fn empty(&mut self) {
            assert!(matches!(
                self.frames.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            ));
        }
    }

    #[test]
    fn idle_sources_wake_for_replay_live_overflow_and_shutdown() {
        let mut observer = Observer::new();
        let first = TelemetryEndpoint::with_capacity(StreamId::new("first", Lifetime(1)), 16, 1)
            .with_retention(8, 1024);
        let second = TelemetryEndpoint::new(StreamId::new("second", Lifetime(2)));
        let a = first.register_channel("a", ChannelContent::TextStream);
        let b = second.register_channel("b", ChannelContent::TextStream);
        first.producer().submit_text(a, "retained");
        first.tick();
        let remote = observer.remote.as_ref().unwrap();
        remote.observe_local(&first);
        remote.observe_local(&second);
        observer.deliver();
        assert_eq!(observer.frames.try_recv().unwrap().payload, b"retained");

        second.producer().submit_text(b, "other live source");
        second.tick();
        observer.deliver();
        assert_eq!(observer.frames.try_recv().unwrap().stream.node, "second");

        first.producer().submit_text(a, "queued");
        first.tick();
        let late = first.register_channel("late", ChannelContent::TextStream);
        assert_eq!(first.subscriber_snapshots()[0].dropped, 1);
        observer.deliver();
        assert_eq!(observer.frames.try_recv().unwrap().payload, b"queued");
        first
            .producer()
            .submit_text(late, "after dropped declaration");
        first.tick();
        observer.deliver();
        assert_eq!(observer.frames.try_recv().unwrap().channel, "late");
        observer.empty();

        drop(second);
        observer.deliver(); // a disconnected source must not stay permanently ready
        drop(observer.remote.take());
        assert!(observer.ready.0.swap(false, Ordering::Relaxed));
        assert!(observer.poll().is_ready());
        assert_eq!(first.subscriber_count(), 0);
        assert_eq!(observer.fanout.subscriber_count(), 0);
    }

    #[test]
    fn late_headers_and_declarations_release_ordered_frames_without_a_tick() {
        let mut observer = Observer::new();
        let stream = StreamId::new("remote", Lifetime(3));
        let descriptor = StreamDescriptor {
            stream: stream.clone(),
            label: Some("worker".to_owned()),
            origin: StreamOrigin::RemoteNode,
        };
        let channel = |id| ChannelDescriptor {
            stream: stream.clone(),
            id: ChannelId(id),
            name: format!("channel{id}"),
            label: None,
            content: ChannelContent::TextStream,
        };
        let frame = |position, id| {
            TelemetryEvent::Frame(FrameDelivery {
                channel: ChannelRef {
                    stream: stream.clone(),
                    channel: ChannelId(id),
                },
                position: Position(position),
                payload: vec![],
            })
        };
        observer.fanout.publish_batch([frame(1, 1), frame(2, 2)]);
        observer.deliver();
        observer.empty();
        observer
            .headers
            .send(TelemetryQuicHeader::new(
                [0; 16],
                vec![],
                descriptor.clone(),
                vec![channel(2)],
            ))
            .unwrap();
        observer.deliver();
        observer.empty(); // position 2 cannot overtake 1
        observer
            .fanout
            .publish(TelemetryEvent::ChannelDeclared(channel(1)));
        observer.deliver();
        for position in [1, 2] {
            let frame = observer.frames.try_recv().unwrap();
            assert_eq!(frame.position, position);
            assert_eq!(frame.stream.label.as_deref(), Some("worker"));
            assert_eq!(frame.stream.origin.as_deref(), Some("remote-node"));
        }

        observer
            .fanout
            .publish(TelemetryEvent::StreamEnded(stream.clone()));
        observer.deliver();
        observer.fanout.publish_batch([frame(2, 2), frame(3, 2)]);
        observer.deliver();
        observer.empty();
        observer
            .headers
            .send(TelemetryQuicHeader::new(
                [0; 16],
                vec![],
                descriptor,
                vec![channel(2)],
            ))
            .unwrap();
        observer.deliver(); // header alone releases 3; replay of 2 is suppressed
        assert_eq!(observer.frames.try_recv().unwrap().position, 3);
        observer.empty();
    }
}
