use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use iroh::{Endpoint, EndpointAddr, RelayMode};
use iroh_driver::{
    PullCollectorConfig, TELEMETRY_ALPN, TelemetryQuicHeader, decode_event_records,
    encode_event_batch, read_next_uni_from_connection, spawn_pull_collector, spawn_pull_server,
    write_available_subscription,
};
use swactor::config::RuntimeConfig;
use swactor::runtime::RuntimeParts;
use swactor_engine::{Engine, TokioBackend, TokioConfig};
use telemetry::frame::{ChannelRef, FrameDelivery, StreamOrigin, TelemetryEvent};
use telemetry::{
    ChannelContent, ChannelId, DeliveryFanout, Lifetime, NodeId, Position, StreamDescriptor,
    StreamId, SubscriptionRequest, TelemetryEndpoint, TelemetrySnapshot, TelemetrySubscription,
};

/// Telemetry transport test scheduled through `TaskSpawner`, not an ambient
/// `#[tokio::test]` runtime (ENGINE_SPEC.md).
#[test]
fn iroh_telemetry_alpn_carries_catalog_and_numeric_frames() {
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let engine = Engine::new(
        parts,
        TokioBackend::new(TokioConfig::default()).expect("test backend"),
    )
    .expect("test engine");
    let tasks = engine.task_spawner();

    let (done_tx, done_rx) = std::sync::mpsc::channel::<Result<(), String>>();
    let nested_tasks = tasks.clone();
    tasks.spawn(async move {
        let source = test_endpoint().await;
        let collector = test_endpoint().await;
        let collector_addr = endpoint_addr(&collector);

        // Accept the incoming connection through an engine-hosted task + oneshot,
        // since TaskSpawner::spawn is fire-and-forget (no JoinHandle).
        let (accept_tx, accept_rx) = tokio::sync::oneshot::channel();
        {
            let collector = collector.clone();
            nested_tasks.spawn(async move {
                let conn = collector
                    .accept()
                    .await
                    .expect("incoming connection")
                    .await
                    .expect("accepted connection");
                let _ = accept_tx.send(conn);
            });
        }

        let stream = StreamId::new(NodeId::new("source-node"), Lifetime(1));
        let endpoint = TelemetryEndpoint::with_capacity(stream.clone(), 8, 8);
        let producer = endpoint.producer();
        let runtime_log = producer.register_channel("runtime.log", ChannelContent::TextStream);
        let subscription = endpoint.subscribe_all("iroh");

        producer.submit_text(runtime_log, "alpha");
        producer.submit_text(runtime_log, "beta");
        endpoint.tick();

        let conn = source
            .connect(collector_addr, TELEMETRY_ALPN)
            .await
            .expect("connect telemetry ALPN");
        let send = conn.open_uni().await.expect("open uni stream");
        let header =
            TelemetryQuicHeader::from_snapshot([7; 16], b"token".to_vec(), subscription.snapshot())
                .expect("header from subscription snapshot");
        let wrote = write_available_subscription(send, &header, &subscription)
            .await
            .expect("write subscription");
        assert_eq!(wrote.events, 2);

        let accepted = accept_rx.await.expect("collector accept task");
        let read = read_next_uni_from_connection(&accepted)
            .await
            .expect("read telemetry uni stream");

        assert_eq!(read.header, header);
        assert_eq!(read.header.stream.stream, stream);
        assert!(
            read.header
                .channels
                .iter()
                .any(|descriptor| descriptor.id == runtime_log && descriptor.name == "runtime.log")
        );
        assert_eq!(read.events.len(), 2);
        match &read.events[0] {
            TelemetryEvent::Frame(frame) => {
                assert_eq!(frame.channel.stream, stream);
                assert_eq!(frame.channel.channel, runtime_log);
                assert_eq!(frame.position, Position(0));
                assert_eq!(frame.payload, b"alpha");
            }
            other => panic!("expected frame event, got {other:?}"),
        }
        match &read.events[1] {
            TelemetryEvent::Frame(frame) => {
                assert_eq!(frame.position, Position(1));
                assert_eq!(frame.payload, b"beta");
            }
            other => panic!("expected frame event, got {other:?}"),
        }

        source.close().await;
        collector.close().await;
        let _ = done_tx.send(Ok(()));
    });

    match done_rx.recv() {
        Ok(Ok(())) => {}
        Ok(Err(e)) => panic!("test failed: {e}"),
        Err(_) => panic!("test task dropped"),
    }
}

#[test]
fn zstd_batch_preserves_exact_frames_and_rejects_truncation() {
    let stream = StreamId::new(NodeId::new("zstd-source"), Lifetime(4));
    let descriptor = StreamDescriptor {
        stream: stream.clone(),
        label: Some("compression test".to_owned()),
        origin: StreamOrigin::RemoteNode,
    };
    let events = (0..128)
        .map(|position| {
            TelemetryEvent::Frame(FrameDelivery {
                channel: ChannelRef {
                    stream: stream.clone(),
                    channel: ChannelId(7),
                },
                position: Position(position),
                payload: vec![position as u8; 2048],
            })
        })
        .collect::<Vec<_>>();

    let mut encoded = Vec::new();
    let stats = encode_event_batch(&events, &mut encoded).expect("encode zstd telemetry batch");
    assert_eq!(stats.events, events.len());
    assert_eq!(encoded.first().copied(), Some(0x05));
    assert!(encoded.len() < events.len() * 2048 / 16);
    assert_eq!(
        decode_event_records(&encoded, &descriptor).expect("decode zstd telemetry batch"),
        events
    );

    encoded.pop();
    assert!(decode_event_records(&encoded, &descriptor).is_err());
}

#[test]
fn telemetry_batch_rejects_non_monotonic_frame_positions() {
    let stream = StreamId::new(NodeId::new("non-monotonic-source"), Lifetime(5));
    let frame = |position| {
        TelemetryEvent::Frame(FrameDelivery {
            channel: ChannelRef {
                stream: stream.clone(),
                channel: ChannelId(1),
            },
            position: Position(position),
            payload: vec![0; 8],
        })
    };
    let events = vec![frame(5), frame(4)];

    let error = encode_event_batch(&events, &mut Vec::new())
        .expect_err("decreasing positions cannot be delta-encoded");
    assert!(
        error.to_string().contains("not monotonic"),
        "unexpected error: {error}"
    );
}

#[test]
fn pull_collector_cancellation_interrupts_inflight_io() {
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let engine = Engine::new(
        parts,
        TokioBackend::new(TokioConfig::default()).expect("test backend"),
    )
    .expect("test engine");
    let handle = engine.handle();
    let tasks = engine.task_spawner();
    let (resource_tx, resource_rx) = std::sync::mpsc::channel();
    let setup_handle = handle.clone();
    let setup_tasks = tasks.clone();
    tasks.spawn(async move {
        let collector_endpoint = test_endpoint().await;
        let silent_peer = test_endpoint().await;
        let (header_tx, header_rx) = std::sync::mpsc::channel();
        let collector = spawn_pull_collector(
            &setup_tasks,
            &setup_handle,
            PullCollectorConfig {
                endpoint: collector_endpoint.clone(),
                peer: endpoint_addr(&silent_peer),
                flow_id: [3; 16],
                token: Vec::new(),
                request: SubscriptionRequest::all(),
                fanout: Arc::new(DeliveryFanout::new(8)),
            },
            header_tx,
        );
        resource_tx
            .send((collector, collector_endpoint, silent_peer, header_rx))
            .expect("return collector resources");
    });
    let (collector, collector_endpoint, silent_peer, _header_rx) = resource_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("collector setup");

    std::thread::sleep(Duration::from_millis(100));
    assert!(
        !collector.is_finished(),
        "collector was not retained in silent-peer network I/O"
    );

    collector.cancel();
    let stopped_deadline = Instant::now() + Duration::from_secs(2);
    while !collector.is_finished() && Instant::now() < stopped_deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        collector.is_finished(),
        "cancelled collector remained blocked in network I/O"
    );
    drop((collector_endpoint, silent_peer));
}

#[test]
fn pull_replays_startup_and_disconnect_frames_without_duplicates() {
    let engine = Engine::new(
        RuntimeParts::new(RuntimeConfig::default()),
        TokioBackend::new(TokioConfig::default()).expect("test backend"),
    )
    .expect("test engine");
    let handle = engine.handle();
    let tasks = engine.task_spawner();
    let task_handle = handle.clone();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let nested_tasks = tasks.clone();
    tasks.spawn(async move {
        let timeout_handle = task_handle.clone();
        let result = timeout_handle
            .timeout(Duration::from_secs(15), async move {
                let source = test_endpoint().await;
                let sink = test_endpoint().await;
                let endpoint = Arc::new(
                    TelemetryEndpoint::with_capacity(
                        StreamId::new(NodeId::new("retained-node"), Lifetime(9)),
                        8,
                        8,
                    )
                    .with_retention(32, 4096),
                );
                let producer = endpoint.producer();
                let channel = producer.register_channel("runtime.log", ChannelContent::TextStream);
                producer.submit_text(channel, "before-ready");
                endpoint.tick();

                let fanout = Arc::new(DeliveryFanout::new(8));
                let subscription = fanout.subscribe_all(
                    "archive",
                    TelemetrySnapshot {
                        streams: Vec::new(),
                        channels: Vec::new(),
                    },
                );
                let (first_tx, first_rx) = tokio::sync::oneshot::channel();
                {
                    let source = source.clone();
                    let endpoint = Arc::clone(&endpoint);
                    let server_tasks = nested_tasks.clone();
                    nested_tasks.spawn(async move {
                        let mut first_tx = Some(first_tx);
                        for _ in 0..2 {
                            let conn = source
                                .accept()
                                .await
                                .expect("incoming pull")
                                .await
                                .expect("accepted pull");
                            if let Some(first_tx) = first_tx.take() {
                                let _ = first_tx.send(conn.clone());
                            }
                            spawn_pull_server(&server_tasks, conn, Arc::clone(&endpoint));
                        }
                    });
                }
                let (header_tx, _header_rx) = std::sync::mpsc::channel();
                let collector = spawn_pull_collector(
                    &nested_tasks,
                    &task_handle,
                    PullCollectorConfig {
                        endpoint: sink.clone(),
                        peer: endpoint_addr(&source),
                        flow_id: [9; 16],
                        token: Vec::new(),
                        request: SubscriptionRequest::all(),
                        fanout,
                    },
                    header_tx,
                );
                let first = next_pulled_frame(&task_handle, &subscription).await;
                assert_eq!(
                    (first.position, first.payload),
                    (Position(0), b"before-ready".to_vec())
                );
                producer.submit_text(channel, "before-disconnect");
                endpoint.tick();
                let second = next_pulled_frame(&task_handle, &subscription).await;
                assert_eq!(
                    (second.position, second.payload),
                    (Position(1), b"before-disconnect".to_vec())
                );

                first_rx
                    .await
                    .expect("first server connection")
                    .close(0u32.into(), b"test disconnect");
                producer.submit_text(channel, "while-disconnected");
                endpoint.tick();
                let third = next_pulled_frame(&task_handle, &subscription).await;
                assert_eq!(
                    (third.position, third.payload),
                    (Position(2), b"while-disconnected".to_vec())
                );
                assert_eq!(
                    endpoint.subscriber_count(),
                    1,
                    "closed pull kept a source subscription"
                );
                collector.cancel();
                source.close().await;
                sink.close().await;
            })
            .await;
        done_tx.send(result).expect("test completion");
    });
    done_rx
        .recv()
        .expect("pull replay task completed")
        .expect("pull replay deadline");
}

async fn next_pulled_frame(
    engine: &swactor_engine::EngineHandle,
    subscription: &TelemetrySubscription,
) -> FrameDelivery {
    loop {
        if let Ok(TelemetryEvent::Frame(frame)) = subscription.try_recv() {
            return frame;
        }
        engine.timer(Duration::from_millis(1)).await;
    }
}

async fn test_endpoint() -> Endpoint {
    Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .alpns(vec![TELEMETRY_ALPN.to_vec()])
        .bind()
        .await
        .expect("bind test endpoint")
}

fn endpoint_addr(endpoint: &Endpoint) -> EndpointAddr {
    let mut addr = EndpointAddr::new(endpoint.id());
    for socket in endpoint.bound_sockets() {
        addr = addr.with_ip_addr(loopback_if_unspecified(socket));
    }
    addr
}

fn loopback_if_unspecified(socket: SocketAddr) -> SocketAddr {
    match socket.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => {
            SocketAddr::new(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), socket.port())
        }
        IpAddr::V6(ip) if ip.is_unspecified() => {
            SocketAddr::new(IpAddr::V6(std::net::Ipv6Addr::LOCALHOST), socket.port())
        }
        _ => socket,
    }
}
