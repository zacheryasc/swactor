use super::*;
use crate::observability::Observability;
use dashboard::DashboardConfig;
use dashboard::view::DashboardView;
use iroh::RelayMode;
use iroh_driver::telemetry_transport::write_available_subscription;
use parking_lot::Mutex;
use telemetry::frame::{Frame, FrameDelivery};
use telemetry::{ChannelContent, Lifetime, NodeId};

macro_rules! run {
    ($test:expr) => {{
        let engine = swactor_engine::Engine::new(
            swactor::runtime::RuntimeParts::new(Default::default()),
            swactor_engine::TokioBackend::new(swactor_engine::TokioConfig {
                worker_threads: 2,
                ..Default::default()
            })
            .unwrap(),
        )
        .unwrap();
        let tasks = engine.task_spawner();
        let clock = engine.handle();
        // Driver construction waits for engine-owned endpoint startup. Keep it
        // at the synchronous composition root, never inside an engine worker.
        let operator_key = iroh::SecretKey::generate();
        let observability =
            Observability::for_test(clock.clone(), tasks.clone(), operator_key.public());
        crate::test_support::run(
            tasks.clone(),
            ($test)(tasks, clock, operator_key, observability),
        );
    }};
}

async fn endpoint(key: Option<iroh::SecretKey>) -> Endpoint {
    Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(key.unwrap_or_else(iroh::SecretKey::generate))
        .relay_mode(RelayMode::Disabled)
        .alpns(vec![TELEMETRY_ALPN.to_vec()])
        .bind()
        .await
        .unwrap()
}

fn address(endpoint: &Endpoint) -> EndpointAddr {
    let mut address = EndpointAddr::new(endpoint.id());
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
    address
}

fn source(key: PublicKey) -> Arc<TelemetryEndpoint> {
    Arc::new(
        TelemetryEndpoint::with_descriptor(
            StreamDescriptor {
                stream: StreamId::new(NodeId::new(key.to_string()), Lifetime(1)),
                label: Some("member".to_owned()),
                origin: StreamOrigin::RemoteNode,
            },
            16,
            16,
        )
        .with_retention(16, 4096),
    )
}

#[derive(Default)]
struct Observed(Mutex<Vec<FrameEvent>>, tokio::sync::Notify);

impl DashboardView for Observed {
    fn id(&self) -> &'static str {
        "security-test"
    }
    fn title(&self) -> &'static str {
        "Security test"
    }
    fn channels(&self) -> &'static [&'static str] {
        &["test"]
    }
    fn ingest(&self, _: &StreamId, _: &Frame, event: &FrameEvent) {
        self.0.lock().push(event.clone());
        self.1.notify_one();
    }
    fn snapshot_json(&self) -> serde_json::Value {
        serde_json::Value::Null
    }
}

#[test]
fn only_operator_can_pull_members_and_operator_never_serves() {
    run!(|tasks: TaskSpawner,
          clock: EngineHandle,
          operator_key: iroh::SecretKey,
          observability: Observability| async move {
        let member = endpoint(None).await;
        let operator = endpoint(Some(operator_key)).await;
        let stranger = endpoint(None).await;
        let telemetry = source(member.id());
        let slots = Arc::new(Semaphore::new(MAX_PULL_SESSIONS));
        for (caller, is_operator, allowed) in [
            (&stranger, false, false),
            (&operator, true, false),
            (&operator, false, true),
        ] {
            let (client, incoming) =
                tokio::join!(caller.connect(address(&member), TELEMETRY_ALPN), async {
                    member.accept().await.unwrap().await.unwrap()
                },);
            let client = client.unwrap();
            serve(
                &tasks,
                &clock,
                incoming,
                telemetry.clone(),
                (!is_operator).then_some(operator.id()),
                &slots,
                observability.clone(),
            );
            if allowed {
                let mut send = client.open_uni().await.unwrap();
                write_pull_request(&mut send, [0; 16], &[], &SubscriptionRequest::all())
                    .await
                    .unwrap();
                let mut recv = client.accept_uni().await.unwrap();
                let header = read_stream_header(&mut recv).await.unwrap();
                assert_eq!(header.stream.stream, *telemetry.stream_id());
            } else {
                let error = client.closed().await;
                assert!(
                    matches!(&error, iroh::endpoint::ConnectionError::ApplicationClosed(close)
                    if close.error_code.into_inner() == 1),
                    "unexpected close: {error}"
                );
                assert_eq!(telemetry.subscriber_count(), 0);
            }
            client.close(0u32.into(), b"test done");
        }
        stranger.close().await;
        operator.close().await;
        member.close().await;
    });
}

#[test]
fn forged_streams_and_channel_catalogs_never_reach_dashboard() {
    run!(|_tasks: TaskSpawner,
          clock: EngineHandle,
          operator_key: iroh::SecretKey,
          _observability: Observability| async move {
        let member = endpoint(None).await;
        let operator = endpoint(Some(operator_key)).await;
        let victim = iroh::SecretKey::generate().public();
        let dashboard = DashboardHandle::new(DashboardConfig::default());
        let observed = Arc::new(Observed::default());
        dashboard.register_view(observed.clone());
        for attack in 0..3 {
            let telemetry = source(member.id());
            let producer = telemetry.producer();
            let channel = producer.register_channel("test", ChannelContent::TextStream);
            let subscription = telemetry.subscribe_all("malicious-peer");
            producer.submit_text(channel, "must-not-publish");
            telemetry.tick();
            let mut header =
                TelemetryQuicHeader::from_snapshot([0; 16], Vec::new(), subscription.snapshot())
                    .unwrap();
            let foreign = StreamId::new(NodeId::new(victim.to_string()), Lifetime(1));
            if attack == 0 {
                header.stream.stream = foreign.clone();
            }
            if attack == 1 {
                header.channels[0].stream = foreign.clone();
            }
            let fanout = telemetry::DeliveryFanout::new(16);
            let late = fanout.subscribe_all("late-poison", subscription.snapshot().clone());
            fanout.publish(TelemetryEvent::ChannelDeclared(ChannelDescriptor {
                stream: foreign,
                id: channel,
                name: "test".to_owned(),
                label: None,
                content: ChannelContent::TextStream,
            }));
            fanout.publish(TelemetryEvent::Frame(FrameDelivery {
                channel: telemetry::ChannelRef {
                    stream: header.stream.stream.clone(),
                    channel,
                },
                position: Position(u64::MAX),
                payload: b"must-not-publish".to_vec(),
            }));
            let (client, incoming) =
                tokio::join!(operator.connect(address(&member), TELEMETRY_ALPN), async {
                    member.accept().await.unwrap().await.unwrap()
                },);
            let client = client.unwrap();
            let mut cursor = None;
            let expected = member.id().to_string();
            let (result, ()) = tokio::join!(
                pull(&clock, &client, &expected, &dashboard, &mut cursor),
                async {
                    let mut request = incoming.accept_uni().await.unwrap();
                    read_pull_request(&mut request).await.unwrap();
                    let send = incoming.open_uni().await.unwrap();
                    let outgoing = if attack == 2 { &late } else { &subscription };
                    let _ = write_available_subscription(send, &header, outgoing).await;
                },
            );
            assert!(result.is_err());
            assert!(cursor.is_none());
            // All untrusted input remains outside the consumer-visible dashboard.
            assert!(observed.0.lock().is_empty());
            client.close(0u32.into(), b"test done");
            incoming.close(0u32.into(), b"test done");
        }
        operator.close().await;
        member.close().await;
    });
}

#[test]
fn verified_collection_preserves_frames_and_cancellation() {
    run!(|tasks: TaskSpawner,
          clock: EngineHandle,
          operator_key: iroh::SecretKey,
          observability: Observability| async move {
        let member = endpoint(None).await;
        let operator = endpoint(Some(operator_key)).await;
        let telemetry = source(member.id());
        let producer = telemetry.producer();
        let channel = producer.register_channel("test", ChannelContent::TextStream);
        producer.submit_text(channel, "trusted-data");
        telemetry.tick();
        let dashboard = DashboardHandle::new(DashboardConfig::default());
        let observed = Arc::new(Observed::default());
        dashboard.register_view(observed.clone());
        let collector = collect(
            &tasks,
            &clock,
            operator.clone(),
            address(&member),
            dashboard,
            observability.clone(),
        );
        let incoming = member.accept().await.unwrap().await.unwrap();
        let slots = Arc::new(Semaphore::new(1));
        serve(
            &tasks,
            &clock,
            incoming.clone(),
            telemetry.clone(),
            Some(operator.id()),
            &slots,
            observability.clone(),
        );
        observed.1.notified().await;
        let frame = observed.0.lock()[0].clone();
        assert_eq!(frame.stream.node, member.id().to_string());
        assert_eq!(frame.payload, b"trusted-data");
        incoming.close(0u32.into(), b"test reconnect");
        drop(slots.acquire().await.unwrap());
        collector.retry();
        let incoming = member.accept().await.unwrap().await.unwrap();
        serve(
            &tasks,
            &clock,
            incoming.clone(),
            telemetry.clone(),
            Some(operator.id()),
            &slots,
            observability.clone(),
        );
        producer.submit_text(channel, "after-reconnect");
        telemetry.tick();
        observed.1.notified().await;
        {
            let frames = observed.0.lock();
            assert_eq!(
                frames
                    .iter()
                    .map(|frame| frame.payload.as_slice())
                    .collect::<Vec<_>>(),
                [b"trusted-data".as_slice(), b"after-reconnect".as_slice()]
            );
        }
        drop(collector);
        // Either the remote close or the server's own stream teardown can win.
        // Cancellation must close the connection and release its subscription.
        incoming.closed().await;
        let _permit = slots.acquire().await.unwrap();
        assert_eq!(telemetry.subscriber_count(), 0);
        operator.close().await;
        member.close().await;
    });
}
