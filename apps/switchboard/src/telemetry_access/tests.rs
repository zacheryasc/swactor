use super::*;
use std::collections::BTreeSet;

use iroh::PublicKey;
use switchboard::access::{Access, Capability};
use switchboard::authority::Authority;

use crate::observability::Observability;
use dashboard::DashboardConfig;
use dashboard::view::DashboardView;
use iroh::RelayMode;
use iroh_driver::telemetry_transport::{read_next_events, write_available_subscription};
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

fn telemetry_acl(server: PublicKey, peer: PublicKey) -> Arc<Authority> {
    Arc::new(Authority::from_access(Access::in_memory(
        server,
        [(peer, BTreeSet::from([Capability::Telemetry]))],
    )))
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
fn a_full_pull_set_closes_before_serving() {
    run!(|tasks: TaskSpawner,
          clock: EngineHandle,
          operator_key: iroh::SecretKey,
          observability: Observability| async move {
        let member = endpoint(None).await;
        let operator = endpoint(Some(operator_key)).await;
        let telemetry = source(member.id());
        let access = telemetry_acl(member.id(), operator.id());
        let pulls = MemberPulls::new(1, SamplingDemand::new());
        let _held = pulls.slots.clone().acquire_owned().await.unwrap();
        let (client, incoming) =
            tokio::join!(operator.connect(address(&member), TELEMETRY_ALPN), async {
                member.accept().await.unwrap().await.unwrap()
            },);
        let client = client.unwrap();
        serve(
            &tasks,
            &clock,
            incoming,
            telemetry,
            access,
            &pulls,
            observability,
        );
        let reason = client.closed().await;
        assert!(
            matches!(&reason, iroh::endpoint::ConnectionError::ApplicationClosed(close)
                    if u64::from(close.error_code) == 1),
            "a full pull set must close the connection: {reason:?}"
        );
    });
}

#[test]
fn only_granted_peers_can_pull_telemetry() {
    run!(|tasks: TaskSpawner,
          clock: EngineHandle,
          operator_key: iroh::SecretKey,
          observability: Observability| async move {
        let member = endpoint(None).await;
        let operator = endpoint(Some(operator_key)).await;
        let stranger = endpoint(None).await;
        let telemetry = source(member.id());
        let access = telemetry_acl(member.id(), operator.id());
        let pulls = MemberPulls::new(MAX_PULL_SESSIONS, SamplingDemand::new());
        let watching = pulls.sampling.subscribe();
        for (caller, allowed) in [(&stranger, false), (&operator, true)] {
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
                access.clone(),
                &pulls,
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
                assert!(header.token.is_empty());
                assert!(*watching.borrow(), "legacy operators keep sampling active");
            } else {
                let error = client.closed().await;
                assert!(
                    matches!(&error, iroh::endpoint::ConnectionError::ApplicationClosed(close)
                    if close.error_code.into_inner() == 1),
                    "unexpected close: {error}"
                );
                assert_eq!(telemetry.subscriber_count(), 0);
                assert!(!*watching.borrow());
            }
            client.close(0u32.into(), b"test done");
            let _all = pulls
                .slots
                .acquire_many(MAX_PULL_SESSIONS as u32)
                .await
                .unwrap();
            assert!(!*watching.borrow());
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
        let operator_demand = dashboard.sampling_demand();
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
        let pulls = MemberPulls::new(1, SamplingDemand::new());
        let mut watching = pulls.sampling.subscribe();
        serve(
            &tasks,
            &clock,
            incoming.clone(),
            telemetry.clone(),
            telemetry_acl(member.id(), operator.id()),
            &pulls,
            observability.clone(),
        );
        observed.1.notified().await;
        let frame = observed.0.lock()[0].clone();
        assert_eq!(frame.stream.node, member.id().to_string());
        assert_eq!(frame.payload, b"trusted-data");
        assert!(
            !*watching.borrow(),
            "baseline collection alone is not a viewer"
        );
        let viewer = operator_demand.acquire();
        assert!(*watching.wait_for(|active| *active).await.unwrap());
        drop(viewer);
        assert!(!*watching.wait_for(|active| !*active).await.unwrap());
        let first_viewer = operator_demand.acquire();
        let _second_viewer = operator_demand.acquire();
        drop(first_viewer);
        assert!(*watching.wait_for(|active| *active).await.unwrap());
        incoming.close(0u32.into(), b"test reconnect");
        drop(pulls.slots.acquire().await.unwrap());
        assert!(
            !*watching.borrow(),
            "disconnect must release the remote vote"
        );
        collector.retry();
        let incoming = member.accept().await.unwrap().await.unwrap();
        serve(
            &tasks,
            &clock,
            incoming.clone(),
            telemetry.clone(),
            telemetry_acl(member.id(), operator.id()),
            &pulls,
            observability.clone(),
        );
        producer.submit_text(channel, "after-reconnect");
        telemetry.tick();
        observed.1.notified().await;
        assert!(*watching.wait_for(|active| *active).await.unwrap());
        let local_viewer = pulls.sampling.acquire();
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
        let _permit = pulls.slots.acquire().await.unwrap();
        assert!(*watching.borrow(), "a local member viewer remains");
        drop(local_viewer);
        assert!(!*watching.borrow(), "cancelled pull has no stale vote");
        assert_eq!(telemetry.subscriber_count(), 0);
        operator.close().await;
        member.close().await;
    });
}

#[test]
fn legacy_member_echoing_the_offer_is_collected_without_a_control_stream() {
    run!(|tasks: TaskSpawner,
          clock: EngineHandle,
          operator_key: iroh::SecretKey,
          _observability: Observability| async move {
        let member = endpoint(None).await;
        let operator = endpoint(Some(operator_key)).await;
        let telemetry = source(member.id());
        let producer = telemetry.producer();
        let channel = producer.register_channel("test", ChannelContent::TextStream);
        producer.submit_text(channel, "legacy sample");
        telemetry.tick();
        let dashboard = DashboardHandle::new(DashboardConfig::default());
        let _viewer = dashboard.sampling_demand().acquire();
        let observed = Arc::new(Observed::default());
        dashboard.register_view(observed.clone());
        let (client, incoming) =
            tokio::join!(operator.connect(address(&member), TELEMETRY_ALPN), async {
                member.accept().await.unwrap().await.unwrap()
            });
        let client = client.unwrap();
        iroh_driver::telemetry_transport::spawn_pull_server(&tasks, incoming.clone(), telemetry);
        let expected = member.id().to_string();
        let mut cursor = None;
        let (result, ()) = tokio::join!(
            pull(&clock, &client, &expected, &dashboard, &mut cursor),
            async {
                observed.1.notified().await;
                assert_eq!(observed.0.lock()[0].payload, b"legacy sample");
                // This must be the first uni stream after the pull request:
                // an echoed token did not negotiate a control stream.
                let mut send = client.open_uni().await.unwrap();
                send.write_all(&[42]).await.unwrap();
                send.finish().unwrap();
                let mut recv = incoming.accept_uni().await.unwrap();
                let mut value = [0];
                recv.read_exact(&mut value).await.unwrap();
                assert_eq!(value, [42]);
                client.close(0u32.into(), b"legacy test complete");
            }
        );
        assert!(result.is_err(), "client closed the live telemetry pull");
        operator.close().await;
        member.close().await;
    });
}

#[test]
fn node_status_payload_excludes_local_authority() {
    run!(|tasks: TaskSpawner,
          clock: EngineHandle,
          operator_key: iroh::SecretKey,
          observability: Observability| async move {
        let member = endpoint(None).await;
        let operator = endpoint(Some(operator_key)).await;
        let stranger = iroh::SecretKey::generate().public();
        let blocked = iroh::SecretKey::generate().public();
        let state = tempfile::tempdir().unwrap();
        let access = Access::load(state.path(), member.id(), BTreeSet::new()).unwrap();
        access
            .grant(
                operator.id(),
                Some(BTreeSet::from([Capability::Telemetry])),
                Some("acl-label-canary".to_owned()),
            )
            .unwrap();
        access
            .grant(stranger, Some(BTreeSet::from([Capability::Shell])), None)
            .unwrap();
        access.drop_peer(blocked).unwrap();
        let names = crate::names::NameBindings::load(state.path(), member.id()).unwrap();
        names.remember("names-canary".to_owned(), stranger).unwrap();
        assert_eq!(names.lookup("names-canary"), Some(stranger));

        let telemetry = source(member.id());
        let producer = telemetry.producer();
        let channel = producer.register_channel(
            "switchboard.node",
            ChannelContent::JsonRecord { schema: None },
        );
        let status = crate::telemetry_egress::node_status(&crate::telemetry_egress::NodeStatus {
            name: "member".to_owned(),
            version: "test",
            git_commit: "commit",
            git_dirty: false,
            node_id: "listen".to_owned(),
            relay_url: None,
            uptime_secs: 1,
            directory_routes: 0,
            peers: vec![crate::telemetry_egress::PeerStatus {
                node_id: operator.id().to_string(),
                known: true,
                label: Some("gossip-label".to_owned()),
                revision: Some(7),
                relay_url: None,
                connected: true,
                membership_alive: true,
                join_phase: "Sent".to_owned(),
            }],
        });
        let bytes = crate::telemetry_egress::encode_json(&status).expect("status is network-safe");
        producer.submit_bytes(channel, bytes);
        telemetry.tick();

        let (client, incoming) =
            tokio::join!(operator.connect(address(&member), TELEMETRY_ALPN), async {
                member.accept().await.unwrap().await.unwrap()
            });
        let client = client.unwrap();
        let pulls = MemberPulls::new(1, SamplingDemand::new());
        serve(
            &tasks,
            &clock,
            incoming,
            telemetry.clone(),
            Arc::new(Authority::from_access(access.clone())),
            &pulls,
            observability.clone(),
        );
        let mut send = client.open_uni().await.unwrap();
        write_pull_request(&mut send, [0; 16], &[], &SubscriptionRequest::all())
            .await
            .unwrap();
        let mut recv = client.accept_uni().await.unwrap();
        let header = read_stream_header(&mut recv).await.unwrap();
        assert_eq!(header.stream.stream, *telemetry.stream_id());
        let mut payloads = Vec::new();
        while payloads.is_empty() {
            let events = read_next_events(&mut recv, &header.stream)
                .await
                .unwrap()
                .expect("telemetry stream ended before the node status");
            for event in events {
                if let TelemetryEvent::Frame(frame) = event {
                    payloads.push(frame.payload);
                }
            }
        }
        assert_eq!(payloads.len(), 1, "one node status frame");
        let text = std::str::from_utf8(&payloads[0]).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&payloads[0]).unwrap();
        assert_eq!(crate::telemetry_egress::leaked_key(&parsed), None);
        for field in [
            "\"admitted\"",
            "\"blocked\"",
            "\"caps\"",
            "\"names\"",
            "\"acl\"",
        ] {
            assert!(
                !text.contains(field),
                "payload field {field} leaked: {text}"
            );
        }
        for canary in [
            "acl-label-canary",
            "names-canary",
            blocked.to_string().as_str(),
        ] {
            assert!(
                !text.contains(canary),
                "local authority {canary} leaked: {text}"
            );
        }
        assert!(
            text.contains("gossip-label"),
            "map label is allowed: {text}"
        );
        assert_eq!(parsed["name"], serde_json::json!("member"));
        client.close(0u32.into(), b"test done");
        operator.close().await;
        member.close().await;
    });
}
