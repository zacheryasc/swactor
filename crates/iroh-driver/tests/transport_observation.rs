pub mod common;

use std::time::Duration;

use iroh::endpoint::Connection;
use iroh::{Endpoint, RelayMode};
use iroh_driver::{
    TransportAvailability, TransportObserver, TransportPathKind, TransportPathSnapshot,
    TransportSnapshot,
};
use swactor::config::RuntimeConfig;
use swactor::runtime::RuntimeParts;
use swactor_engine::{Engine, TokioBackend, TokioConfig};

const SHELL: &[u8] = b"test/shell/1";
const TELEMETRY: &[u8] = b"test/telemetry/1";

async fn endpoint() -> Endpoint {
    Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .bind_addr("127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap())
        .unwrap()
        .alpns(vec![SHELL.to_vec(), TELEMETRY.to_vec()])
        .bind()
        .await
        .unwrap()
}

async fn connect(client: &Endpoint, server: &Endpoint, alpn: &[u8]) -> (Connection, Connection) {
    let (outgoing, incoming) = tokio::join!(client.connect(server.addr(), alpn), async {
        server.accept().await.unwrap().await.unwrap()
    });
    (outgoing.unwrap(), incoming)
}

fn assert_selected_path(
    row: &TransportSnapshot,
    kind: TransportPathKind,
) -> &TransportPathSnapshot {
    assert!(row.connected);
    assert_eq!(row.path_kind, kind);
    assert_eq!(row.path_availability, TransportAvailability::Available);
    let selected = row.paths.iter().find(|path| path.selected).unwrap();
    assert_eq!(row.selected_path, Some(selected.id));
    assert_eq!(row.path_rtt, Some(selected.rtt));
    assert_eq!(row.mtu, Some(selected.mtu));
    assert_eq!(
        row.congestion_window_bytes,
        Some(selected.congestion_window_bytes)
    );
    selected
}

#[test]
fn transport_registration_deduplicates_and_scopes_reconnects_and_services() {
    let engine = Engine::new(
        RuntimeParts::new(RuntimeConfig::default()),
        TokioBackend::new(TokioConfig::default()).unwrap(),
    )
    .unwrap();
    let done_rx = swactor_engine::ActorCompletion::new();
    let done_tx = done_rx.clone();
    engine.task_spawner().spawn(async move {
        let client = endpoint().await;
        let server = endpoint().await;
        let observer = TransportObserver::default();
        let (shell, shell_remote) = connect(&client, &server, SHELL).await;
        let first = observer.register(&shell);
        let duplicate = observer.clone().register(&shell.clone());
        let first_generation = first.generation();
        assert_eq!(first_generation, duplicate.generation());
        assert_eq!(observer.snapshot().len(), 1);
        assert_eq!(
            observer.connection(first_generation).unwrap().stable_id(),
            shell.stable_id()
        );
        drop(first);
        assert_eq!(
            observer.snapshot().len(),
            1,
            "another owner still holds the registration"
        );

        let before = observer.snapshot().pop().unwrap();
        assert_eq!(before.peer.0, *server.id().as_bytes());
        assert_eq!(before.service_alpn, SHELL);
        assert_selected_path(&before, TransportPathKind::Direct);

        // Real same-connection echo, not a second dial or an application mock.
        let retained = observer.connection(first_generation).unwrap();
        let (sent, received) = tokio::join!(
            async {
                let (mut send, mut recv) = retained.open_bi().await.unwrap();
                send.write_all(b"echo").await.unwrap();
                send.finish().unwrap();
                recv.read_to_end(16).await.unwrap()
            },
            async {
                let (mut send, mut recv) = shell_remote.accept_bi().await.unwrap();
                let bytes = recv.read_to_end(16).await.unwrap();
                send.write_all(&bytes).await.unwrap();
                send.finish().unwrap();
                bytes
            }
        );
        assert_eq!(sent, b"echo");
        assert_eq!(received, b"echo");
        let after = observer.snapshot().pop().unwrap();
        assert!(after.counters.tx_bytes > before.counters.tx_bytes);
        assert!(after.counters.rx_bytes > before.counters.rx_bytes);
        assert!(after.counters.sent_packets >= before.counters.sent_packets);
        assert!(after.counters.lost_packets >= before.counters.lost_packets);
        assert_eq!(after.generation, before.generation);
        assert_eq!(after.path_epoch, before.path_epoch);

        let (telemetry, _telemetry_remote) = connect(&client, &server, TELEMETRY).await;
        let telemetry_registration = observer.register(&telemetry);
        assert_ne!(first_generation, telemetry_registration.generation());
        let rows = observer.snapshot();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].peer, rows[1].peer);
        assert_eq!(rows[1].service_alpn, TELEMETRY);

        drop(duplicate);
        assert!(observer.connection(first_generation).is_none());
        assert_eq!(observer.snapshot().len(), 1);
        assert!(
            shell.close_reason().is_none(),
            "deregistration must not close the owner's connection"
        );
        let registered_again = observer.register(&shell);
        assert_ne!(registered_again.generation(), first_generation);
        shell.close(0u32.into(), b"reconnect test");
        let closed = observer
            .snapshot()
            .into_iter()
            .find(|row| row.generation == registered_again.generation())
            .unwrap();
        assert!(!closed.connected);
        assert_eq!(
            closed.path_availability,
            TransportAvailability::ConnectionClosed
        );
        assert_eq!(closed.path_kind, TransportPathKind::Unknown);
        assert!(closed.selected_path.is_none());
        assert!(closed.paths.iter().all(|path| !path.selected));
        assert!(closed.path_rtt.is_none());
        assert!(closed.mtu.is_none());
        assert!(closed.congestion_window_bytes.is_none());
        assert!(observer.connection(registered_again.generation()).is_none());

        let (replacement, _replacement_remote) = connect(&client, &server, SHELL).await;
        let replacement_registration = observer.register(&replacement);
        let replacement_generation = replacement_registration.generation();
        assert_ne!(replacement_generation, registered_again.generation());
        drop(registered_again);
        assert!(
            observer.connection(replacement_generation).is_some(),
            "old guard cannot remove replacement"
        );
        drop(telemetry_registration);
        drop(replacement_registration);
        assert!(observer.snapshot().is_empty());
        client.close().await;
        server.close().await;
        done_tx.complete(()).unwrap();
    });
    done_rx
        .wait_deadline(Duration::from_secs(20))
        .expect("transport observation task completes");
}

#[test]
fn relay_only_transport_observes_selected_relay_and_same_connection_echo() {
    let engine = Engine::new(
        RuntimeParts::new(RuntimeConfig::default()),
        TokioBackend::new(TokioConfig::default()).unwrap(),
    )
    .unwrap();
    let (relay_url, _relay_guard) = common::iroh::spawn_test_relay(&engine.task_spawner())
        .recv()
        .expect("local relay setup");
    let done_rx = swactor_engine::ActorCompletion::new();
    let done_tx = done_rx.clone();
    engine.task_spawner().spawn(async move {
        async fn relay_endpoint(relay_url: iroh::RelayUrl) -> Endpoint {
            Endpoint::builder(iroh::endpoint::presets::Minimal)
                .relay_mode(RelayMode::Custom(relay_url.into()))
                // A relay advertisement alone does not prove the selected path:
                // disallow the localhost IP shortcut so this exercises the relay.
                .clear_ip_transports()
                .alpns(vec![SHELL.to_vec()])
                .bind()
                .await
                .unwrap()
        }

        let client = relay_endpoint(relay_url.clone()).await;
        let server = relay_endpoint(relay_url.clone()).await;
        tokio::join!(client.online(), server.online());
        assert_eq!(client.addr().ip_addrs().count(), 0);
        assert_eq!(server.addr().ip_addrs().count(), 0);
        let (shell, remote) = connect(&client, &server, SHELL).await;
        let observer = TransportObserver::default();
        let registration = observer.register(&shell);
        let before = observer.snapshot().pop().unwrap();
        assert_eq!(before.peer.0, *server.id().as_bytes());
        assert_eq!(before.service_alpn, SHELL);
        let selected = assert_selected_path(&before, TransportPathKind::Relay);
        assert_eq!(
            selected.remote_addr,
            iroh::TransportAddr::Relay(relay_url.clone())
        );
        assert_eq!(
            selected.local_addr,
            iroh::endpoint::LocalTransportAddr::Relay(relay_url.clone()),
        );
        assert!(before.paths.iter().all(|path| {
            matches!(&path.remote_addr, iroh::TransportAddr::Relay(url) if url == &relay_url)
        }));
        assert!(!selected.rtt.is_zero());
        assert!(selected.mtu > 0);
        assert!(selected.congestion_window_bytes > 0);
        assert!(before.counters.tx_bytes > 0);
        assert!(before.counters.rx_bytes > 0);
        assert!(before.counters.sent_packets > 0);

        let retained = observer.connection(registration.generation()).unwrap();
        assert_eq!(retained.stable_id(), shell.stable_id());
        let (response, request) = tokio::join!(
            async {
                let (mut send, mut recv) = retained.open_bi().await.unwrap();
                send.write_all(b"relay echo").await.unwrap();
                send.finish().unwrap();
                recv.read_to_end(32).await.unwrap()
            },
            async {
                let (mut send, mut recv) = remote.accept_bi().await.unwrap();
                let bytes = recv.read_to_end(32).await.unwrap();
                send.write_all(&bytes).await.unwrap();
                send.finish().unwrap();
                bytes
            }
        );
        assert_eq!(request, b"relay echo");
        assert_eq!(response, request);
        let after = observer.snapshot().pop().unwrap();
        assert_eq!(after.generation, before.generation);
        assert_eq!(after.path_epoch, before.path_epoch);
        let selected = assert_selected_path(&after, TransportPathKind::Relay);
        assert_eq!(selected.remote_addr, iroh::TransportAddr::Relay(relay_url));
        assert!(after.counters.tx_bytes > before.counters.tx_bytes);
        assert!(after.counters.rx_bytes > before.counters.rx_bytes);
        assert!(after.counters.sent_packets > before.counters.sent_packets);
        assert!(after.counters.lost_packets >= before.counters.lost_packets);
        drop(registration);
        assert!(observer.snapshot().is_empty());
        client.close().await;
        server.close().await;
        done_tx.complete(()).unwrap();
    });
    done_rx
        .wait_deadline(Duration::from_secs(20))
        .expect("relay transport observation task completes");
}
