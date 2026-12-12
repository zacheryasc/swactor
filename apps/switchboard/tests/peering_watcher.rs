//! Real `Access::authorize_connection` + revocation-watcher closure.
//!
//! The first cases are the ACL-3/ACL-4 conformance cases on the raw production
//! path: a live iroh connection, the real watcher, and a real ACL mutation.
//! Later cases drive the shared `Authority` lifecycle table through the same
//! transitions (alive refresh, baseline loss, revocation, transport close).

use std::collections::BTreeSet;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use futures_util::FutureExt as _;
use iroh::endpoint::ConnectionError;
use iroh::{Endpoint, EndpointAddr, PublicKey, RelayMode, SecretKey};
use swactor_engine::ActorCompletion;
use swactor_engine::{Engine, TaskSpawner, TokioBackend, TokioConfig};
use switchboard::access::{Access, Capability};

const ALPN: &[u8] = b"switchboard/acl-watcher/1";

fn key(byte: u8) -> PublicKey {
    SecretKey::from_bytes(&[byte; 32]).public()
}

fn endpoint_address(endpoint: &Endpoint) -> EndpointAddr {
    let mut address = EndpointAddr::new(endpoint.id());
    for mut socket in endpoint.bound_sockets() {
        if socket.ip().is_unspecified() {
            socket.set_ip(if socket.is_ipv4() {
                Ipv4Addr::LOCALHOST.into()
            } else {
                Ipv6Addr::LOCALHOST.into()
            });
            address = address.with_ip_addr(socket);
        }
    }
    address
}

fn engine() -> Engine {
    Engine::new(
        swactor::runtime::RuntimeParts::new(Default::default()),
        TokioBackend::new(TokioConfig {
            worker_threads: 2,
            ..Default::default()
        })
        .expect("tokio backend"),
    )
    .expect("engine")
}

/// Spawn the test body on the already-minted task capability. The engine
/// completion primitive carries the bounded wait, so no wall-clock primitive is
/// introduced outside the test composition root.
fn spawn_body<Fut>(tasks: TaskSpawner, body: Fut) -> ActorCompletion<bool>
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let done = ActorCompletion::new();
    let finish = done.clone();
    tasks.spawn(async move {
        let ok = AssertUnwindSafe(body).catch_unwind().await.is_ok();
        let _ = finish.complete(ok);
    });
    done
}

async fn endpoints() -> (Endpoint, Endpoint) {
    let server = Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(SecretKey::from_bytes(&[7; 32]))
        .relay_mode(RelayMode::Disabled)
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await
        .expect("bind server");
    let client = Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(SecretKey::from_bytes(&[8; 32]))
        .relay_mode(RelayMode::Disabled)
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await
        .expect("bind client");
    (server, client)
}

async fn connect_pair() -> (
    Endpoint,
    Endpoint,
    iroh::endpoint::Connection,
    iroh::endpoint::Connection,
) {
    let (server, client) = endpoints().await;
    let address = endpoint_address(&server);
    let (client_conn, server_conn) = tokio::join!(
        async { client.connect(address, ALPN).await.expect("connect client") },
        async {
            server
                .accept()
                .await
                .expect("accept")
                .await
                .expect("handshake")
        },
    );
    (server, client, client_conn, server_conn)
}

fn assert_revoked(reason: &ConnectionError, context: &str) {
    assert!(
        matches!(reason, ConnectionError::ApplicationClosed(close)
            if u64::from(close.error_code) == 1),
        "{context}: watcher did not close the connection: {reason:?}"
    );
}

#[test]
fn narrowing_grant_closes_baseline_capability_loss() {
    let engine = engine();
    let tasks = engine.task_spawner();
    let done = spawn_body(tasks.clone(), async move {
        let directory = tempfile::tempdir().expect("tempdir");
        let peer = key(8);
        let access = Access::load(directory.path(), key(7), BTreeSet::new()).expect("load");
        access
            .grant(
                peer,
                Some(BTreeSet::from([Capability::Shell, Capability::Telemetry])),
                None,
            )
            .expect("grant");
        let (server, client, client_conn, server_conn) = connect_pair().await;
        let authorization = access
            .authorize_connection(&peer, None)
            .expect("connection must be authorized");
        authorization.spawn(&tasks, server_conn);
        access
            .grant(peer, Some(BTreeSet::from([Capability::Telemetry])), None)
            .expect("narrowing grant");
        let reason = client_conn.closed().await;
        assert_revoked(&reason, "baseline cap loss");
        client.close().await;
        server.close().await;
    });
    assert!(
        done.wait_deadline(Duration::from_secs(30))
            .expect("ACL watcher test did not finish"),
        "ACL watcher test body panicked"
    );
    drop(engine);
}

#[test]
fn telemetry_gated_connection_closes_when_shell_is_removed() {
    let engine = engine();
    let tasks = engine.task_spawner();
    let done = spawn_body(tasks.clone(), async move {
        let directory = tempfile::tempdir().expect("tempdir");
        let peer = key(8);
        let access = Access::load(directory.path(), key(7), BTreeSet::new()).expect("load");
        access
            .grant(
                peer,
                Some(BTreeSet::from([Capability::Shell, Capability::Telemetry])),
                None,
            )
            .expect("grant");
        let (server, client, client_conn, server_conn) = connect_pair().await;
        let authorization = access
            .authorize_connection(&peer, Some(Capability::Telemetry))
            .expect("gated connection");
        authorization.spawn(&tasks, server_conn);
        access
            .revoke(peer, Some(BTreeSet::from([Capability::Shell])))
            .expect("revoke shell");
        let reason = client_conn.closed().await;
        assert_revoked(&reason, "gated shell revoke");
        client.close().await;
        server.close().await;
    });
    assert!(
        done.wait_deadline(Duration::from_secs(30))
            .expect("ACL watcher test did not finish"),
        "ACL watcher test body panicked"
    );
    drop(engine);
}

#[test]
fn preserving_grant_keeps_connection_open() {
    let engine = engine();
    let tasks = engine.task_spawner();
    let done = spawn_body(tasks.clone(), async move {
        let directory = tempfile::tempdir().expect("tempdir");
        let peer = key(8);
        let access = Access::load(directory.path(), key(7), BTreeSet::new()).expect("load");
        access
            .grant(peer, Some(BTreeSet::from([Capability::Shell])), None)
            .expect("grant");
        let (server, client, client_conn, server_conn) = connect_pair().await;
        let authorization = access
            .authorize_connection(&peer, None)
            .expect("connection must be authorized");
        authorization.spawn(&tasks, server_conn);
        access
            .grant(
                peer,
                Some(BTreeSet::from([Capability::Shell, Capability::Copy])),
                None,
            )
            .expect("widening grant");
        assert!(
            client_conn.closed().now_or_never().is_none(),
            "a preserving grant closed the connection"
        );
        client.close().await;
        server.close().await;
    });
    assert!(
        done.wait_deadline(Duration::from_secs(30))
            .expect("ACL watcher test did not finish"),
        "ACL watcher test body panicked"
    );
    drop(engine);
}

/// ACL-3 regression: an alive refresh rebases the accept baseline. A later
/// removal of a capability added by that refresh must still close the
/// connection. Without the rebase, the original `[shell]` baseline keeps it
/// open after `copy` is revoked.
#[test]
fn alive_refresh_rebases_then_later_capability_loss_closes() {
    use switchboard::authority::Authority;

    let directory = tempfile::tempdir().expect("tempdir");
    let node = key(7);
    let peer = key(9);
    let authority = Authority::new(directory.path(), node, BTreeSet::new()).expect("authority");

    authority
        .grant(peer, Some(BTreeSet::from([Capability::Shell])), None)
        .expect("grant shell");
    assert!(authority.connect(0, peer, None));
    authority
        .grant(
            peer,
            Some(BTreeSet::from([Capability::Shell, Capability::Copy])),
            None,
        )
        .expect("widen");
    assert!(
        authority
            .lifecycle()
            .connection(0)
            .is_some_and(|conn| conn.open),
        "alive refresh must keep the connection open"
    );
    authority
        .revoke(peer, Some(BTreeSet::from([Capability::Copy])))
        .expect("revoke copy");
    assert!(
        !authority
            .lifecycle()
            .connection(0)
            .is_some_and(|conn| conn.open),
        "revoking a capability added by the refresh must close the connection"
    );
}

/// Transport close retires the shared lifecycle slot through the same
/// `AuthorizedConnection::spawn` path every production accept uses.
#[test]
fn transport_close_retires_the_authority_slot() {
    use std::sync::Arc;

    use switchboard::authority::Authority;

    let engine = engine();
    let tasks = engine.task_spawner();
    let done = spawn_body(tasks.clone(), async move {
        let directory = tempfile::tempdir().expect("tempdir");
        let peer = key(8);
        let authority =
            Arc::new(Authority::new(directory.path(), key(7), BTreeSet::new()).expect("authority"));
        authority
            .grant(peer, Some(BTreeSet::from([Capability::Shell])), None)
            .expect("grant");
        let (server, client, client_conn, server_conn) = connect_pair().await;
        let authorized = authority
            .authorize_connection(&peer, None)
            .expect("connection must be authorized");
        let slot = authorized.connection_id();
        authorized.spawn(&tasks, server_conn);
        assert!(
            authority
                .lifecycle()
                .connection(slot)
                .is_some_and(|conn| conn.open)
        );
        // A bridge probe can finish while another transport from the same
        // peer is between opening and starting its first shell stream.
        let sibling = authority.authorize_connection(&peer, None).unwrap();
        let node = authority.node();
        let shell = authority
            .begin_stream(sibling.connection_id(), Capability::Shell, &node)
            .unwrap();
        client_conn.close(0u32.into(), b"test close");
        while authority
            .lifecycle()
            .connection(slot)
            .is_some_and(|conn| conn.open)
        {
            tokio::task::yield_now().await;
        }
        assert!(shell.start());
        assert!(shell.effect());
        assert!(
            authority
                .begin_stream(sibling.connection_id(), Capability::Shell, &node)
                .is_some()
        );
        client.close().await;
        server.close().await;
    });
    assert!(
        done.wait_deadline(Duration::from_secs(30))
            .expect("authority transport test did not finish"),
        "authority transport test body panicked"
    );
    drop(engine);
}
