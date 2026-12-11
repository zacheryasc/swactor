//! Native concurrency lane for ACL commits and revocation.
//!
//! The Lean model checks P24/P25 exhaustively. This lane is the native
//! evidence: real commits from engine worker threads, snapshot consistency
//! under churn, a durable reload, and the revocation watcher closing a live
//! iroh connection. `loom` is not used because production state is
//! `tokio::sync::watch` plus `std::sync` locks; substituting either would
//! require a parallel implementation, so repeated real interleavings are the
//! native check and the model check remains the exhaustive argument.

use std::collections::BTreeSet;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use iroh::{Endpoint, EndpointAddr, PublicKey, RelayMode, SecretKey};
use swactor_engine::{Engine, TokioBackend, TokioConfig};
use switchboard::access::{Access, Capability};

macro_rules! concurrent_test {
    ($workers:expr, |$tasks:ident| $body:block) => {{
        let engine = Engine::new(
            swactor::runtime::RuntimeParts::new(Default::default()),
            TokioBackend::new(TokioConfig {
                worker_threads: $workers,
                ..Default::default()
            })
            .unwrap(),
        )
        .unwrap();
        let $tasks = engine.task_spawner();
        crate::test_support::run($tasks.clone(), async move $body);
        drop(engine);
    }};
}

fn key(byte: u8) -> PublicKey {
    SecretKey::from_bytes(&[byte; 32]).public()
}

#[test]
fn concurrency_grants_are_serialized_and_durable() {
    concurrent_test!(8, |tasks| {
        let directory = tempfile::tempdir().unwrap();
        let access = Access::load(directory.path(), key(0), BTreeSet::new()).unwrap();
        let writers = 4usize;
        let per_writer = 4usize;
        let barrier = Arc::new(tokio::sync::Barrier::new(writers));
        let (done, mut finished) = tokio::sync::mpsc::channel(writers);
        for writer in 0..writers {
            let access = access.clone();
            let barrier = Arc::clone(&barrier);
            let done = done.clone();
            tasks.spawn(async move {
                barrier.wait().await;
                for index in 0..per_writer {
                    let peer = (writer * per_writer + index + 1) as u8;
                    access
                        .grant(key(peer), Some(BTreeSet::from([Capability::Shell])), None)
                        .unwrap_or_else(|error| panic!("grant {peer}: {error:#}"));
                }
                let _ = done.send(()).await;
            });
        }
        drop(done);
        for _ in 0..writers {
            finished.recv().await.expect("writer did not finish");
        }
        let state = access.snapshot();
        assert_eq!(state.revision(), (writers * per_writer) as u64);
        assert_eq!(state.grants().len(), writers * per_writer);
        drop(access);

        let reloaded = Access::load(directory.path(), key(0), BTreeSet::new()).unwrap();
        let state = reloaded.snapshot();
        assert_eq!(state.grants().len(), writers * per_writer);
        for peer in 1..=(writers * per_writer) as u8 {
            assert!(state.allows(&key(peer), Capability::Shell), "peer {peer}");
        }
    });
}

#[test]
fn concurrency_snapshots_stay_consistent_under_churn() {
    concurrent_test!(4, |tasks| {
        let directory = tempfile::tempdir().unwrap();
        let access = Access::load(directory.path(), key(9), BTreeSet::new()).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let (done, mut finished) = tokio::sync::mpsc::channel(1);
        {
            let access = access.clone();
            let stop = Arc::clone(&stop);
            let barrier = Arc::clone(&barrier);
            tasks.spawn(async move {
                barrier.wait().await;
                let mut last = 0u64;
                let mut reads = 0usize;
                while !stop.load(Ordering::Relaxed) {
                    let state = access.snapshot();
                    assert!(state.revision() >= last, "revision regressed");
                    last = state.revision();
                    for (peer, grant) in state.grants() {
                        assert!(
                            !state.blocked().contains(peer),
                            "peer both granted and blocked"
                        );
                        for cap in [Capability::Shell, Capability::Copy, Capability::Telemetry] {
                            assert_eq!(
                                state.allows(peer, cap),
                                grant.caps.contains(&cap),
                                "allow disagrees with the snapshot"
                            );
                        }
                    }
                    assert!(
                        state
                            .blocked()
                            .iter()
                            .all(|peer| !state.grants().contains_key(peer))
                    );
                    reads += 1;
                    tokio::task::yield_now().await;
                }
                let _ = done.send(reads).await;
            });
        }
        barrier.wait().await;
        for round in 0..50u16 {
            let peer = (round % 4 + 1) as u8;
            access
                .grant(key(peer), Some(BTreeSet::from([Capability::Shell])), None)
                .unwrap();
            access.revoke(key(peer), None).unwrap();
            access.drop_peer(key(peer)).unwrap();
            access
                .grant(key(peer), Some(BTreeSet::from([Capability::Copy])), None)
                .unwrap();
            tokio::task::yield_now().await;
        }
        stop.store(true, Ordering::Relaxed);
        let reads = finished.recv().await.expect("reader did not finish");
        assert!(reads > 0, "reader never observed a snapshot");
    });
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
        }
        address = address.with_ip_addr(socket);
    }
    address
}

async fn assert_revocation_closes(
    tasks: &swactor_engine::TaskSpawner,
    drop_peer: bool,
    caps: BTreeSet<Capability>,
    revoke: Option<BTreeSet<Capability>>,
) {
    let directory = tempfile::tempdir().unwrap();
    let server_key = SecretKey::generate();
    let client_key = SecretKey::generate();
    let server_id = server_key.public();
    let client_id = client_key.public();
    let access = Access::load(directory.path(), server_id, BTreeSet::new()).unwrap();
    access.grant(client_id, Some(caps.clone()), None).unwrap();
    let server = Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(server_key)
        .relay_mode(RelayMode::Disabled)
        .alpns(vec![b"switchboard/concurrency/1".to_vec()])
        .bind()
        .await
        .unwrap();
    let client = Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(client_key)
        .relay_mode(RelayMode::Disabled)
        .alpns(vec![b"switchboard/concurrency/1".to_vec()])
        .bind()
        .await
        .unwrap();
    let address = endpoint_address(&server);
    let (client_conn, server_conn) = tokio::join!(
        async {
            client
                .connect(address, b"switchboard/concurrency/1")
                .await
                .unwrap()
        },
        async { server.accept().await.unwrap().await.unwrap() },
    );
    access
        .authorize_connection(&client_id, None)
        .expect("client admitted")
        .spawn(tasks, server_conn);
    if drop_peer {
        access.drop_peer(client_id).unwrap();
    } else {
        access.revoke(client_id, revoke.clone()).unwrap();
    }
    let reason = client_conn.closed().await;
    assert!(
        matches!(&reason, iroh::endpoint::ConnectionError::ApplicationClosed(close)
            if u64::from(close.error_code) == 1),
        "unexpected close reason: {reason:?}"
    );
    // The close is an over-approximation: a capability that was not revoked is
    // still authorizable after the connection is closed.
    let retained: BTreeSet<Capability> = match &revoke {
        Some(removed) => caps.difference(removed).copied().collect(),
        None => BTreeSet::new(),
    };
    for capability in retained {
        assert!(
            access.snapshot().allows(&client_id, capability),
            "revocation dropped an unrelated capability"
        );
    }
    client.close().await;
    server.close().await;
}

#[test]
fn concurrency_revoking_capabilities_closes_the_active_connection() {
    concurrent_test!(2, |tasks| {
        assert_revocation_closes(&tasks, false, BTreeSet::from([Capability::Shell]), None).await;
    });
}

#[test]
fn concurrency_dropping_admission_closes_the_active_connection() {
    concurrent_test!(2, |tasks| {
        assert_revocation_closes(&tasks, true, BTreeSet::from([Capability::Shell]), None).await;
    });
}

#[test]
fn concurrency_partial_revoke_closes_the_whole_connection() {
    concurrent_test!(2, |tasks| {
        assert_revocation_closes(
            &tasks,
            false,
            BTreeSet::from([Capability::Shell, Capability::Copy]),
            Some(BTreeSet::from([Capability::Shell])),
        )
        .await;
    });
}
