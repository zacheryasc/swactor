use std::os::unix::fs::PermissionsExt;

use swactor::runtime::RuntimeParts;
use swactor_engine::{Engine, TokioBackend, TokioConfig};

use super::*;

#[test]
fn transport_eof_hangs_up_login_before_sshd_loses_stdin() {
    let state = tempfile::tempdir().unwrap();
    let sshd = state.path().join("sshd");
    // Like sshd, wait for a new-session command. Its read will end with
    // ordinary EOF instead of SIGHUP if we close the server pipe first.
    std::fs::write(
        &sshd,
        r#"#!/bin/sh
setsid sh -c 'echo ready; read -r line'
echo "reaped:$?"
read -r line
"#,
    )
    .unwrap();
    std::fs::set_permissions(&sshd, std::fs::Permissions::from_mode(0o700)).unwrap();
    let config = PeerConfig::with_version(
        state.path().into(),
        vec!["alice".into()],
        Some(sshd),
        "OpenSSH_9",
    );
    let engine = Engine::new(
        RuntimeParts::new(Default::default()),
        TokioBackend::new(TokioConfig {
            worker_threads: 1,
            ..Default::default()
        })
        .unwrap(),
    )
    .unwrap();
    let clock = engine.handle();
    crate::test_support::run(engine.task_spawner(), async move {
        let sessions = Sessions::default();
        let (mut client, server) = tokio::io::duplex(4096);
        let (mut reader, mut writer) = tokio::io::split(server);
        let serve = serve_session(
            &config,
            &sessions,
            &clock,
            &[1; 32],
            &mut reader,
            &mut writer,
        );
        let disconnect = async {
            let hello = BridgeHello::new([1; 32], Some("alice".into()));
            wire::write_hello(&mut client, &hello).await.unwrap();
            let reply = wire::read_reply(&mut client).await.unwrap();
            assert!(matches!(reply, BridgeReply::Ready { .. }));
            let mut ready = [0; 6];
            client.read_exact(&mut ready).await.unwrap();
            assert_eq!(&ready, b"ready\n");
            client.shutdown().await.unwrap();
            let mut response = String::new();
            client.read_to_string(&mut response).await.unwrap();
            assert_eq!(response, format!("reaped:{}\n", 128 + libc::SIGHUP));
        };
        let (result, ()) = tokio::join!(serve, disconnect);
        result.unwrap();
    });
}
