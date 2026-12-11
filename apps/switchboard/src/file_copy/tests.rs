use std::path::Path;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::protocol::write_frame;
use swactor::runtime::RuntimeParts;
use swactor_engine::{Engine, TokioBackend, TokioConfig};

use super::*;

#[test]
fn scp_operands_are_literal_and_require_one_remote() {
    match Command::parse(
        ["./one:two", "thinkpad:/tmp/a [*]"]
            .map(str::to_owned)
            .into_iter(),
    )
    .unwrap()
    {
        Command::Put {
            source,
            target,
            path,
        } => {
            assert_eq!(source, Path::new("./one:two"));
            assert_eq!(target, "thinkpad");
            assert_eq!(path, "/tmp/a [*]");
        }
        Command::Get { .. } => panic!("copy direction reversed"),
    }
    match Command::parse(["--", "node:a:b", "-local"].map(str::to_owned).into_iter()).unwrap() {
        Command::Get {
            target,
            path,
            destination,
        } => {
            assert_eq!((target.as_str(), path.as_str()), ("node", "a:b"));
            assert_eq!(destination, Path::new("-local"));
        }
        Command::Put { .. } => panic!("copy direction reversed"),
    }
    for pair in [
        ["-r", "node:x"],
        ["node:/a", "other:/b"],
        ["a", "./b"],
        ["a", "node:"],
    ] {
        assert!(Command::parse(pair.map(str::to_owned).into_iter()).is_err());
    }
    let home = std::env::home_dir().unwrap();
    assert_eq!(files::remote_path("report").unwrap(), home.join("report"));
}

#[test]
fn receive_replaces_only_after_complete_upload_or_download() {
    let engine = Engine::new(
        RuntimeParts::new(Default::default()),
        TokioBackend::new(TokioConfig {
            worker_threads: 1,
            ..Default::default()
        })
        .unwrap(),
    )
    .unwrap();
    let blocking = engine.handle().blocking_work_sender();
    crate::test_support::run(engine.task_spawner(), async move {
        let root = tempfile::tempdir().unwrap();
        let name = "report [1].bin";
        let path = root.path().join(name);
        let data = vec![0xd4; BUFFER * 2 + 5];
        let mut complete = data.clone();
        write_frame(&mut complete, &Frame::CopyDone).await.unwrap();
        let mut extra = complete.clone();
        extra.push(1);
        let mut zero = Vec::new();
        write_frame(&mut zero, &Frame::CopyDone).await.unwrap();

        for (end, input, bytes, success) in [
            (End::Quic, &data[..BUFFER], data.len(), false),
            (End::Quic, data.as_slice(), data.len(), false),
            (End::Quic, extra.as_slice(), data.len(), false),
            (End::Local, &data[..BUFFER], data.len(), false),
            (End::Local, data.as_slice(), data.len(), false),
            (End::Quic, complete.as_slice(), data.len(), true),
            (End::Local, complete.as_slice(), data.len(), true),
            (End::Quic, &[], 0, false),
            (End::Quic, zero.as_slice(), 0, true),
        ] {
            std::fs::write(&path, b"old file").unwrap();
            let destination = Destination::open(root.path(), name, &blocking)
                .await
                .unwrap();
            let mut reader = input;
            let state = admit(bytes as u64, end, true, true).unwrap();
            let result = receive(
                destination,
                &mut reader,
                bytes as u64,
                end,
                state,
                &blocking,
                &mut Idle(None),
            )
            .await;
            assert_eq!(result.is_ok(), success);
            let (mut source, len) = files::open_source(&path, &blocking).await.unwrap();
            assert_eq!(files::basename(&path).unwrap(), name);
            let mut actual = Vec::new();
            source.read_to_end(&mut actual).await.unwrap();
            let expected: &[u8] = if !success {
                b"old file".as_slice()
            } else if bytes == 0 {
                &[]
            } else {
                &data
            };
            assert_eq!(actual, expected);
            assert_eq!(len, expected.len() as u64);
            assert_eq!(
                std::fs::read_dir(root.path()).unwrap().count(),
                1,
                "temporary file leaked"
            );
        }
        assert!(
            Destination::open(&root.path().join("missing/file"), name, &blocking)
                .await
                .is_err()
        );
        assert!(
            Destination::open(root.path(), "../escape", &blocking)
                .await
                .is_err()
        );
        #[cfg(unix)]
        {
            let link = root.path().join("link");
            std::os::unix::fs::symlink(&path, &link).unwrap();
            assert!(Destination::open(&link, name, &blocking).await.is_err());
            assert!(files::open_source(&link, &blocking).await.is_err());
            let dir_link = root.path().join("dirlink");
            std::os::unix::fs::symlink(root.path(), &dir_link).unwrap();
            assert!(
                Destination::open(&dir_link.join(""), name, &blocking)
                    .await
                    .is_err()
            );
        }
    });
}

#[test]
fn older_member_response_requests_upgrade() {
    engine_test!({
        for tag in [27, 28] {
            let mut reply = Vec::new();
            write_frame(
                &mut reply,
                &Frame::Error(format!("unknown shell frame {tag}")),
            )
            .await
            .unwrap();
            let error = response(&mut reply.as_slice()).await.unwrap_err();
            assert!(error.to_string().contains("upgrade its Switchboard daemon"));
        }
    });
}

#[test]
fn idle_copy_discards_staging_file() {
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
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("report");
        std::fs::write(&path, b"old").unwrap();
        let blocking = clock.blocking_work_sender();
        let destination = Destination::open(&path, "report", &blocking).await.unwrap();
        let (_open_sibling, mut stalled) = tokio::io::duplex(8);
        let state = admit(3, End::Quic, true, true).unwrap();
        let outcome = receive(
            destination,
            &mut stalled,
            3,
            End::Quic,
            state,
            &blocking,
            &mut Idle::new(&clock, Duration::ZERO),
        )
        .await;
        let error = outcome.expect_err("an idle transfer must fail");
        assert!(format!("{error:#}").contains("file copy idle timeout"));
        assert_eq!(std::fs::read(&path).unwrap(), b"old");
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
    });
}

fn copy_engine() -> Engine {
    Engine::new(
        RuntimeParts::new(Default::default()),
        TokioBackend::new(TokioConfig {
            worker_threads: 2,
            ..Default::default()
        })
        .unwrap(),
    )
    .unwrap()
}

const COPY_ALPN: &[u8] = b"switchboard-copy-test/1";

async fn copy_endpoint() -> iroh::Endpoint {
    iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(iroh::RelayMode::Disabled)
        .alpns(vec![COPY_ALPN.to_vec()])
        .bind()
        .await
        .expect("bind copy test endpoint")
}

fn copy_endpoint_addr(endpoint: &iroh::Endpoint) -> iroh::EndpointAddr {
    let mut address = iroh::EndpointAddr::new(endpoint.id());
    for socket in endpoint.bound_sockets() {
        let socket = if socket.ip().is_unspecified() {
            match socket.ip() {
                std::net::IpAddr::V4(_) => std::net::SocketAddr::new(
                    std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
                    socket.port(),
                ),
                std::net::IpAddr::V6(_) => std::net::SocketAddr::new(
                    std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
                    socket.port(),
                ),
            }
        } else {
            socket
        };
        address = address.with_ip_addr(socket);
    }
    address
}

type CopyPair = (
    iroh::Endpoint,
    iroh::Endpoint,
    iroh::endpoint::Connection,
    iroh::endpoint::Connection,
);

async fn copy_pair() -> CopyPair {
    let server = copy_endpoint().await;
    let client = copy_endpoint().await;
    let address = copy_endpoint_addr(&server);
    let (connecting, accepted) = tokio::join!(client.connect(address, COPY_ALPN), async {
        server.accept().await.unwrap().await.unwrap()
    },);
    (server, client, connecting.unwrap(), accepted)
}

async fn copy_bidi(
    client: &iroh::endpoint::Connection,
    server: &iroh::endpoint::Connection,
    request: &Frame,
) -> (
    iroh::endpoint::SendStream,
    iroh::endpoint::RecvStream,
    iroh::endpoint::SendStream,
    iroh::endpoint::RecvStream,
    Frame,
) {
    let (mut client_send, client_recv) = client.open_bi().await.unwrap();
    write_frame(&mut client_send, request).await.unwrap();
    let (server_send, mut server_recv) = server.accept_bi().await.unwrap();
    let received = read_frame(&mut server_recv)
        .await
        .unwrap()
        .expect("copy request frame");
    (client_send, client_recv, server_send, server_recv, received)
}

#[test]
fn serve_denies_before_any_file_effect() {
    let engine = copy_engine();
    let clock = engine.handle();
    crate::test_support::run(engine.task_spawner(), async move {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("report");
        std::fs::write(&path, b"old").unwrap();
        let (_server, _client, client, server) = copy_pair().await;
        let remote_path = path.to_string_lossy().into_owned();

        {
            let request = Frame::CopyPut {
                target: "node".to_owned(),
                path: remote_path.clone(),
                name: "report".to_owned(),
                bytes: 3,
            };
            let (_client_send, _client_recv, mut server_send, mut server_recv, request) =
                copy_bidi(&client, &server, &request).await;
            let error = serve(
                false,
                "node",
                request,
                &mut server_recv,
                &mut server_send,
                &clock,
            )
            .await
            .expect_err("unauthorized copy must be denied");
            assert!(error.to_string().contains("copy capability required"));
            assert_eq!(std::fs::read(&path).unwrap(), b"old");
        }

        {
            let request = Frame::CopyGet {
                target: "node".to_owned(),
                path: remote_path,
            };
            let (_client_send, _client_recv, mut server_send, mut server_recv, request) =
                copy_bidi(&client, &server, &request).await;
            let error = serve(
                true,
                "other",
                request,
                &mut server_recv,
                &mut server_send,
                &clock,
            )
            .await
            .expect_err("wrong-target copy must be denied");
            assert!(error.to_string().contains("targets another node"));
            assert_eq!(std::fs::read(&path).unwrap(), b"old");
            assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
        }
    });
}

#[test]
fn serve_put_and_get_move_only_complete_payloads() {
    let engine = copy_engine();
    let clock = engine.handle();
    crate::test_support::run(engine.task_spawner(), async move {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("report");
        std::fs::write(&path, b"old").unwrap();
        let data = vec![0xd7; BUFFER + 3];
        let (_server, _client, client, server) = copy_pair().await;
        let remote_path = path.to_string_lossy().into_owned();

        {
            let request = Frame::CopyPut {
                target: "node".to_owned(),
                path: remote_path.clone(),
                name: "report".to_owned(),
                bytes: data.len() as u64,
            };
            let (mut client_send, mut client_recv, mut server_send, mut server_recv, request) =
                copy_bidi(&client, &server, &request).await;
            let serving = serve(
                true,
                "node",
                request,
                &mut server_recv,
                &mut server_send,
                &clock,
            );
            let feeding = async {
                assert_eq!(
                    read_frame(&mut client_recv).await.unwrap(),
                    Some(Frame::Ready)
                );
                client_send.write_all(&data).await.unwrap();
                write_frame(&mut client_send, &Frame::CopyDone)
                    .await
                    .unwrap();
                client_send.finish().unwrap();
                assert_eq!(
                    read_frame(&mut client_recv).await.unwrap(),
                    Some(Frame::CopyDone)
                );
            };
            let (result, ()) = tokio::join!(serving, feeding);
            result.unwrap();
            assert_eq!(std::fs::read(&path).unwrap(), data);
        }

        {
            let request = Frame::CopyGet {
                target: "node".to_owned(),
                path: remote_path,
            };
            let (client_send, mut client_recv, mut server_send, mut server_recv, request) =
                copy_bidi(&client, &server, &request).await;
            let serving = serve(
                true,
                "node",
                request,
                &mut server_recv,
                &mut server_send,
                &clock,
            );
            let reading = async {
                let Some(Frame::CopyData { name, bytes }) =
                    read_frame(&mut client_recv).await.unwrap()
                else {
                    panic!("missing download header");
                };
                assert_eq!(name, "report");
                assert_eq!(bytes, data.len() as u64);
                let mut actual = vec![0; data.len()];
                client_recv.read_exact(&mut actual).await.unwrap();
                assert_eq!(actual, data);
                assert_eq!(
                    read_frame(&mut client_recv).await.unwrap(),
                    Some(Frame::CopyDone)
                );
                let mut eof = [0; 1];
                assert_eq!(
                    AsyncReadExt::read(&mut client_recv, &mut eof)
                        .await
                        .unwrap(),
                    0
                );
                drop(client_send);
            };
            let (result, ()) = tokio::join!(serving, reading);
            result.unwrap();
            assert_eq!(std::fs::read(&path).unwrap(), data);
            assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
        }
    });
}

#[test]
fn serve_abort_after_partial_body_keeps_the_old_file() {
    let engine = copy_engine();
    let clock = engine.handle();
    crate::test_support::run(engine.task_spawner(), async move {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("report");
        std::fs::write(&path, b"old").unwrap();
        let (_server, _client, client, server) = copy_pair().await;
        let request = Frame::CopyPut {
            target: "node".to_owned(),
            path: path.to_string_lossy().into_owned(),
            name: "report".to_owned(),
            bytes: 32,
        };
        let (mut client_send, mut client_recv, mut server_send, mut server_recv, request) =
            copy_bidi(&client, &server, &request).await;
        let serving = serve(
            true,
            "node",
            request,
            &mut server_recv,
            &mut server_send,
            &clock,
        );
        let feeding = async {
            assert_eq!(
                read_frame(&mut client_recv).await.unwrap(),
                Some(Frame::Ready)
            );
            client_send.write_all(&[0xaa; 8]).await.unwrap();
            client_send.reset(1u32.into()).unwrap();
        };
        let (result, ()) = tokio::join!(serving, feeding);
        assert!(result.is_err(), "an aborted upload must not publish");
        assert_eq!(std::fs::read(&path).unwrap(), b"old");
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
    });
}

#[test]
fn relay_put_and_get_round_trip_local_copy_clients() {
    let engine = copy_engine();
    let clock = engine.handle();
    crate::test_support::run(engine.task_spawner(), async move {
        let data = vec![0x5a; 64];
        let remote_path = "/tmp/report".to_owned();
        let (_server, _client, client, server) = copy_pair().await;

        // Upload through the CLI relay: local client -> relay -> member.
        {
            let (mut relay_send, mut relay_recv) = server.open_bi().await.unwrap();
            let (mut relay_local, mut cli) = tokio::io::duplex(256);
            let mut raw_download = false;
            let request = Frame::CopyPut {
                target: "node".to_owned(),
                path: remote_path.clone(),
                name: "report".to_owned(),
                bytes: data.len() as u64,
            };
            let relaying = relay(
                &mut relay_local,
                &mut relay_recv,
                &mut relay_send,
                request,
                &mut raw_download,
                &clock,
            );
            let cli_side = async {
                assert_eq!(read_frame(&mut cli).await.unwrap(), Some(Frame::Ready));
                cli.write_all(&data).await.unwrap();
                write_frame(&mut cli, &Frame::CopyDone).await.unwrap();
                assert_eq!(read_frame(&mut cli).await.unwrap(), Some(Frame::CopyDone));
            };
            let member = async {
                let (mut member_send, mut member_recv) = client.accept_bi().await.unwrap();
                assert!(matches!(
                    read_frame(&mut member_recv).await.unwrap(),
                    Some(Frame::CopyPut { .. })
                ));
                write_frame(&mut member_send, &Frame::Ready).await.unwrap();
                let mut actual = vec![0; data.len()];
                member_recv.read_exact(&mut actual).await.unwrap();
                assert_eq!(actual, data);
                assert_eq!(
                    read_frame(&mut member_recv).await.unwrap(),
                    Some(Frame::CopyDone)
                );
                write_frame(&mut member_send, &Frame::CopyDone)
                    .await
                    .unwrap();
            };
            let (result, (), ()) = tokio::join!(relaying, cli_side, member);
            result.unwrap();
            assert!(!raw_download);
        }

        // Download through the CLI relay: member -> relay -> local client.
        {
            let (mut relay_send, mut relay_recv) = server.open_bi().await.unwrap();
            let (mut relay_local, mut cli) = tokio::io::duplex(256);
            let mut raw_download = false;
            let request = Frame::CopyGet {
                target: "node".to_owned(),
                path: remote_path,
            };
            let relaying = relay(
                &mut relay_local,
                &mut relay_recv,
                &mut relay_send,
                request,
                &mut raw_download,
                &clock,
            );
            let cli_side = async {
                let Some(Frame::CopyData { name, bytes }) = read_frame(&mut cli).await.unwrap()
                else {
                    panic!("missing download header");
                };
                assert_eq!(name, "report");
                assert_eq!(bytes, data.len() as u64);
                let mut actual = vec![0; data.len()];
                cli.read_exact(&mut actual).await.unwrap();
                assert_eq!(actual, data);
                assert_eq!(read_frame(&mut cli).await.unwrap(), Some(Frame::CopyDone));
            };
            let member = async {
                let (mut member_send, mut member_recv) = client.accept_bi().await.unwrap();
                assert!(matches!(
                    read_frame(&mut member_recv).await.unwrap(),
                    Some(Frame::CopyGet { .. })
                ));
                write_frame(
                    &mut member_send,
                    &Frame::CopyData {
                        name: "report".to_owned(),
                        bytes: data.len() as u64,
                    },
                )
                .await
                .unwrap();
                member_send.write_all(&data).await.unwrap();
                write_frame(&mut member_send, &Frame::CopyDone)
                    .await
                    .unwrap();
                member_send.finish().unwrap();
            };
            let (result, (), ()) = tokio::join!(relaying, cli_side, member);
            result.unwrap();
            assert!(raw_download);
        }
    });
}

#[test]
fn relay_rejects_invalid_member_response_and_client_disconnect() {
    let engine = copy_engine();
    let clock = engine.handle();
    crate::test_support::run(engine.task_spawner(), async move {
        let (_server, _client, client, server) = copy_pair().await;

        {
            let (mut relay_send, mut relay_recv) = server.open_bi().await.unwrap();
            let (mut relay_local, _cli) = tokio::io::duplex(256);
            let mut raw_download = false;
            let request = Frame::CopyGet {
                target: "node".to_owned(),
                path: "/tmp/report".to_owned(),
            };
            let relaying = relay(
                &mut relay_local,
                &mut relay_recv,
                &mut relay_send,
                request,
                &mut raw_download,
                &clock,
            );
            let member = async {
                let (mut member_send, mut member_recv) = client.accept_bi().await.unwrap();
                assert_eq!(
                    read_frame(&mut member_recv).await.unwrap(),
                    Some(Frame::CopyGet {
                        target: "node".to_owned(),
                        path: "/tmp/report".to_owned(),
                    })
                );
                write_frame(&mut member_send, &Frame::Error("denied".to_owned()))
                    .await
                    .unwrap();
            };
            let (result, ()) = tokio::join!(relaying, member);
            let error = result.expect_err("an error response must fail the relay");
            assert!(error.to_string().contains("denied"), "{error:#}");
        }

        {
            let (mut relay_send, mut relay_recv) = server.open_bi().await.unwrap();
            let (mut relay_local, cli) = tokio::io::duplex(256);
            drop(cli);
            let mut raw_download = false;
            let request = Frame::CopyGet {
                target: "node".to_owned(),
                path: "/tmp/report".to_owned(),
            };
            let relaying = relay(
                &mut relay_local,
                &mut relay_recv,
                &mut relay_send,
                request,
                &mut raw_download,
                &clock,
            );
            let member = async {
                let (mut _member_send, mut member_recv) = client.accept_bi().await.unwrap();
                assert!(matches!(
                    read_frame(&mut member_recv).await.unwrap(),
                    Some(Frame::CopyGet { .. })
                ));
            };
            let (result, ()) = tokio::join!(relaying, member);
            let error = result.expect_err("a disconnected client must fail the relay");
            assert!(error.to_string().contains("disconnected"), "{error:#}");
        }
    });
}

#[test]
fn response_and_ack_error_paths_are_reported() {
    let engine = copy_engine();
    crate::test_support::run(engine.task_spawner(), async move {
        let mut reply = Vec::new();
        write_frame(&mut reply, &Frame::Error("member failed".to_owned()))
            .await
            .unwrap();
        let error = response(&mut reply.as_slice()).await.unwrap_err();
        assert!(error.to_string().contains("member failed"));
        let mut empty: &[u8] = &[];
        assert!(
            response(&mut empty)
                .await
                .unwrap_err()
                .to_string()
                .contains("disconnected")
        );

        let mut ack = Vec::new();
        write_frame(&mut ack, &Frame::CopyDone).await.unwrap();
        upload_ack(&mut ack.as_slice(), &mut Idle(None))
            .await
            .unwrap();
        let mut error = Vec::new();
        write_frame(&mut error, &Frame::Error("publish failed".to_owned()))
            .await
            .unwrap();
        assert!(
            upload_ack(&mut error.as_slice(), &mut Idle(None))
                .await
                .unwrap_err()
                .to_string()
                .contains("publish failed")
        );
        let mut wrong = Vec::new();
        write_frame(&mut wrong, &Frame::Ready).await.unwrap();
        assert!(
            upload_ack(&mut wrong.as_slice(), &mut Idle(None))
                .await
                .unwrap_err()
                .to_string()
                .contains("upload acknowledgment missing")
        );
        let mut empty: &[u8] = &[];
        assert!(
            upload_ack(&mut empty, &mut Idle(None))
                .await
                .unwrap_err()
                .to_string()
                .contains("upload acknowledgment missing")
        );
    });
}

#[test]
fn copy_admission_requires_capability_and_exact_target() {
    assert!(admit(3, End::Quic, false, true).is_err());
    assert!(admit(3, End::Quic, true, false).is_err());
    assert!(admit(3, End::Quic, true, true).is_ok());
    assert!(admit(3, End::Local, true, true).is_ok());
}

#[test]
fn command_parse_rejects_malformed_operands() {
    for args in [
        vec![],
        vec!["-r", "node:x"],
        vec!["source", "node:x", "extra"],
        vec!["", "node:x"],
        vec!["source", ""],
        vec!["one:a", "two:b"],
        vec!["local", "other-local"],
        vec![":path", "node:x"],
        vec!["node:", "local"],
    ] {
        let args: Vec<String> = args.into_iter().map(str::to_owned).collect();
        assert!(
            Command::parse(args.clone().into_iter()).is_err(),
            "accepted {args:?}"
        );
    }
    assert!(matches!(
        Command::parse(["source", "node:path"].map(str::to_owned).into_iter()).unwrap(),
        Command::Put { .. }
    ));
    assert!(matches!(
        Command::parse(["node:path", "destination"].map(str::to_owned).into_iter()).unwrap(),
        Command::Get { .. }
    ));
}

#[test]
fn idle_progress_extends_the_deadline() {
    let engine = copy_engine();
    let clock = engine.handle();
    crate::test_support::run(engine.task_spawner(), async move {
        // An already-expired timer must not abort when a previous completed step
        // moved the deadline ahead of now; the watchdog re-arms for the remainder.
        let mut idle = Idle::new(&clock, Duration::ZERO);
        if let Some(watchdog) = &mut idle.0 {
            watchdog.deadline = clock.now() + Duration::from_secs(60);
        }
        idle.wait(async { Ok::<(), anyhow::Error>(()) })
            .await
            .expect("progress must extend the deadline");
    });
}
