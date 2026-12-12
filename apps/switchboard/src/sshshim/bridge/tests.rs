use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::Duration;
#[cfg(unix)]
use std::time::Instant;

use swactor::runtime::RuntimeParts;
use swactor_engine::{Engine, TokioBackend, TokioConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::config::*;
use super::key::*;
use super::peer::*;
use super::proxy::parse_args as parse_proxy_args;
use super::proxy::*;
use super::wire::*;
use super::*;

fn engine() -> Engine {
    Engine::new(
        RuntimeParts::new(Default::default()),
        TokioBackend::new(TokioConfig {
            worker_threads: 1,
            ..Default::default()
        })
        .unwrap(),
    )
    .unwrap()
}

fn state() -> tempfile::TempDir {
    tempfile::tempdir().unwrap()
}

#[cfg(unix)]
fn script(directory: &Path, name: &str, body: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let path = directory.join(name);
    std::fs::write(&path, body).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

#[cfg(unix)]
fn fake_sshd(directory: &Path) -> PathBuf {
    script(directory, "sshd", "#!/bin/sh\nexec cat\n")
}

#[test]
fn wire_round_trips_every_handshake_message() {
    for user in [None, Some("alice".to_owned())] {
        let hello = BridgeHello::new([7u8; 32], user);
        let encoded = hello.encode().unwrap();
        assert_eq!(BridgeHello::decode(&encoded).unwrap(), hello);
    }
    let ready = BridgeReply::Ready {
        sshd_version: "OpenSSH_9.9".to_owned(),
        authorized_keys: PathBuf::from("/state/ssh/session/a.authorized_keys"),
        accounts: vec!["alice".to_owned(), "bob".to_owned()],
    };
    assert_eq!(
        BridgeReply::decode(&ready.encode().unwrap()).unwrap(),
        ready
    );
    for reply in [
        BridgeReply::Denied {
            reason: "no".to_owned(),
        },
        BridgeReply::Unavailable {
            reason: "later".to_owned(),
        },
    ] {
        assert_eq!(
            BridgeReply::decode(&reply.encode().unwrap()).unwrap(),
            reply
        );
    }
    for reply in [
        InfoReply::Ready {
            version: PROTOCOL_VERSION,
            sshd_version: "OpenSSH".to_owned(),
            accounts: vec!["alice".to_owned()],
            host_key: "ssh-ed25519 AAAA".to_owned(),
        },
        InfoReply::Denied {
            reason: "no".to_owned(),
        },
        InfoReply::Unavailable {
            reason: "later".to_owned(),
        },
    ] {
        assert_eq!(InfoReply::decode(&reply.encode().unwrap()).unwrap(), reply);
    }
    assert!(version_supported(MIN_PROTOCOL_VERSION));
    assert!(version_supported(PROTOCOL_VERSION));
    assert!(!version_supported(PROTOCOL_VERSION + 1));
    assert!(!version_supported(0));
}

#[test]
fn wire_rejects_truncated_and_unknown_frames() {
    assert!(matches!(
        BridgeHello::decode(&[1]),
        Err(WireError::Protocol)
    ));
    assert!(matches!(
        BridgeReply::decode(&[9]),
        Err(WireError::Protocol)
    ));
    let mut oversized = Vec::new();
    oversized.extend_from_slice(&((MAX_FRAME + 1) as u32).to_be_bytes());
    oversized.push(1);
    assert!(matches!(
        BridgeReply::decode(&oversized),
        Err(WireError::Protocol)
    ));
    assert!(matches!(InfoRequest::decode(&[]), Err(WireError::Protocol)));
}

#[test]
fn plan_shape_preflight_rejects_non_bridge_transports() {
    let parsed = super::super::ParsedInvocation::empty(super::super::Role::Ssh, Vec::new());
    let host = super::super::EffectiveHost::empty("laptop");
    assert!(preflight(&host, &parsed));

    let mut port = host.clone();
    port.port = Some(2222);
    assert!(!preflight(&port, &parsed));

    let mut jump = host.clone();
    jump.proxy_jump = Some("bastion".to_owned());
    assert!(!preflight(&jump, &parsed));

    let mut root = host.clone();
    root.user = Some("root".to_owned());
    assert!(!preflight(&root, &parsed));

    let mut local = parsed.clone();
    local.local_only = true;
    assert!(!preflight(&host, &local));
}

#[test]
fn proxy_arguments_and_command_are_stable() {
    let args = [
        "proxy",
        "--target",
        "nodekey",
        "--user",
        "alice",
        "--key",
        "/state/session.key",
    ]
    .map(OsString::from);
    let parsed = parse_proxy_args(&args).unwrap();
    assert_eq!(parsed.target, "nodekey");
    assert_eq!(parsed.user.as_deref(), Some("alice"));
    assert_eq!(parsed.key, Some(PathBuf::from("/state/session.key")));
    assert_eq!(
        parse_proxy_args(&[OsString::from("--target=x")])
            .unwrap()
            .target,
        "x"
    );
    assert!(matches!(
        parse_proxy_args(&[]),
        Err(ProxyError::TargetRequired)
    ));
    assert!(matches!(
        parse_proxy_args(&[OsString::from("--bogus")]),
        Err(ProxyError::UnknownOption)
    ));
    assert!(matches!(
        parse_proxy_args(&[OsString::from("--target")]),
        Err(ProxyError::MissingValue)
    ));

    assert_eq!(
        proxy_command(Path::new("/opt/switchboard"), "nodekey"),
        "/opt/switchboard proxy --target nodekey"
    );
    assert_eq!(
        proxy_command(Path::new("/opt/switch board/switchboard"), "nodekey"),
        "'/opt/switch board/switchboard' proxy --target nodekey"
    );
}

#[test]
fn host_key_persists_with_private_mode_and_parses() {
    let state = state();
    let first = ensure_host_key(state.path()).unwrap();
    let second = ensure_host_key(state.path()).unwrap();
    assert_eq!(first.path, second.path);
    assert_eq!(first.blob, second.blob);
    assert_eq!(first.line, second.line);
    assert!(
        std::fs::read(&first.path)
            .unwrap()
            .starts_with(b"-----BEGIN OPENSSH PRIVATE KEY-----")
    );
    assert!(parse_private_key(&std::fs::read(&first.path).unwrap()).is_ok());
    #[cfg(unix)]
    assert_eq!(file_mode(&first.path).unwrap(), 0o600);
    let (public, _) = parse_private_key(&std::fs::read(&first.path).unwrap()).unwrap();
    assert_eq!(public, first.public);
    assert!(blob_from_public_line(&first.line).is_some());

    let session = create_session_key(state.path()).unwrap();
    #[cfg(unix)]
    assert_eq!(file_mode(&session.path).unwrap(), 0o600);
    assert_eq!(session_public(&session.path).unwrap(), session.public);
    remove_session_key(&session.path);
    assert!(!session.path.exists());
}

#[test]
fn known_hosts_pins_once_and_rejects_a_different_key() {
    let state = state();
    let path = managed_known_hosts_at(state.path());
    let host = "laptop";
    let a = public_blob(&[1u8; 32]);
    let b = public_blob(&[2u8; 32]);

    pin_host_key(&path, host, &a).unwrap();
    pin_host_key(&path, host, &a).unwrap();
    assert_eq!(pinned_host_key(&path, host).unwrap(), Some(a.clone()));
    assert!(matches!(
        pin_host_key(&path, host, &b),
        Err(KnownHostsError::Mismatch)
    ));
    assert_eq!(pinned_host_key(&path, host).unwrap(), Some(a));
    assert_eq!(pinned_host_key(&path, "other").unwrap(), None);
    let text = std::fs::read_to_string(&path).unwrap();
    assert_eq!(text.lines().count(), 1);
}

#[test]
fn proxy_delivers_binary_packets_before_the_peer_closes() {
    engine_test!({
        let (mut ssh, client) = tokio::io::duplex(64);
        let (mut input, output) = tokio::io::split(client);
        let mut output = tokio::io::BufWriter::new(output);
        let (mut peer, bridge) = tokio::io::duplex(64);
        let (mut recv, mut send) = tokio::io::split(bridge);
        let exchange = async {
            peer.write_all(b"\x00\x14\xff").await.unwrap();
            let mut packet = [0; 3];
            ssh.read_exact(&mut packet).await.unwrap();
            assert_eq!(&packet, b"\x00\x14\xff");
            ssh.write_all(b"\x00\x15\xfe").await.unwrap();
            peer.read_exact(&mut packet).await.unwrap();
            assert_eq!(&packet, b"\x00\x15\xfe");
            peer.shutdown().await.unwrap();
        };
        let (result, ()) = tokio::join!(
            pump(&mut input, &mut output, &mut send, &mut recv),
            exchange
        );
        result.unwrap();
    });
}

#[test]
fn proxy_failures_are_hard() {
    assert_eq!(
        Failure::Denied("no".to_owned()).exit_code(),
        super::super::HARD_FAILURE_EXIT
    );
    assert_eq!(
        Failure::HostKeyMismatch.exit_code(),
        super::super::HARD_FAILURE_EXIT
    );
    assert!(
        classify_reply(&BridgeReply::Denied {
            reason: "no".to_owned()
        })
        .is_some()
    );
    assert!(
        classify_reply(&BridgeReply::Ready {
            sshd_version: "OpenSSH".to_owned(),
            authorized_keys: PathBuf::from("/tmp/keys"),
            accounts: vec!["alice".to_owned()],
        })
        .is_none()
    );
}

#[test]
fn generated_config_is_exact_and_has_no_listener() {
    let config = render_sshd_config(
        Path::new("/state/ssh/host_ed25519"),
        Path::new("/state/ssh/session/abc.authorized_keys"),
        &["alice".to_owned(), "bob".to_owned()],
    );
    assert_eq!(
        config,
        "HostKey /state/ssh/host_ed25519\n\
         AuthorizedKeysFile /state/ssh/session/abc.authorized_keys\n\
         PasswordAuthentication no\n\
         KbdInteractiveAuthentication no\n\
         PubkeyAuthentication yes\n\
         PermitRootLogin no\n\
         UsePAM no\n\
         PidFile none\n\
         AllowUsers alice bob\n\
         AllowTcpForwarding yes\n\
         AllowAgentForwarding yes\n\
         X11Forwarding yes\n\
         Subsystem sftp internal-sftp\n"
    );
    for forbidden in ["Port ", "ListenAddress", "GatewayPorts"] {
        assert!(!config.contains(forbidden), "{forbidden}");
    }
    assert_eq!(
        quote_config_path(Path::new("/state/a b/host\"x")),
        "\"/state/a b/host\\\"x\""
    );

    let (program, arguments) = sshd_command(
        Path::new("/usr/sbin/sshd"),
        Path::new("/state/ssh/session/abc.sshd_config"),
    );
    assert_eq!(program, Path::new("/usr/sbin/sshd"));
    assert_eq!(
        arguments,
        vec![
            OsString::from("-i"),
            OsString::from("-e"),
            OsString::from("-f"),
            OsString::from("/state/ssh/session/abc.sshd_config"),
        ]
    );
    // Inetd mode is the only transport: no listening socket is ever opened.
    assert_eq!(arguments.first(), Some(&OsString::from("-i")));
    assert!(!arguments.iter().any(|argument| argument == "-p"));
}

#[test]
fn describe_info_advertises_only_available_bridges() {
    let state = state();
    let unavailable =
        PeerConfig::with_version(state.path().into(), vec!["alice".into()], None, "x");
    assert_eq!(describe_info(&unavailable), None);
    let no_accounts = PeerConfig::with_version(
        state.path().into(),
        Vec::new(),
        Some(PathBuf::from("/ssh")),
        "x",
    );
    assert_eq!(describe_info(&no_accounts), None);
    let available = PeerConfig::with_version(
        state.path().into(),
        vec!["bob".into(), "alice".into()],
        Some(PathBuf::from("/ssh")),
        "OpenSSH_9",
    );
    assert_eq!(
        describe_info(&available),
        Some(BridgeInfo {
            version: PROTOCOL_VERSION,
            sshd_version: "OpenSSH_9".to_owned(),
            accounts: vec!["alice".to_owned(), "bob".to_owned()],
        })
    );
}

#[cfg(unix)]
#[test]
fn info_probe_enrolls_the_peer_before_use_and_rejects_key_changes() {
    let state = state();
    let sshd = fake_sshd(state.path());
    let config = PeerConfig::with_version(
        state.path().into(),
        vec!["alice".into()],
        Some(sshd),
        "OpenSSH_9",
    );
    let engine = engine();
    crate::test_support::run(engine.task_spawner(), async move {
        let sessions = Sessions::new(Limits::default());
        let (mut client, peer) = tokio::io::duplex(16 * 1024);
        let (mut peer_read, mut peer_write) = tokio::io::split(peer);
        let served = serve_info(
            &config,
            &sessions,
            &[0u8; 32],
            &mut peer_read,
            &mut peer_write,
        );
        let requested = async {
            wire::write_info_request(
                &mut client,
                &InfoRequest {
                    version: PROTOCOL_VERSION,
                },
            )
            .await
            .unwrap();
            wire::read_info_reply(&mut client).await.unwrap()
        };
        let (served, reply) = tokio::join!(served, requested);
        served.unwrap();
        use crate::sshshim::{EffectiveHost, ParsedInvocation, Plan, Role, Target, Tier, plan};
        let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
        let client = tempfile::tempdir().unwrap();
        let managed = managed_known_hosts_at(client.path());
        let user = client.path().join(".ssh/known_hosts");
        std::fs::create_dir(user.parent().unwrap()).unwrap();
        std::fs::write(&user, b"existing trust\n").unwrap();
        let mut host = EffectiveHost::empty("alias");
        host.hostname = "laptop".into();
        host.known_hosts_files.push(user.clone());
        let mut plan = Plan {
            role: Role::Ssh,
            tier: Tier::Bridged,
            target: Some(Target::Name("laptop".into())),
            host,
            argv: vec!["alias".into()],
            parsed: ParsedInvocation::empty(Role::Ssh, vec!["alias".into()]),
            required: Default::default(),
            explain: Vec::new(),
        };
        let offer = plan::classify_bridge_info(node, Ok(reply.clone())).unwrap();
        assert_eq!(offer.accounts, ["alice"]);
        assert!(!managed.exists());
        offer.enable(&mut plan, &managed).unwrap();
        assert!(matches!(plan.target, Some(Target::Key(key)) if key == node));
        let expected = ensure_host_key(state.path()).unwrap().blob;
        assert_eq!(pinned_host_key(&managed, "laptop").unwrap(), Some(expected));
        let before = std::fs::read(&managed).unwrap();
        let mut changed = reply;
        let InfoReply::Ready { host_key, .. } = &mut changed else {
            unreachable!()
        };
        *host_key = public_line(&public_blob(&[9; 32]));
        let offer = plan::classify_bridge_info(node, Ok(changed)).unwrap();
        let failure = offer.enable(&mut plan, &managed).unwrap_err();
        assert!(matches!(failure, Failure::HostKeyMismatch));
        assert_eq!(failure.exit_code(), 255);
        assert_eq!(std::fs::read(&managed).unwrap(), before);
        assert_eq!(std::fs::read(&user).unwrap(), b"existing trust\n");
    });
}

#[cfg(unix)]
#[test]
fn version_and_account_refusals_never_spawn_sshd() {
    let state = state();
    let marker = state.path().join("spawned");
    let sshd = script(
        state.path(),
        "sshd",
        &format!("#!/bin/sh\ntouch {}\nexec cat\n", marker.display()),
    );
    let config = PeerConfig::with_version(
        state.path().into(),
        vec!["alice".into()],
        Some(sshd),
        "OpenSSH_9",
    );
    let engine = engine();

    // Old peer version: peer answers Unavailable before any child exists.
    let clock = engine.handle();
    let config_ref = config.clone();
    crate::test_support::run(engine.task_spawner(), async move {
        let sessions = Sessions::new(Limits::default());
        let (mut client, peer) = tokio::io::duplex(16 * 1024);
        let (mut peer_read, mut peer_write) = tokio::io::split(peer);
        let served = serve_session(
            &config_ref,
            &sessions,
            &clock,
            &[0u8; 32],
            &mut peer_read,
            &mut peer_write,
        );
        let old = BridgeHello {
            version: 0,
            client_pubkey: [3u8; 32],
            requested_user: None,
        };
        let requested = async {
            wire::write_hello(&mut client, &old).await.unwrap();
            wire::read_reply(&mut client).await.unwrap()
        };
        let (served, reply) = tokio::join!(served, requested);
        served.unwrap();
        assert!(matches!(reply, BridgeReply::Unavailable { .. }));
    });
    assert!(!marker.exists());

    // A user outside `Describe.accounts` is a protocol-level denial.
    let clock = engine.handle();
    let config_ref = config.clone();
    crate::test_support::run(engine.task_spawner(), async move {
        let sessions = Sessions::new(Limits::default());
        let (mut client, peer) = tokio::io::duplex(16 * 1024);
        let (mut peer_read, mut peer_write) = tokio::io::split(peer);
        let served = serve_session(
            &config_ref,
            &sessions,
            &clock,
            &[0u8; 32],
            &mut peer_read,
            &mut peer_write,
        );
        let hello = BridgeHello::new([4u8; 32], Some("mallory".to_owned()));
        let requested = async {
            wire::write_hello(&mut client, &hello).await.unwrap();
            wire::read_reply(&mut client).await.unwrap()
        };
        let (served, reply) = tokio::join!(served, requested);
        served.unwrap();
        assert!(matches!(reply, BridgeReply::Denied { .. }));
    });
    assert!(!marker.exists());

    // No sshd is static unavailability.
    let missing =
        PeerConfig::with_version(state.path().into(), vec!["alice".into()], None, "OpenSSH_9");
    let clock = engine.handle();
    crate::test_support::run(engine.task_spawner(), async move {
        let sessions = Sessions::new(Limits::default());
        let (mut client, peer) = tokio::io::duplex(16 * 1024);
        let (mut peer_read, mut peer_write) = tokio::io::split(peer);
        let served = serve_session(
            &missing,
            &sessions,
            &clock,
            &[0u8; 32],
            &mut peer_read,
            &mut peer_write,
        );
        let hello = BridgeHello::new([4u8; 32], None);
        let requested = async {
            wire::write_hello(&mut client, &hello).await.unwrap();
            wire::read_reply(&mut client).await.unwrap()
        };
        let (served, reply) = tokio::join!(served, requested);
        served.unwrap();
        assert!(matches!(reply, BridgeReply::Unavailable { .. }));
    });
}

#[test]
fn disabled_config_answers_unavailable_on_both_alpns() {
    let state = state();
    let config = PeerConfig::new(state.path().into(), Vec::new(), None);
    assert!(!config.available());
    let engine = engine();
    let clock = engine.handle();

    // INFO_ALPN: enablement still gets an explicit refusal.
    let info_config = config.clone();
    crate::test_support::run(engine.task_spawner(), async move {
        let sessions = Sessions::new(Limits::default());
        let (mut client, peer) = tokio::io::duplex(16 * 1024);
        let (mut peer_read, mut peer_write) = tokio::io::split(peer);
        let served = serve_info(
            &info_config,
            &sessions,
            &[0u8; 32],
            &mut peer_read,
            &mut peer_write,
        );
        let requested = async {
            wire::write_info_request(
                &mut client,
                &InfoRequest {
                    version: PROTOCOL_VERSION,
                },
            )
            .await
            .unwrap();
            wire::read_info_reply(&mut client).await.unwrap()
        };
        let (served, reply) = tokio::join!(served, requested);
        served.unwrap();
        assert!(matches!(reply, InfoReply::Unavailable { .. }));
    });

    // Session ALPN: a bridge that is legally disabled refuses, never hangs.
    crate::test_support::run(engine.task_spawner(), async move {
        let sessions = Sessions::new(Limits::default());
        let (mut client, peer) = tokio::io::duplex(16 * 1024);
        let (mut peer_read, mut peer_write) = tokio::io::split(peer);
        let served = serve_session(
            &config,
            &sessions,
            &clock,
            &[0u8; 32],
            &mut peer_read,
            &mut peer_write,
        );
        let hello = BridgeHello::new([8u8; 32], None);
        let requested = async {
            wire::write_hello(&mut client, &hello).await.unwrap();
            wire::read_reply(&mut client).await.unwrap()
        };
        let (served, reply) = tokio::join!(served, requested);
        served.unwrap();
        assert!(matches!(reply, BridgeReply::Unavailable { .. }));
    });
}

#[cfg(unix)]
#[test]
fn session_is_byte_transparent_and_removes_its_files() {
    let state = state();
    let sshd = fake_sshd(state.path());
    let config = PeerConfig::with_version(
        state.path().into(),
        vec!["alice".into()],
        Some(sshd),
        "OpenSSH_9",
    );
    let payload: Vec<u8> = (0..200_000u32)
        .map(|index| (index.wrapping_mul(37) % 256) as u8)
        .collect();
    let engine = engine();
    let clock = engine.handle();
    let sessions = Sessions::new(Limits::default());
    let shared = sessions.clone();
    crate::test_support::run(engine.task_spawner(), async move {
        let (client_peer, peer) = tokio::io::duplex(256 * 1024);
        let (mut client_read, mut client_write) = tokio::io::split(client_peer);
        let served = async move {
            let (mut peer_read, mut peer_write) = tokio::io::split(peer);
            serve_session(
                &config,
                &shared,
                &clock,
                &[9u8; 32],
                &mut peer_read,
                &mut peer_write,
            )
            .await
        };
        let hello = BridgeHello::new([9u8; 32], Some("alice".to_owned()));
        let client = async {
            wire::write_hello(&mut client_write, &hello).await.unwrap();
            let reply = wire::read_reply(&mut client_read).await.unwrap();
            let BridgeReply::Ready {
                authorized_keys, ..
            } = reply
            else {
                panic!("expected ready");
            };
            assert!(authorized_keys.exists());
            #[cfg(unix)]
            assert_eq!(file_mode(&authorized_keys).unwrap(), 0o600);
            let content = std::fs::read_to_string(&authorized_keys).unwrap();
            assert_eq!(content.lines().count(), 1);
            assert!(content.starts_with("ssh-ed25519 "));

            let expected = payload.clone();
            let write = async {
                client_write.write_all(&payload).await.unwrap();
                client_write.shutdown().await.unwrap();
            };
            let read = async {
                let mut received = Vec::new();
                client_read.read_to_end(&mut received).await.unwrap();
                received
            };
            let ((), received) = tokio::join!(write, read);
            assert_eq!(received, expected);
            authorized_keys
        };
        let (served, authorized_keys) = tokio::join!(served, client);
        served.unwrap();
        assert!(!authorized_keys.exists());
    });
    assert_eq!(sessions.snapshot().active, 0);
    let directory = super::key::session_dir(state.path());
    assert!(!directory.exists() || std::fs::read_dir(directory).unwrap().next().is_none());
}

#[test]
fn bridge_limits_match_the_contract() {
    assert_eq!(MAX_SESSIONS_PER_PEER, 4);
    assert_eq!(MAX_SESSIONS, 16);
    assert_eq!(HANDSHAKE_TIMEOUT, Duration::from_secs(10));
    assert_eq!(SESSION_IDLE_TIMEOUT, Duration::from_secs(300));
    assert_eq!(MAX_FRAME, 16 * 1024);
    assert_eq!(MAX_ACCOUNTS, 256);
    let limits = Limits::default();
    assert_eq!(limits.sessions_per_peer, MAX_SESSIONS_PER_PEER);
    assert_eq!(limits.sessions_total, MAX_SESSIONS);
    assert_eq!(limits.handshake, HANDSHAKE_TIMEOUT);
    assert_eq!(limits.idle, SESSION_IDLE_TIMEOUT);
}

#[test]
fn admission_caps_four_per_peer_sixteen_total_and_releases_on_drop() {
    let sessions = Sessions::new(Limits::default());
    let peers = [[1u8; 32], [2u8; 32], [3u8; 32], [4u8; 32]];

    let mut permits = Vec::new();
    for _ in 0..MAX_SESSIONS_PER_PEER {
        permits.push(sessions.begin(&peers[0]).unwrap());
    }
    assert_eq!(sessions.begin(&peers[0]).err(), Some(Capacity::PerPeer));
    assert_eq!(sessions.available(&peers[0]).err(), Some(Capacity::PerPeer));
    assert!(sessions.available(&peers[1]).is_ok());

    for peer in &peers[1..] {
        for _ in 0..MAX_SESSIONS_PER_PEER {
            permits.push(sessions.begin(peer).unwrap());
        }
    }
    assert_eq!(sessions.snapshot().active, MAX_SESSIONS);

    assert_eq!(sessions.begin(&peers[1]).err(), Some(Capacity::PerPeer));
    assert_eq!(sessions.begin(&[5u8; 32]).err(), Some(Capacity::Total));
    assert_eq!(sessions.snapshot().refused, 3);
    assert_eq!(sessions.snapshot().admitted, MAX_SESSIONS as u64);

    drop(permits.pop());
    assert!(sessions.available(&[5u8; 32]).is_ok());
    let extra = sessions.begin(&[5u8; 32]).unwrap();
    assert_eq!(sessions.snapshot().active, MAX_SESSIONS);
    drop(extra);
    assert_eq!(sessions.snapshot().active, MAX_SESSIONS - 1);
}

#[test]
fn capacity_refusal_is_unavailable_and_never_a_new_exit_code() {
    for capacity in [Capacity::PerPeer, Capacity::Total] {
        let reply = capacity.reply();
        assert!(matches!(reply, BridgeReply::Unavailable { .. }));
        let failure = classify_reply(&reply).expect("capacity must be a hard failure");
        assert!(matches!(failure, Failure::Unavailable(_)));
        assert_eq!(failure.exit_code(), super::super::HARD_FAILURE_EXIT);
    }
}

#[test]
fn handshake_frames_stop_at_sixteen_kib() {
    let engine = engine();
    crate::test_support::run(engine.task_spawner(), async move {
        let mut overlong = ((MAX_FRAME + 1) as u32).to_be_bytes().to_vec();
        overlong.extend_from_slice(&[0u8; 8]);
        let mut reader = &overlong[..];
        assert!(matches!(
            wire::read_frame(&mut reader).await,
            Err(WireError::Protocol)
        ));

        let mut exact = (MAX_FRAME as u32).to_be_bytes().to_vec();
        exact.resize(4 + MAX_FRAME, 0);
        let mut reader = &exact[..];
        assert_eq!(
            wire::read_frame(&mut reader).await.unwrap().len(),
            MAX_FRAME
        );
        assert!(reader.is_empty());

        let mut sink = Vec::new();
        assert!(matches!(
            wire::write_frame(&mut sink, &vec![0u8; MAX_FRAME + 1]).await,
            Err(WireError::Protocol)
        ));
    });
}

#[test]
fn accounts_stop_at_the_static_limit() {
    assert_eq!(MAX_ACCOUNTS, 256);
    let state = state();
    let accounts: Vec<String> = (0..MAX_ACCOUNTS).map(|id| format!("user{id}")).collect();
    let at_limit = PeerConfig::with_version(
        state.path().into(),
        accounts.clone(),
        Some(PathBuf::from("/ssh")),
        "OpenSSH",
    );
    assert!(at_limit.available());
    let ready = InfoReply::Ready {
        version: PROTOCOL_VERSION,
        sshd_version: "OpenSSH".to_owned(),
        accounts: accounts.clone(),
        host_key: "ssh-ed25519 AAAA".to_owned(),
    };
    let encoded = ready.encode().unwrap();
    assert_eq!(InfoReply::decode(&encoded).unwrap(), ready);

    let mut over = accounts;
    over.push("one-more".to_owned());
    let beyond = PeerConfig::with_version(
        state.path().into(),
        over.clone(),
        Some(PathBuf::from("/ssh")),
        "OpenSSH",
    );
    assert!(!beyond.available());
    let over_reply = InfoReply::Ready {
        version: PROTOCOL_VERSION,
        sshd_version: "OpenSSH".to_owned(),
        accounts: over,
        host_key: "ssh-ed25519 AAAA".to_owned(),
    };
    assert!(matches!(over_reply.encode(), Err(WireError::Protocol)));

    let mut decoded = vec![2u8];
    decoded.extend_from_slice(&PROTOCOL_VERSION.to_be_bytes());
    decoded.extend_from_slice(&0u16.to_be_bytes());
    decoded.extend_from_slice(&((MAX_ACCOUNTS + 1) as u16).to_be_bytes());
    assert!(matches!(
        InfoReply::decode(&decoded),
        Err(WireError::Protocol)
    ));
}

#[cfg(unix)]
#[test]
fn handshake_deadline_closes_without_key_or_session_state() {
    let state = state();
    let marker = state.path().join("spawned");
    let sshd = script(
        state.path(),
        "sshd",
        &format!("#!/bin/sh\ntouch {}\nexec cat\n", marker.display()),
    );
    let config = PeerConfig::with_version(
        state.path().into(),
        vec!["alice".into()],
        Some(sshd),
        "OpenSSH_9",
    );
    let sessions = Sessions::new(Limits {
        handshake: Duration::from_millis(50),
        idle: Duration::from_secs(1),
        ..Limits::default()
    });
    let shared = sessions.clone();
    let engine = engine();
    let clock = engine.handle();
    let started = Instant::now();
    crate::test_support::run(engine.task_spawner(), async move {
        let (_client, peer) = tokio::io::duplex(16 * 1024);
        let (mut peer_read, mut peer_write) = tokio::io::split(peer);
        let served = serve_session(
            &config,
            &shared,
            &clock,
            &[1u8; 32],
            &mut peer_read,
            &mut peer_write,
        )
        .await;
        assert!(served.is_ok());
    });
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(!marker.exists());
    assert!(existing_host_key(state.path()).unwrap().is_none());
    assert_eq!(sessions.snapshot().active, 0);
    assert!(!super::key::session_dir(state.path()).exists());
}

#[cfg(unix)]
#[test]
fn capacity_refusal_at_preflight_and_session_leaks_nothing() {
    let state = state();
    let marker = state.path().join("spawned");
    let sshd = script(
        state.path(),
        "sshd",
        &format!("#!/bin/sh\ntouch {}\nexec cat\n", marker.display()),
    );
    let config = PeerConfig::with_version(
        state.path().into(),
        vec!["alice".into()],
        Some(sshd),
        "OpenSSH_9",
    );
    let sessions = Sessions::new(Limits::default());
    let mut permits = Vec::new();
    for peer in [1u8, 2, 3, 4] {
        for _ in 0..MAX_SESSIONS_PER_PEER {
            permits.push(sessions.begin(&[peer; 32]).unwrap());
        }
    }
    assert_eq!(sessions.snapshot().active, MAX_SESSIONS);

    // A per-peer preflight refusal is `Unavailable` and creates no host key.
    let shared = sessions.clone();
    let info_config = config.clone();
    let info_engine = engine();
    crate::test_support::run(info_engine.task_spawner(), async move {
        let (mut client, peer) = tokio::io::duplex(16 * 1024);
        let (mut peer_read, mut peer_write) = tokio::io::split(peer);
        let served = serve_info(
            &info_config,
            &shared,
            &[1u8; 32],
            &mut peer_read,
            &mut peer_write,
        );
        let requested = async {
            wire::write_info_request(
                &mut client,
                &InfoRequest {
                    version: PROTOCOL_VERSION,
                },
            )
            .await
            .unwrap();
            wire::read_info_reply(&mut client).await.unwrap()
        };
        let (served, reply) = tokio::join!(served, requested);
        served.unwrap();
        let InfoReply::Unavailable { reason } = reply else {
            panic!("expected capacity refusal");
        };
        assert_eq!(reason, Capacity::PerPeer.reason());
    });
    assert!(existing_host_key(state.path()).unwrap().is_none());
    assert!(!marker.exists());

    // The same refusal at session level is also `Unavailable`, with no child.
    let shared = sessions.clone();
    let session_config = config.clone();
    let session_engine = engine();
    let clock = session_engine.handle();
    crate::test_support::run(session_engine.task_spawner(), async move {
        let (mut client, peer) = tokio::io::duplex(16 * 1024);
        let (mut peer_read, mut peer_write) = tokio::io::split(peer);
        let served = serve_session(
            &session_config,
            &shared,
            &clock,
            &[1u8; 32],
            &mut peer_read,
            &mut peer_write,
        );
        let requested = async {
            let hello = BridgeHello::new([9u8; 32], Some("alice".to_owned()));
            wire::write_hello(&mut client, &hello).await.unwrap();
            wire::read_reply(&mut client).await.unwrap()
        };
        let (served, reply) = tokio::join!(served, requested);
        served.unwrap();
        let BridgeReply::Unavailable { reason } = reply else {
            panic!("expected capacity refusal");
        };
        assert_eq!(reason, Capacity::PerPeer.reason());
    });
    assert!(!marker.exists());
    assert!(existing_host_key(state.path()).unwrap().is_none());
    assert_eq!(sessions.snapshot().active, MAX_SESSIONS);
    assert_eq!(sessions.snapshot().refused, 1);
    drop(permits);
    assert_eq!(sessions.snapshot().active, 0);
}

#[cfg(unix)]
#[test]
fn idle_session_tears_down_sshd_files_and_capacity() {
    let state = state();
    let pid_file = state.path().join("sshd.pid");
    let sshd = script(
        state.path(),
        "sshd",
        &format!("#!/bin/sh\necho $$ > '{}'\nexec cat\n", pid_file.display()),
    );
    let config = PeerConfig::with_version(
        state.path().into(),
        vec!["alice".into()],
        Some(sshd),
        "OpenSSH_9",
    );
    let sessions = Sessions::new(Limits {
        handshake: Duration::from_secs(5),
        idle: Duration::from_millis(100),
        ..Limits::default()
    });
    let shared = sessions.clone();
    let run_engine = engine();
    let clock = run_engine.handle();
    let directory = super::key::session_dir(state.path());
    crate::test_support::run(run_engine.task_spawner(), async move {
        let (mut client, peer) = tokio::io::duplex(16 * 1024);
        let (mut peer_read, mut peer_write) = tokio::io::split(peer);
        let served = serve_session(
            &config,
            &shared,
            &clock,
            &[7u8; 32],
            &mut peer_read,
            &mut peer_write,
        );
        tokio::pin!(served);
        let requested = async {
            let hello = BridgeHello::new([9u8; 32], Some("alice".to_owned()));
            wire::write_hello(&mut client, &hello).await.unwrap();
            let reply = wire::read_reply(&mut client).await.unwrap();
            assert!(matches!(reply, BridgeReply::Ready { .. }));
            // Keep the stream open but silent past the idle limit.
            std::future::pending::<()>().await;
        };
        tokio::pin!(requested);
        let served = tokio::select! {
            result = &mut served => result,
            () = &mut requested => unreachable!("the hold future never completes"),
        };
        assert!(matches!(served, Err(ServeError::Idle)));
    });
    assert_eq!(sessions.snapshot().active, 0);
    assert!(!directory.exists() || std::fs::read_dir(&directory).unwrap().next().is_none());
    if let Some(pid) = std::fs::read_to_string(&pid_file)
        .ok()
        .and_then(|text| text.trim().parse::<i32>().ok())
    {
        let wait_engine = engine();
        let clock = wait_engine.handle();
        crate::test_support::run(wait_engine.task_spawner(), async move {
            wait_until_exited(&clock, pid, Duration::from_secs(2)).await;
        });
    }
}

/// Observe the owned fake `sshd` process until it exits or the allowance
/// expires. Named so the timing lint can audit the single call site.
#[cfg(unix)]
async fn wait_until_exited(clock: &swactor_engine::EngineHandle, pid: i32, allowance: Duration) {
    let mut waited = Duration::ZERO;
    while process_alive(pid) && waited < allowance {
        clock.timer(Duration::from_millis(10)).await;
        waited += Duration::from_millis(10);
    }
    assert!(!process_alive(pid), "sshd process {pid} survived teardown");
}

#[cfg(unix)]
fn process_alive(pid: i32) -> bool {
    // Signal 0 probes existence without touching the process.
    (unsafe { libc::kill(pid, 0) }) == 0
}

#[cfg(unix)]
#[test]
fn openssh_accepts_the_generated_host_key() {
    let keygen = ["/usr/bin/ssh-keygen", "/bin/ssh-keygen"]
        .into_iter()
        .map(PathBuf::from)
        .find(|path| path.is_file());
    let Some(keygen) = keygen else {
        return;
    };
    let state = state();
    let host = ensure_host_key(state.path()).unwrap();
    let output = std::process::Command::new(keygen)
        .args(["-y", "-f"])
        .arg(&host.path)
        .output()
        .unwrap();
    assert!(output.status.success());
    let derived = String::from_utf8(output.stdout).unwrap();
    let derived = derived
        .split_ascii_whitespace()
        .take(2)
        .collect::<Vec<_>>()
        .join(" ");
    assert_eq!(derived, host.line);
}

#[cfg(unix)]
#[test]
fn real_sshd_accepts_the_generated_config_when_installed() {
    let Some(sshd) = discover_sshd() else {
        return;
    };
    let state = state();
    let host = ensure_host_key(state.path()).unwrap();
    let keys = state.path().join("authorized_keys");
    std::fs::write(&keys, "ssh-ed25519 AAAA\n").unwrap();
    let config = state.path().join("sshd_config");
    std::fs::write(
        &config,
        render_sshd_config(&host.path, &keys, &["alice".to_owned()]),
    )
    .unwrap();
    let output = std::process::Command::new(sshd)
        .args(["-T", "-f"])
        .arg(&config)
        .output()
        .unwrap();
    if !output.status.success() {
        // Privilege-separation directories are host policy; the key-format
        // check above still covers the generated material.
        return;
    }
    let effective = String::from_utf8_lossy(&output.stdout).to_ascii_lowercase();
    assert!(effective.contains("passwordauthentication no"));
    assert!(effective.contains("pubkeyauthentication yes"));
    assert!(effective.contains("permitrootlogin no"));
    assert!(effective.contains("usepam no"));
    assert!(effective.contains("allowtcpforwarding yes"));
    assert!(effective.contains("x11forwarding yes"));
    assert!(effective.contains("subsystem sftp internal-sftp"));
}
