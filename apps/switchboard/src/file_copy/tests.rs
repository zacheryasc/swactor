use std::path::Path;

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
