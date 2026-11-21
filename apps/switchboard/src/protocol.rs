use anyhow::{Result, bail, ensure};
use swactor_process::TerminalSize;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const MAX_DATA: usize = 16 * 1024;
pub const MAX_MEASUREMENT_CHUNK: usize = 8 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum Frame {
    Open {
        target: String,
    },
    OpenTerminal {
        target: String,
        size: TerminalSize,
    },
    Exec {
        target: String,
        program: String,
        args: Vec<String>,
    },
    Resize(TerminalSize),
    Describe,
    Name(String),
    Ready,
    Stdin(Vec<u8>),
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
    Exit(i32),
    Error(String),
    StdinClosed,
    Ping,
    ForgetName {
        name: String,
    },
    Echo(u64),
    EchoReply(u64),
    Sample {
        kind: u8,
        bytes: u32,
        duration_ms: u32,
    },
    SampleDone(u32),
    SessionId(u64),
    Version(String),
    MeasureBegin {
        run_id: [u8; 16],
        level: u8,
    },
    MeasureSnapshotChunk {
        phase: u8,
        index: u32,
        final_chunk: bool,
        bytes: Vec<u8>,
    },
    MeasureEnd {
        run_id: [u8; 16],
    },
    MeasureReleased {
        run_id: [u8; 16],
    },
}

pub async fn read_frame(reader: &mut (impl AsyncRead + Unpin)) -> Result<Option<Frame>> {
    let mut tag = [0];
    if reader.read(&mut tag).await? == 0 {
        return Ok(None);
    }
    let len = reader.read_u32().await? as usize;
    ensure!(len <= MAX_DATA, "shell frame exceeds {MAX_DATA} bytes");
    let frame = match tag[0] {
        0 => {
            ensure!((1..=256).contains(&len), "invalid shell open frame");
            Frame::Open {
                target: read_text(reader, len).await?,
            }
        }
        1 => {
            ensure!(len == 0, "invalid describe frame");
            Frame::Describe
        }
        2 => {
            ensure!(len <= 256, "node name too long");
            Frame::Name(read_text(reader, len).await?)
        }
        3 => {
            ensure!(len == 0, "invalid ready frame");
            Frame::Ready
        }
        4..=6 => {
            let mut data = vec![0; len];
            reader.read_exact(&mut data).await?;
            match tag[0] {
                4 => Frame::Stdin(data),
                5 => Frame::Stdout(data),
                _ => Frame::Stderr(data),
            }
        }
        7 => {
            ensure!(len == 4, "invalid exit frame");
            Frame::Exit(reader.read_i32().await?)
        }
        8 => {
            ensure!(len <= 4096, "shell error too long");
            Frame::Error(read_text(reader, len).await?)
        }
        9 => {
            ensure!(len == 0, "invalid stdin closure frame");
            Frame::StdinClosed
        }
        10 => {
            ensure!(len == 0, "invalid ping frame");
            Frame::Ping
        }
        11 => {
            ensure!((5..=260).contains(&len), "invalid terminal open frame");
            let size = read_size(reader).await?;
            Frame::OpenTerminal {
                target: read_text(reader, len - 4).await?,
                size,
            }
        }
        12 => {
            ensure!(len == 4, "invalid terminal resize frame");
            Frame::Resize(read_size(reader).await?)
        }
        13 => {
            ensure!((1..=256).contains(&len), "invalid forgotten name");
            Frame::ForgetName {
                name: read_text(reader, len).await?,
            }
        }
        14 => {
            let mut payload = reader.take(len as u64);
            let target = read_exec_text(&mut payload).await?;
            ensure!(
                !target.is_empty() && target.len() <= 256,
                "invalid node selector"
            );
            let program = read_exec_text(&mut payload).await?;
            ensure!(
                !program.is_empty() && !program.contains('\0'),
                "invalid executable"
            );
            let count = payload.read_u16().await? as usize;
            ensure!(
                count <= payload.limit() as usize / 2,
                "invalid exec argument count"
            );
            let mut args = Vec::with_capacity(count);
            for _ in 0..count {
                let arg = read_exec_text(&mut payload).await?;
                ensure!(!arg.contains('\0'), "exec argument contains NUL");
                args.push(arg);
            }
            ensure!(payload.limit() == 0, "trailing exec payload");
            Frame::Exec {
                target,
                program,
                args,
            }
        }
        16 | 17 | 22 => {
            ensure!(len == 8, "invalid correlation frame");
            let token = reader.read_u64().await?;
            match tag[0] {
                16 => Frame::Echo(token),
                17 => Frame::EchoReply(token),
                _ => Frame::SessionId(token),
            }
        }
        18 => {
            ensure!(len == 9, "invalid sample request");
            let kind = reader.read_u8().await?;
            let bytes = reader.read_u32().await?;
            let duration_ms = reader.read_u32().await?;
            ensure!(
                valid_sample(kind, bytes, duration_ms),
                "sample exceeds limits"
            );
            Frame::Sample {
                kind,
                bytes,
                duration_ms,
            }
        }
        19 => {
            ensure!(len == 4, "invalid sample completion");
            Frame::SampleDone(reader.read_u32().await?)
        }
        // Retired dashboard bootstrap tags remain reserved, never reinterpreted.
        20 | 21 => bail!("reserved shell frame tag {}", tag[0]),
        15 => {
            ensure!((1..=256).contains(&len), "invalid daemon version");
            Frame::Version(read_text(reader, len).await?)
        }
        23 => {
            ensure!(len == 17, "invalid measurement begin");
            let mut run_id = [0; 16];
            reader.read_exact(&mut run_id).await?;
            let level = reader.read_u8().await?;
            ensure!(level <= 2, "invalid measurement level");
            Frame::MeasureBegin { run_id, level }
        }
        24 => {
            ensure!(
                (7..=MAX_MEASUREMENT_CHUNK + 6).contains(&len),
                "invalid measurement chunk"
            );
            let phase = reader.read_u8().await?;
            let index = reader.read_u32().await?;
            let final_chunk = reader.read_u8().await?;
            ensure!(
                phase <= 1 && final_chunk <= 1,
                "invalid measurement chunk flags"
            );
            let mut bytes = vec![0; len - 6];
            reader.read_exact(&mut bytes).await?;
            Frame::MeasureSnapshotChunk {
                phase,
                index,
                final_chunk: final_chunk != 0,
                bytes,
            }
        }
        25 | 26 => {
            ensure!(len == 16, "invalid measurement release");
            let mut run_id = [0; 16];
            reader.read_exact(&mut run_id).await?;
            if tag[0] == 25 {
                Frame::MeasureEnd { run_id }
            } else {
                Frame::MeasureReleased { run_id }
            }
        }
        other => bail!("unknown shell frame {other}"),
    };
    Ok(Some(frame))
}

fn valid_sample(kind: u8, bytes: u32, duration_ms: u32) -> bool {
    kind <= 2 && bytes <= 1024 * 1024 && (1..=5000).contains(&duration_ms)
}

async fn read_size(reader: &mut (impl AsyncRead + Unpin)) -> Result<TerminalSize> {
    let size = TerminalSize {
        rows: reader.read_u16().await?,
        cols: reader.read_u16().await?,
    };
    ensure!(
        size.rows != 0 && size.cols != 0,
        "terminal dimensions must be nonzero"
    );
    Ok(size)
}

async fn read_text(reader: &mut (impl AsyncRead + Unpin), len: usize) -> Result<String> {
    let mut data = vec![0; len];
    reader.read_exact(&mut data).await?;
    Ok(String::from_utf8(data)?)
}

async fn read_exec_text(reader: &mut tokio::io::Take<impl AsyncRead + Unpin>) -> Result<String> {
    let len = reader.read_u16().await? as usize;
    ensure!(len as u64 <= reader.limit(), "exec field exceeds payload");
    read_text(reader, len).await
}

fn exec_len(target: &str, program: &str, args: &[String]) -> Result<usize> {
    ensure!(
        !target.is_empty() && target.len() <= 256,
        "invalid node selector"
    );
    ensure!(
        !program.is_empty() && !program.contains('\0'),
        "invalid executable"
    );
    ensure!(
        program.len() <= MAX_DATA && args.len() <= MAX_DATA / 2,
        "exec request too large"
    );
    let mut len = 6 + target.len() + program.len();
    ensure!(len <= MAX_DATA, "exec request too large");
    for arg in args {
        ensure!(!arg.contains('\0'), "exec argument contains NUL");
        ensure!(arg.len() <= MAX_DATA, "exec argument too large");
        len += 2 + arg.len();
        ensure!(len <= MAX_DATA, "exec request too large");
    }
    Ok(len)
}

async fn write_exec_text(writer: &mut (impl AsyncWrite + Unpin), text: &str) -> Result<()> {
    writer.write_u16(text.len() as u16).await?;
    writer.write_all(text.as_bytes()).await?;
    Ok(())
}

pub async fn write_frame(writer: &mut (impl AsyncWrite + Unpin), frame: &Frame) -> Result<()> {
    let (tag, len) = match frame {
        Frame::Open { target } => {
            ensure!(
                !target.is_empty() && target.len() <= 256,
                "invalid node selector"
            );
            (0, target.len())
        }
        Frame::OpenTerminal { target, size } => {
            ensure!(
                !target.is_empty() && target.len() <= 256,
                "invalid node selector"
            );
            ensure!(
                size.rows != 0 && size.cols != 0,
                "terminal dimensions must be nonzero"
            );
            (11, target.len() + 4)
        }
        Frame::Exec {
            target,
            program,
            args,
        } => (14, exec_len(target, program, args)?),
        Frame::Resize(size) => {
            ensure!(
                size.rows != 0 && size.cols != 0,
                "terminal dimensions must be nonzero"
            );
            (12, 4)
        }
        Frame::Describe => (1, 0),
        Frame::Name(name) => {
            ensure!(name.len() <= 256, "node name too long");
            (2, name.len())
        }
        Frame::Ready => (3, 0),
        Frame::Stdin(data) => (4, data.len()),
        Frame::Stdout(data) => (5, data.len()),
        Frame::Stderr(data) => (6, data.len()),
        Frame::Exit(_) => (7, 4),
        Frame::Error(error) => {
            ensure!(error.len() <= 4096, "shell error too long");
            (8, error.len())
        }
        Frame::StdinClosed => (9, 0),
        Frame::Ping => (10, 0),
        Frame::ForgetName { name } => {
            ensure!(
                !name.is_empty() && name.len() <= 256,
                "invalid forgotten name"
            );
            (13, name.len())
        }
        Frame::Echo(_) => (16, 8),
        Frame::EchoReply(_) => (17, 8),
        Frame::Sample {
            kind,
            bytes,
            duration_ms,
        } => {
            ensure!(
                valid_sample(*kind, *bytes, *duration_ms),
                "sample exceeds limits"
            );
            (18, 9)
        }
        Frame::SampleDone(_) => (19, 4),
        Frame::SessionId(_) => (22, 8),
        Frame::Version(version) => {
            ensure!(
                !version.is_empty() && version.len() <= 256,
                "invalid daemon version"
            );
            (15, version.len())
        }
        Frame::MeasureBegin { level, .. } => {
            ensure!(*level <= 2, "invalid measurement level");
            (23, 17)
        }
        Frame::MeasureSnapshotChunk { phase, bytes, .. } => {
            ensure!(
                *phase <= 1 && !bytes.is_empty() && bytes.len() <= MAX_MEASUREMENT_CHUNK,
                "invalid measurement chunk"
            );
            (24, bytes.len() + 6)
        }
        Frame::MeasureEnd { .. } => (25, 16),
        Frame::MeasureReleased { .. } => (26, 16),
    };
    ensure!(len <= MAX_DATA, "shell frame exceeds {MAX_DATA} bytes");
    let length = (len as u32).to_be_bytes();
    writer
        .write_all(&[tag, length[0], length[1], length[2], length[3]])
        .await?;
    match frame {
        Frame::Open { target } | Frame::ForgetName { name: target } => {
            writer.write_all(target.as_bytes()).await?
        }
        Frame::OpenTerminal { target, size } => {
            writer.write_all(&size.rows.to_be_bytes()).await?;
            writer.write_all(&size.cols.to_be_bytes()).await?;
            writer.write_all(target.as_bytes()).await?;
        }
        Frame::Exec {
            target,
            program,
            args,
        } => {
            write_exec_text(writer, target).await?;
            write_exec_text(writer, program).await?;
            writer.write_u16(args.len() as u16).await?;
            for arg in args {
                write_exec_text(writer, arg).await?;
            }
        }
        Frame::Resize(size) => {
            writer.write_all(&size.rows.to_be_bytes()).await?;
            writer.write_all(&size.cols.to_be_bytes()).await?;
        }
        Frame::Echo(token) | Frame::EchoReply(token) | Frame::SessionId(token) => {
            writer.write_u64(*token).await?
        }
        Frame::Sample {
            kind,
            bytes,
            duration_ms,
        } => {
            writer.write_u8(*kind).await?;
            writer.write_u32(*bytes).await?;
            writer.write_u32(*duration_ms).await?;
        }
        Frame::SampleDone(bytes) => writer.write_u32(*bytes).await?,
        Frame::Name(text) | Frame::Error(text) | Frame::Version(text) => {
            writer.write_all(text.as_bytes()).await?
        }
        Frame::Stdin(data) | Frame::Stdout(data) | Frame::Stderr(data) => {
            writer.write_all(data).await?
        }
        Frame::Exit(code) => writer.write_all(&code.to_be_bytes()).await?,
        Frame::MeasureBegin { run_id, level } => {
            writer.write_all(run_id).await?;
            writer.write_u8(*level).await?;
        }
        Frame::MeasureSnapshotChunk {
            phase,
            index,
            final_chunk,
            bytes,
        } => {
            writer.write_u8(*phase).await?;
            writer.write_u32(*index).await?;
            writer.write_u8(u8::from(*final_chunk)).await?;
            writer.write_all(bytes).await?;
        }
        Frame::MeasureEnd { run_id } | Frame::MeasureReleased { run_id } => {
            writer.write_all(run_id).await?;
        }
        Frame::Describe | Frame::Ready | Frame::StdinClosed | Frame::Ping => {}
    }
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_frames_preserve_tags_bytes_and_signed_status() {
        engine_test!({
            let (mut writer, mut reader) = tokio::io::duplex(1);
            let frames = vec![
                Frame::Open {
                    target: "computer".to_owned(),
                },
                Frame::Describe,
                Frame::Name("node".to_owned()),
                Frame::Ready,
                Frame::Stdin(vec![0, 255, 10]),
                Frame::Stdout(vec![7; MAX_DATA]),
                Frame::Stderr(vec![0, 254]),
                Frame::Exit(-23),
                Frame::Error("é".to_owned()),
                Frame::StdinClosed,
                Frame::Ping,
                Frame::OpenTerminal {
                    target: "terminal".to_owned(),
                    size: TerminalSize { rows: 24, cols: 80 },
                },
                Frame::Resize(TerminalSize {
                    rows: 45,
                    cols: 132,
                }),
                Frame::ForgetName {
                    name: "old-computer".to_owned(),
                },
                Frame::Exec {
                    target: "member".to_owned(),
                    program: "printf".to_owned(),
                    args: vec!["%s".to_owned(), String::new(), "'$HOME; é".to_owned()],
                },
                Frame::Version("6b7e71a0-dirty".to_owned()),
                Frame::MeasureBegin {
                    run_id: [7; 16],
                    level: 2,
                },
                Frame::MeasureSnapshotChunk {
                    phase: 0,
                    index: 17,
                    final_chunk: true,
                    bytes: vec![9; MAX_MEASUREMENT_CHUNK],
                },
                Frame::MeasureEnd { run_id: [7; 16] },
                Frame::MeasureReleased { run_id: [7; 16] },
            ];
            let send = async {
                for frame in &frames {
                    write_frame(&mut writer, frame).await.unwrap();
                }
                writer.shutdown().await.unwrap();
            };
            let receive = async {
                for expected in &frames {
                    assert_eq!(
                        read_frame(&mut reader).await.unwrap().as_ref(),
                        Some(expected)
                    );
                }
                assert_eq!(read_frame(&mut reader).await.unwrap(), None);
            };
            tokio::join!(send, receive);
        });
    }

    #[test]
    fn malformed_and_truncated_frames_are_rejected() {
        engine_test!({
            let mut cases = vec![
                vec![14, 0, 0, 0, 0],
                vec![0, 0, 0, 0, 0],
                vec![0, 0, 0, 1, 1],
                vec![2, 0, 0, 1, 1],
                vec![1, 0, 0, 0, 1],
                vec![3, 0, 0, 0, 1],
                vec![7, 0, 0, 0, 3],
                vec![8, 0, 0, 16, 1],
                vec![9, 0, 0, 0, 1],
                vec![10, 0, 0, 0, 1],
                vec![4, 0, 0, 64, 1],
                vec![5, 0, 0, 0, 2, 1],
                vec![0, 0, 0, 0, 1, 255],
                vec![2, 0, 0, 0, 1, 255],
                vec![8, 0, 0, 0, 1, 255],
                vec![11, 0, 0, 0, 4, 0, 24, 0, 80],
                vec![11, 0, 0, 0, 5, 0, 0, 0, 80, b'x'],
                vec![12, 0, 0, 0, 3],
                vec![12, 0, 0, 0, 4, 0, 24, 0, 0],
                vec![15, 0, 0, 0, 0],
                vec![15, 0, 0, 1, 0],
                vec![23, 0, 0, 0, 16],
                vec![24, 0, 0, 0, 6],
                vec![24, 0, 0, 0, 7, 2, 0, 0, 0, 0, 1, 0],
                vec![24, 0, 0, 0, 7, 0, 0, 0, 0, 0, 2, 0],
                vec![25, 0, 0, 0, 15],
                vec![26, 0, 0, 0, 17],
            ];
            for len in 1..5 {
                cases.push(vec![0; len]);
            }
            for bytes in cases {
                assert!(
                    read_frame(&mut bytes.as_slice()).await.is_err(),
                    "accepted {bytes:?}"
                );
            }
            let mut output = Vec::new();
            assert!(
                write_frame(&mut output, &Frame::Stdin(vec![0; MAX_DATA + 1]))
                    .await
                    .is_err()
            );
            assert!(output.is_empty(), "invalid frame wrote a partial header");
            assert!(
                write_frame(
                    &mut output,
                    &Frame::Resize(TerminalSize { rows: 0, cols: 80 })
                )
                .await
                .is_err()
            );
            assert!(output.is_empty());
            assert!(
                write_frame(&mut output, &Frame::Version(String::new()))
                    .await
                    .is_err()
            );
            assert!(
                write_frame(&mut output, &Frame::Version("x".repeat(257)))
                    .await
                    .is_err()
            );
            assert!(output.is_empty());
            for frame in [
                Frame::MeasureBegin {
                    run_id: [0; 16],
                    level: 3,
                },
                Frame::MeasureSnapshotChunk {
                    phase: 0,
                    index: 0,
                    final_chunk: true,
                    bytes: vec![0; MAX_MEASUREMENT_CHUNK + 1],
                },
                Frame::MeasureSnapshotChunk {
                    phase: 2,
                    index: 0,
                    final_chunk: true,
                    bytes: vec![0],
                },
            ] {
                assert!(write_frame(&mut output, &frame).await.is_err());
                assert!(
                    output.is_empty(),
                    "invalid measurement wrote a partial header"
                );
            }
        });
    }
}

#[cfg(test)]
mod fuzz_tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]

        #[test]
        fn fragmented_output_keeps_payload_boundaries_and_exit_status(
            payload in proptest::collection::vec(any::<u8>(), 0..=4096),
            status in any::<i32>(),
            capacity in 1usize..65,
            chunk in 1usize..129,
        ) {
            engine_test!({
                let frames = [Frame::Stdout(payload), Frame::Exit(status)];
                let mut encoded = Vec::new();
                for frame in &frames {
                    write_frame(&mut encoded, frame).await.unwrap();
                }
                let (mut send, mut receive) = tokio::io::duplex(capacity);
                let writer = async {
                    for part in encoded.chunks(chunk) {
                        send.write_all(part).await.unwrap();
                    }
                    send.shutdown().await.unwrap();
                };
                let reader = async {
                    for expected in frames {
                        assert_eq!(read_frame(&mut receive).await.unwrap(), Some(expected));
                    }
                    assert_eq!(read_frame(&mut receive).await.unwrap(), None);
                };
                tokio::join!(writer, reader);
            });
        }

        #[test]
        fn incomplete_payload_never_becomes_successful_output(
            payload in proptest::collection::vec(any::<u8>(), 0..4096),
            missing in 1u32..257,
            tag in 4u8..7,
        ) {
            engine_test!({
                let declared = payload.len() as u32 + missing;
                let mut encoded = Vec::with_capacity(5 + payload.len());
                encoded.push(tag);
                encoded.extend_from_slice(&declared.to_be_bytes());
                encoded.extend_from_slice(&payload);
                assert!(read_frame(&mut encoded.as_slice()).await.is_err());
            });
        }

        #[test]
        fn unknown_frame_tags_are_never_interpreted_as_commands(
            tag in 16u8..=255,
            payload in proptest::collection::vec(any::<u8>(), 0..256),
        ) {
            engine_test!({
                let mut encoded = Vec::with_capacity(5 + payload.len());
                encoded.push(tag);
                encoded.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                encoded.extend_from_slice(&payload);
                assert!(read_frame(&mut encoded.as_slice()).await.is_err());
            });
        }
    }
}
