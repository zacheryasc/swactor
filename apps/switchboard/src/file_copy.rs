mod files;
mod state;

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use swactor_engine::{BlockingWorkSender, EngineHandle, EngineInstant, Timer};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[cfg(not(test))]
use crate::protocol::write_frame;
use crate::protocol::{Frame, read_frame};
use files::Destination;
use state::{Event, State};

const BUFFER: usize = 128 * 1024;
#[cfg(not(test))]
pub(crate) const SLOTS: usize = 8;
#[cfg(not(test))]
const COPY_IDLE: Duration = Duration::from_secs(30);

// Progress moves the deadline without re-registering a timer for each block.
struct Idle<'a>(Option<Watchdog<'a>>);

struct Watchdog<'a> {
    clock: &'a EngineHandle,
    period: Duration,
    deadline: EngineInstant,
    timer: Timer,
}

impl<'a> Idle<'a> {
    #[cfg(not(test))]
    fn copy(clock: &'a EngineHandle) -> Self {
        Self::new(clock, COPY_IDLE)
    }

    fn new(clock: &'a EngineHandle, period: Duration) -> Self {
        Self(Some(Watchdog {
            clock,
            period,
            deadline: clock.now() + period,
            timer: clock.timer(period),
        }))
    }

    async fn wait<T, E: Into<anyhow::Error>>(
        &mut self,
        io: impl Future<Output = Result<T, E>>,
    ) -> Result<T> {
        let Some(watchdog) = &mut self.0 else {
            return io.await.map_err(Into::into);
        };
        tokio::pin!(io);
        loop {
            tokio::select! {
                biased;
                () = &mut watchdog.timer => {
                    let remaining = watchdog.deadline.to_instant()
                        .saturating_duration_since(watchdog.clock.now().to_instant());
                    ensure!(!remaining.is_zero(), "file copy idle timeout");
                    watchdog.timer = watchdog.clock.timer(remaining);
                }
                result = &mut io => {
                    watchdog.deadline = watchdog.clock.now() + watchdog.period;
                    return result.map_err(Into::into);
                }
            }
        }
    }
}

pub(crate) enum Command {
    Put {
        source: PathBuf,
        target: String,
        path: String,
    },
    Get {
        target: String,
        path: String,
        destination: PathBuf,
    },
}

impl Command {
    pub(crate) fn parse(mut args: impl Iterator<Item = String>) -> Result<Self> {
        const USAGE: &str = "usage: switchboard cp [--] SOURCE DEST (one COMPUTER:PATH operand)";
        let first = args.next().context(USAGE)?;
        let source = if first == "--" {
            args.next().context(USAGE)?
        } else {
            ensure!(!first.starts_with('-'), "{USAGE}");
            first
        };
        let destination = args.next().context(USAGE)?;
        ensure!(
            args.next().is_none() && !source.is_empty() && !destination.is_empty(),
            "{USAGE}"
        );
        match (remote_operand(&source)?, remote_operand(&destination)?) {
            (None, Some((target, path))) => Ok(Self::Put {
                source: source.into(),
                target: target.into(),
                path: path.into(),
            }),
            (Some((target, path)), None) => Ok(Self::Get {
                target: target.into(),
                path: path.into(),
                destination: destination.into(),
            }),
            _ => bail!("copy requires exactly one COMPUTER:PATH operand"),
        }
    }

    #[cfg(not(test))]
    pub(crate) async fn run(self, clock: &EngineHandle) -> Result<()> {
        let bootstrap =
            crate::bootstrap::Bootstrap::load(&crate::bootstrap::Bootstrap::default_path()?)?;
        let mut stream = crate::local_control::connect(bootstrap.operator_public_key).await?;
        crate::shell_cli::handshake(&mut stream).await?;
        let blocking = clock.blocking_work_sender();
        let mut idle = Idle::copy(clock);
        match self {
            Self::Put {
                source,
                target,
                path,
            } => {
                let name = files::basename(&source)?.to_owned();
                let (mut source, bytes) = files::open_source(&source, &blocking).await?;
                idle.wait(write_frame(
                    &mut stream,
                    &Frame::CopyPut {
                        target,
                        path,
                        name,
                        bytes,
                    },
                ))
                .await?;
                ensure!(
                    idle.wait(response(&mut stream)).await? == Frame::Ready,
                    "invalid upload readiness"
                );
                send_body(&mut source, &mut stream, bytes, &mut idle).await?;
                idle.wait(write_frame(&mut stream, &Frame::CopyDone))
                    .await
                    .context("remote result unknown")?;
                upload_ack(&mut stream, &mut idle).await
            }
            Self::Get {
                target,
                path,
                destination,
            } => {
                idle.wait(write_frame(&mut stream, &Frame::CopyGet { target, path }))
                    .await?;
                let Frame::CopyData { name, bytes } = idle.wait(response(&mut stream)).await?
                else {
                    bail!("invalid download header");
                };
                let state = admit(bytes, End::Local, true, true)?;
                let destination = Destination::open(&destination, &name, &blocking).await?;
                receive(
                    destination,
                    &mut stream,
                    bytes,
                    End::Local,
                    state,
                    &blocking,
                    &mut idle,
                )
                .await?;
                Ok(())
            }
        }
    }
}

fn remote_operand(operand: &str) -> Result<Option<(&str, &str)>> {
    let Some((device, path)) = operand.split_once(':') else {
        return Ok(None);
    };
    if device.contains('/')
        || (cfg!(windows)
            && (device.contains('\\')
                || (device.len() == 1 && device.as_bytes()[0].is_ascii_alphabetic())))
    {
        return Ok(None);
    }
    ensure!(
        !device.is_empty() && !path.is_empty(),
        "expected COMPUTER:PATH"
    );
    Ok(Some((device, path)))
}

async fn copy_exact(
    reader: &mut (impl AsyncRead + Unpin),
    writer: &mut (impl AsyncWrite + Unpin),
    mut bytes: u64,
    idle: &mut Idle<'_>,
) -> Result<()> {
    let mut buffer = vec![0; bytes.min(BUFFER as u64) as usize];
    while bytes != 0 {
        let block = &mut buffer[..bytes.min(BUFFER as u64) as usize];
        let mut input = &mut block[..];
        while !input.is_empty() {
            let n = idle
                .wait(reader.read(input))
                .await
                .context("read file payload")?;
            ensure!(n != 0, "file payload ended before advertised length");
            input = &mut input[n..];
        }
        let mut output = &block[..];
        while !output.is_empty() {
            let n = idle
                .wait(writer.write(output))
                .await
                .context("write file payload")?;
            ensure!(n != 0, "file payload writer stopped");
            output = &output[n..];
        }
        bytes -= block.len() as u64;
    }
    Ok(())
}

#[cfg(not(test))]
async fn send_body(
    source: &mut (impl AsyncRead + Unpin),
    writer: &mut (impl AsyncWrite + Unpin),
    bytes: u64,
    idle: &mut Idle<'_>,
) -> Result<()> {
    copy_exact(source, writer, bytes, idle).await?;
    idle.wait(expect_eof(source))
        .await
        .context("source grew during copy")
}

async fn expect_eof(reader: &mut (impl AsyncRead + Unpin)) -> Result<()> {
    ensure!(
        reader.read(&mut [0]).await? == 0,
        "data exceeds advertised file length"
    );
    Ok(())
}

async fn expect_marker(reader: &mut (impl AsyncRead + Unpin)) -> Result<()> {
    ensure!(
        read_frame(reader).await? == Some(Frame::CopyDone),
        "file copy did not complete"
    );
    Ok(())
}

#[derive(Clone, Copy)]
enum End {
    Local,
    Quic,
}

fn admit(bytes: u64, end: End, authorized: bool, target_matches: bool) -> Result<State> {
    let mut state = State::new(bytes, matches!(end, End::Quic));
    ensure!(
        state.step(Event::Admit {
            authorized,
            target_matches
        }),
        "copy requires the pinned operator and intended member"
    );
    Ok(state)
}

async fn complete_payload(
    state: &mut State,
    reader: &mut (impl AsyncRead + Unpin),
    bytes: u64,
    end: End,
    idle: &mut Idle<'_>,
) -> Result<()> {
    assert!(state.step(Event::Bytes(bytes)));
    idle.wait(expect_marker(reader)).await?;
    assert!(state.step(Event::Marker));
    if matches!(end, End::Quic) {
        idle.wait(expect_eof(reader)).await?;
        assert!(state.step(Event::Fin));
    }
    Ok(())
}

async fn receive(
    mut destination: Destination,
    reader: &mut (impl AsyncRead + Unpin),
    bytes: u64,
    end: End,
    mut state: State,
    blocking: &BlockingWorkSender,
    idle: &mut Idle<'_>,
) -> Result<State> {
    let validated = async {
        copy_exact(reader, destination.writer(), bytes, idle).await?;
        complete_payload(&mut state, reader, bytes, end, idle).await
    }
    .await;
    if let Err(error) = validated {
        assert!(state.step(Event::Failed));
        return Err(error);
    }
    assert!(state.step(Event::BeginPublish));
    if let Err(error) = destination.publish(blocking).await {
        assert!(state.step(Event::Failed));
        return Err(error);
    }
    assert!(state.step(Event::Published));
    Ok(state)
}

#[cfg(test)]
pub(crate) async fn test_receive(
    path: &std::path::Path,
    input: &mut (impl AsyncRead + Unpin),
    bytes: u64,
    require_fin: bool,
    blocking: &BlockingWorkSender,
) -> Result<()> {
    let end = if require_fin { End::Quic } else { End::Local };
    let state = admit(bytes, end, true, true)?;
    let destination = Destination::open(path, files::basename(path)?, blocking).await?;
    receive(
        destination,
        input,
        bytes,
        end,
        state,
        blocking,
        &mut Idle(None),
    )
    .await?;
    Ok(())
}

async fn response(reader: &mut (impl AsyncRead + Unpin)) -> Result<Frame> {
    match read_frame(reader).await? {
        // Pre-copy daemons reject the first request tag before any file data.
        Some(Frame::Error(error))
            if matches!(
                error.as_str(),
                "unknown shell frame 27" | "unknown shell frame 28"
            ) =>
        {
            bail!("member does not support file copy; upgrade its Switchboard daemon")
        }
        Some(Frame::Error(error)) => bail!("{error}"),
        Some(frame) => Ok(frame),
        None => bail!("file copy disconnected before response"),
    }
}

#[cfg(not(test))]
async fn upload_ack(reader: &mut (impl AsyncRead + Unpin), idle: &mut Idle<'_>) -> Result<()> {
    match idle.wait(read_frame(reader)).await {
        Ok(Some(Frame::CopyDone)) => Ok(()),
        Ok(Some(Frame::Error(error))) => bail!("{error}"),
        Ok(_) => bail!("remote result unknown: upload acknowledgment missing"),
        Err(error) => Err(error.context("remote result unknown: upload acknowledgment lost")),
    }
}

#[cfg(not(test))]
pub(crate) async fn serve(
    authorized: bool,
    local_id: &str,
    request: Frame,
    recv: &mut iroh::endpoint::RecvStream,
    send: &mut iroh::endpoint::SendStream,
    clock: &EngineHandle,
) -> Result<()> {
    let blocking = clock.blocking_work_sender();
    let mut idle = Idle::copy(clock);
    match request {
        Frame::CopyPut {
            target,
            path,
            name,
            bytes,
        } => {
            ensure!(authorized, "copy requires the pinned operator");
            ensure!(target == local_id, "copy request targets another node");
            let state = admit(bytes, End::Quic, true, true)?;
            let destination =
                Destination::open(&files::remote_path(&path)?, &name, &blocking).await?;
            idle.wait(write_frame(send, &Frame::Ready)).await?;
            let mut state = receive(
                destination,
                recv,
                bytes,
                End::Quic,
                state,
                &blocking,
                &mut idle,
            )
            .await?;
            // After publication, failure to send the reply is not a transfer failure.
            // In particular the outer handler must not append a definitive Error.
            if idle
                .wait(write_frame(send, &Frame::CopyDone))
                .await
                .is_err()
            {
                assert!(state.step(Event::Lost));
                let _ = send.reset(1u32.into());
            } else {
                assert!(state.step(Event::Ack));
            }
            Ok(())
        }
        Frame::CopyGet { target, path } => {
            ensure!(authorized, "copy requires the pinned operator");
            ensure!(target == local_id, "copy request targets another node");
            let path = files::remote_path(&path)?;
            let name = files::basename(&path)?.to_owned();
            let (mut source, bytes) = files::open_source(&path, &blocking).await?;
            let result = async {
                idle.wait(write_frame(send, &Frame::CopyData { name, bytes }))
                    .await?;
                send_body(&mut source, send, bytes, &mut idle).await?;
                idle.wait(write_frame(send, &Frame::CopyDone)).await?;
                send.finish()?;
                Ok(())
            }
            .await;
            if result.is_err() {
                // A framed error after the data header could become file bytes.
                let _ = send.reset(1u32.into());
            }
            result
        }
        _ => unreachable!("not a copy request"),
    }
}

#[cfg(not(test))]
pub(crate) async fn relay(
    stream: &mut crate::local_control::LocalStream,
    recv: &mut iroh::endpoint::RecvStream,
    send: &mut iroh::endpoint::SendStream,
    request: Frame,
    raw_download: &mut bool,
    clock: &EngineHandle,
) -> Result<()> {
    let mut idle = Idle::copy(clock);
    let mut unexpected = [0; 1];
    idle.wait(write_frame(send, &request)).await?;
    let (mut local_read, mut local_write) = tokio::io::split(stream);
    let first = tokio::select! {
        result = idle.wait(response(recv)) => result?,
        _ = local_read.read(&mut unexpected) => bail!("copy client disconnected or sent data before readiness"),
    };
    match (request, first) {
        (Frame::CopyPut { bytes, .. }, Frame::Ready) => {
            idle.wait(write_frame(&mut local_write, &Frame::Ready))
                .await?;
            copy_exact(&mut local_read, send, bytes, &mut idle).await?;
            idle.wait(expect_marker(&mut local_read)).await?;
            // ShellStream resets this stream on abort. Drop's implicit FIN is
            // not a commit: the member also requires this explicit marker.
            idle.wait(write_frame(send, &Frame::CopyDone))
                .await
                .context("remote result unknown")?;
            send.finish()
                .context("remote result unknown: upload finish failed")?;
            upload_ack(recv, &mut idle).await?;
            idle.wait(write_frame(&mut local_write, &Frame::CopyDone))
                .await
                .context("remote result unknown")
        }
        (Frame::CopyGet { .. }, data @ Frame::CopyData { bytes, .. }) => {
            send.finish()?;
            *raw_download = true;
            let download = async {
                let mut state = admit(bytes, End::Quic, true, true)?;
                idle.wait(write_frame(&mut local_write, &data)).await?;
                copy_exact(recv, &mut local_write, bytes, &mut idle).await?;
                complete_payload(&mut state, recv, bytes, End::Quic, &mut idle).await?;
                idle.wait(write_frame(&mut local_write, &Frame::CopyDone))
                    .await
            };
            tokio::select! {
                result = download => result,
                _ = local_read.read(&mut unexpected) => bail!("download client disconnected"),
            }
        }
        _ => bail!("invalid member copy response"),
    }
}

#[cfg(test)]
mod tests;
