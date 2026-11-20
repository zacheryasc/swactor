//! Byte-stream client; only the daemon owns the node identity and remote process.

#[cfg(not(test))]
use std::io::IsTerminal;

use anyhow::{Context, Result, bail};
#[cfg(not(test))]
use swactor_engine::BlockingWorkSender;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[cfg(not(test))]
use crate::bootstrap::Bootstrap;
use crate::cli_terminal::Event;
#[cfg(not(test))]
use crate::cli_terminal::Terminal;
#[cfg(not(test))]
use crate::local_control;
use crate::protocol::{Frame, MAX_DATA, read_frame, write_frame};

#[cfg(not(test))]
pub async fn run(
    target: String,
    exec: Option<(String, Vec<String>)>,
    blocking: &BlockingWorkSender,
) -> Result<i32> {
    // Only shell connections complete the final command and opt into a terminal.
    let shell = exec.is_none();
    let interactive = shell
        && std::io::stdin().is_terminal()
        && std::io::stdout().is_terminal()
        && std::io::stderr().is_terminal();
    let bootstrap = Bootstrap::load(&Bootstrap::default_path()?)?;
    let mut stream = local_control::connect(bootstrap.operator_public_key).await?;
    let mut terminal = if interactive {
        Some(Terminal::open(blocking)?)
    } else {
        None
    };
    let open = match (exec, &terminal) {
        (Some((program, args)), _) => Frame::Exec {
            target: target.clone(),
            program,
            args,
        },
        (None, Some(terminal)) => Frame::OpenTerminal {
            target: target.clone(),
            size: terminal.size,
        },
        (None, None) => Frame::Open {
            target: target.clone(),
        },
    };
    write_frame(&mut stream, &open).await?;
    let (mut reader, mut writer) = tokio::io::split(stream);
    let mut output = tokio::io::stdout();
    let mut error = tokio::io::stderr();
    let mut input = tokio::io::stdin();
    let send = async {
        match &mut terminal {
            Some(terminal) => forward_terminal(terminal, &mut writer).await,
            None => forward_input(&mut input, &mut writer, shell)
                .await
                .map(|()| 1),
        }
    };
    let receive = async {
        await_ready(&mut reader).await?;
        if interactive {
            error
                .write_all(format!("Connected to {target:?}. Ctrl-] disconnects.\r\n").as_bytes())
                .await?;
            error.flush().await?;
        }
        forward_output(&mut reader, &mut output, &mut error).await
    };
    let result = tokio::select! {
        result = send => result,
        result = receive => result,
    };
    // End remote ownership before a local stdout/stderr flush can block.
    drop(reader);
    drop(writer);
    // Restore the console before any potentially blocked local output flush.
    drop(terminal);
    output.flush().await?;
    error.flush().await?;
    result
}

#[cfg(not(test))]
pub async fn forget_name(name: String) -> Result<()> {
    let bootstrap = Bootstrap::load(&Bootstrap::default_path()?)?;
    let mut stream = local_control::connect(bootstrap.operator_public_key).await?;
    write_frame(&mut stream, &Frame::ForgetName { name }).await?;
    match read_frame(&mut stream).await? {
        Some(Frame::Ready) => Ok(()),
        Some(Frame::Error(error)) => bail!("{error}"),
        _ => bail!("invalid forget-name response from operator daemon"),
    }
}

pub(crate) async fn await_ready(reader: &mut (impl AsyncRead + Unpin)) -> Result<()> {
    loop {
        match read_frame(reader).await? {
            Some(Frame::Ready) => return Ok(()),
            Some(Frame::Ping) => {}
            Some(Frame::Error(error)) => bail!("{error}"),
            None => bail!("operator daemon disconnected before opening the shell"),
            _ => bail!("operator daemon sent an unexpected shell opening response"),
        }
    }
}

fn is_broken_pipe(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<std::io::Error>()
        .is_some_and(|error| error.kind() == std::io::ErrorKind::BrokenPipe)
}

pub(crate) async fn forward_input<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    input: &mut R,
    writer: &mut W,
    complete_shell_line: bool,
) -> Result<()> {
    let mut data = Vec::with_capacity(MAX_DATA);
    let mut needs_newline = false;
    loop {
        data.clear();
        let count = (&mut *input)
            .take(MAX_DATA as u64)
            .read_buf(&mut data)
            .await?;
        let eof = count == 0;
        if eof && needs_newline {
            data.push(b'\n');
        }
        if !data.is_empty() {
            needs_newline = complete_shell_line && data.last() != Some(&b'\n');
            let frame = Frame::Stdin(data);
            if let Err(error) = write_frame(writer, &frame).await {
                if is_broken_pipe(&error) {
                    // The remote process may have exited after consuming the
                    // command; its real exit status is authoritative. Keep the
                    // receive half alive instead of replacing it with a local
                    // broken-pipe error.
                    return std::future::pending().await;
                }
                return Err(error);
            }
            data = match frame {
                Frame::Stdin(data) => data,
                _ => unreachable!(),
            };
        }
        if eof {
            if let Err(error) = write_frame(writer, &Frame::StdinClosed).await {
                if is_broken_pipe(&error) {
                    return std::future::pending().await;
                }
                return Err(error);
            }
            // EOF closes only remote stdin. Output owns normal session completion.
            return std::future::pending().await;
        }
    }
}

#[cfg(not(test))]
async fn forward_terminal<W: AsyncWrite + Unpin>(
    terminal: &mut Terminal,
    writer: &mut W,
) -> Result<i32> {
    let completion = terminal.take_completion();
    forward_terminal_events(terminal.events(), completion, writer).await
}

async fn forward_terminal_events<W: AsyncWrite + Unpin>(
    events: &mut tokio::sync::mpsc::Receiver<Event>,
    completion: tokio::sync::oneshot::Receiver<std::io::Result<()>>,
    writer: &mut W,
) -> Result<i32> {
    let send = async {
        while let Some(event) = events.recv().await {
            let frame = match event {
                Event::Resize(size) => Frame::Resize(size),
                Event::Input(bytes) => Frame::Stdin(bytes),
            };
            write_frame(writer, &frame).await?;
        }
        // Completion owns EOF, cancellation, and explicit overload errors.
        std::future::pending::<Result<i32>>().await
    };
    tokio::select! {
        biased;
        result = completion => { result.context("terminal input worker disappeared")??; Ok(0) }
        result = send => result,
    }
}

pub(crate) async fn forward_output<
    R: AsyncRead + Unpin,
    O: AsyncWrite + Unpin,
    E: AsyncWrite + Unpin,
>(
    reader: &mut R,
    output: &mut O,
    error: &mut E,
) -> Result<i32> {
    loop {
        // This future remains inside the independent output pump across input
        // progress; a partially received frame is never restarted.
        match read_frame(reader)
            .await?
            .context("operator daemon disconnected before the shell exited")?
        {
            Frame::Ping => {}
            Frame::Stdout(bytes) => {
                output.write_all(&bytes).await?;
                output.flush().await?;
            }
            Frame::Stderr(bytes) => {
                error.write_all(&bytes).await?;
                error.flush().await?;
            }
            Frame::Exit(status) => return Ok(status),
            Frame::Error(error) => bail!("{error}"),
            _ => bail!("operator daemon sent an unexpected shell frame"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eof_completes_shell_commands_but_preserves_exec_input_exactly() {
        engine_test!({
            let binary: Vec<_> = (0..MAX_DATA * 2 + 1).map(|i| i as u8).collect();
            for (script, shell) in [b"".as_slice(), b"last", b"last\n", b"a\nb", &binary]
                .into_iter()
                .flat_map(|input| [(input, true), (input, false)])
            {
                let (mut writer, mut reader) = tokio::io::duplex(32);
                let mut input = script;
                let receive = async {
                    let mut bytes = Vec::new();
                    loop {
                        match read_frame(&mut reader).await.unwrap().unwrap() {
                            Frame::Stdin(data) => bytes.extend(data),
                            Frame::StdinClosed => return bytes,
                            frame => panic!("unexpected input {frame:?}"),
                        }
                    }
                };
                let bytes = tokio::select! {
                    result = forward_input(&mut input, &mut writer, shell) => panic!("EOF ended the session: {result:?}"),
                    bytes = receive => bytes,
                };
                let mut expected = script.to_vec();
                if shell && !expected.is_empty() && !expected.ends_with(b"\n") {
                    expected.push(b'\n');
                }
                assert_eq!(bytes, expected);
            }
        });
    }

    #[test]
    fn output_streams_stay_separate_and_exit_does_not_wait_for_stdin() {
        engine_test!({
            let (mut remote, local) = tokio::io::duplex(1);
            let (mut reader, mut writer) = tokio::io::split(local);
            let mut input = b"input whose frame is backpressured".as_slice();
            let mut stdout = Vec::new();
            let mut stderr = Vec::new();
            let client = async {
                await_ready(&mut reader).await.unwrap();
                tokio::select! {
                    result = forward_input(&mut input, &mut writer, true) => panic!("input ended: {result:?}"),
                    result = forward_output(&mut reader, &mut stdout, &mut stderr) => result.unwrap(),
                }
            };
            let server = async {
                for frame in [
                    Frame::Ping,
                    Frame::Ready,
                    Frame::Stdout(vec![0, 255]),
                    Frame::Ping,
                    Frame::Stderr(b"ordinary error".to_vec()),
                    Frame::Stdout(b"after stderr".to_vec()),
                    Frame::Exit(23),
                ] {
                    write_frame(&mut remote, &frame).await.unwrap();
                }
            };
            let (status, ()) = tokio::join!(client, server);
            assert_eq!(status, 23);
            assert_eq!(stdout, [b"\0\xff".as_slice(), b"after stderr"].concat());
            assert_eq!(stderr, b"ordinary error");
        });
    }

    #[test]
    fn terminal_disconnect_bypasses_a_backpressured_byte_writer() {
        engine_test!({
            for failed in [false, true] {
                let (events, mut input) = tokio::sync::mpsc::channel(1);
                let (done, completion) = tokio::sync::oneshot::channel();
                let (mut writer, _reader) = tokio::io::duplex(1);
                events
                    .send(Event::Input(vec![b'x'; MAX_DATA]))
                    .await
                    .unwrap();
                let pump = forward_terminal_events(&mut input, completion, &mut writer);
                tokio::pin!(pump);
                assert!(
                    std::future::poll_fn(|cx| std::task::Poll::Ready(pump.as_mut().poll(cx)))
                        .await
                        .is_pending()
                );
                done.send(if failed {
                    Err(std::io::ErrorKind::WouldBlock.into())
                } else {
                    Ok(())
                })
                .unwrap();
                let result = pump.await;
                if failed {
                    assert!(result.is_err());
                } else {
                    assert_eq!(result.unwrap(), 0);
                }
            }
        });
    }
}
