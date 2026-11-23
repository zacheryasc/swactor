use std::{io, time::Duration};

use swactor_engine::EngineHandle;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufStream},
    net::TcpStream,
};

const HEADER_LIMIT: usize = 8 * 1024;
const HEADER_TIMEOUT: Duration = Duration::from_secs(5);
const ESTABLISHED: &[u8] = b"HTTP/1.1 200 Connection Established\r\n\r\n";

#[derive(Clone, Copy, Debug)]
enum Rejection {
    BadRequest,
    Forbidden,
    MethodNotAllowed,
    RequestTimeout,
    HeaderTooLarge,
}

impl Rejection {
    fn response(self) -> &'static [u8] {
        match self {
            Self::BadRequest => b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
            Self::Forbidden => b"HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
            Self::MethodNotAllowed => b"HTTP/1.1 405 Method Not Allowed\r\nAllow: CONNECT\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
            Self::RequestTimeout => b"HTTP/1.1 408 Request Timeout\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
            Self::HeaderTooLarge => b"HTTP/1.1 431 Request Header Fields Too Large\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
        }
    }
}

pub(super) async fn request(
    clock: &EngineHandle,
    socket: TcpStream,
    authority: &str,
) -> anyhow::Result<BufStream<TcpStream>> {
    // Keep any read-ahead for the tunnel, but do not buffer tunnel writes.
    let mut socket = BufStream::with_capacity(HEADER_LIMIT, 0, socket);
    let handshake = async {
        let result = read_headers(&mut socket, authority).await?;
        if let Err(rejection) = result {
            let _ = respond(&mut socket, rejection.response()).await;
        }
        Ok::<_, io::Error>(result)
    };
    let rejection = match super::io_deadline(clock, HEADER_TIMEOUT, handshake).await {
        Ok(Ok(Ok(()))) => return Ok(socket),
        Ok(Ok(Err(rejection))) => rejection,
        Ok(Err(error)) => return Err(error.into()),
        Err(_) => {
            let rejection = Rejection::RequestTimeout;
            // There is no time left to wait for a writable socket.
            let _ = socket.get_ref().try_write(rejection.response());
            rejection
        }
    };
    anyhow::bail!("browser CONNECT rejected: {rejection:?}");
}

async fn read_headers(
    socket: &mut BufStream<TcpStream>,
    authority: &str,
) -> io::Result<Result<(), Rejection>> {
    let mut partial = Vec::new();
    let mut received = 0;
    let mut verdict = None;
    while received < HEADER_LIMIT {
        let bytes = socket.fill_buf().await?;
        if bytes.is_empty() {
            return Ok(Err(Rejection::BadRequest));
        }
        let bytes = &bytes[..bytes.len().min(HEADER_LIMIT - received)];
        let Some(end) = bytes.iter().position(|&byte| byte == b'\n') else {
            let len = bytes.len();
            if received + len == HEADER_LIMIT {
                break;
            }
            partial.extend_from_slice(bytes);
            socket.consume(len);
            received += len;
            continue;
        };
        let len = end + 1;
        let bytes = &bytes[..len];
        let line = if partial.is_empty() {
            bytes
        } else {
            partial.extend_from_slice(bytes);
            &partial
        };
        let Some(line) = line.strip_suffix(b"\r\n") else {
            return Ok(Err(Rejection::BadRequest));
        };
        if let Some(verdict) = verdict {
            if line.is_empty() {
                socket.consume(len);
                return Ok(verdict);
            }
            if !valid_field(line) {
                return Ok(Err(Rejection::BadRequest));
            }
        } else {
            let result = request_line(line, authority);
            if matches!(result, Err(Rejection::BadRequest)) {
                return Ok(result);
            }
            verdict = Some(result);
        }
        socket.consume(len);
        received += len;
        partial.clear();
    }
    Ok(Err(Rejection::HeaderTooLarge))
}

fn request_line(line: &[u8], authority: &str) -> Result<(), Rejection> {
    let mut fields = line.split(|&byte| byte == b' ');
    let method = fields.next().ok_or(Rejection::BadRequest)?;
    let target = fields.next().ok_or(Rejection::BadRequest)?;
    let version = fields.next().ok_or(Rejection::BadRequest)?;
    if fields.next().is_some()
        || method.is_empty()
        || !method.iter().copied().all(is_token)
        || target.is_empty()
        || !target.iter().all(u8::is_ascii_graphic)
        || !matches!(version, b"HTTP/1.1" | b"HTTP/1.0")
    {
        return Err(Rejection::BadRequest);
    }
    if method != b"CONNECT" {
        return Err(Rejection::MethodNotAllowed);
    }
    if !target.eq_ignore_ascii_case(authority.as_bytes()) {
        return Err(Rejection::Forbidden);
    }
    Ok(())
}

fn valid_field(line: &[u8]) -> bool {
    let Some(colon) = line.iter().position(|&byte| byte == b':') else {
        return false;
    };
    colon != 0
        && line[..colon].iter().copied().all(is_token)
        && line[colon + 1..]
            .iter()
            .all(|&byte| byte == b'\t' || (byte >= b' ' && byte != 0x7f))
}

fn is_token(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

pub(super) async fn ready(socket: &mut BufStream<TcpStream>) -> io::Result<()> {
    respond(socket, ESTABLISHED).await
}

pub(super) async fn unavailable(socket: &mut BufStream<TcpStream>) -> io::Result<()> {
    respond(
        socket,
        b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
    )
    .await
}

async fn respond(socket: &mut BufStream<TcpStream>, response: &[u8]) -> io::Result<()> {
    socket.write_all(response).await?;
    socket.flush().await
}

