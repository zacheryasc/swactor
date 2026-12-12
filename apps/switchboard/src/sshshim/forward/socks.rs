//! SOCKS5 no-auth CONNECT only (§3.3 C5). Anything else is rejected with the
//! protocol's own reply code and the local connection closes.

use std::net::{Ipv4Addr, Ipv6Addr};

use anyhow::{Result, bail, ensure};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::wire::Dial;

const VERSION: u8 = 5;
const NO_AUTH: u8 = 0;
const CONNECT: u8 = 1;
const REPLY_SUCCEEDED: u8 = 0;
const REPLY_COMMAND_UNSUPPORTED: u8 = 7;
const REPLY_ATYP_UNSUPPORTED: u8 = 8;

/// Parse one SOCKS5 negotiation and CONNECT request. Returns `Ok(None)` after
/// writing a rejection reply; returns `Err` only for a malformed stream where
/// no reply can be safely framed.
pub(crate) async fn negotiate<R, W>(reader: &mut R, writer: &mut W) -> Result<Option<Dial>>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut header = [0u8; 2];
    reader.read_exact(&mut header).await?;
    ensure!(header[0] == VERSION, "unsupported SOCKS version");
    let methods = header[1] as usize;
    ensure!(methods > 0, "SOCKS client offered no authentication method");
    let mut offered = vec![0u8; methods];
    reader.read_exact(&mut offered).await?;
    if !offered.contains(&NO_AUTH) {
        writer.write_all(&[VERSION, 0xFF]).await?;
        writer.flush().await?;
        return Ok(None);
    }
    writer.write_all(&[VERSION, NO_AUTH]).await?;
    writer.flush().await?;

    let mut request = [0u8; 4];
    reader.read_exact(&mut request).await?;
    let [version, command, reserved, address_type] = request;
    ensure!(
        version == VERSION && reserved == 0,
        "malformed SOCKS request"
    );
    if command != CONNECT {
        reply(writer, REPLY_COMMAND_UNSUPPORTED).await?;
        return Ok(None);
    }
    let host = match address_type {
        1 => {
            let mut octets = [0u8; 4];
            reader.read_exact(&mut octets).await?;
            Ipv4Addr::from(octets).to_string()
        }
        3 => {
            let mut length = [0u8; 1];
            reader.read_exact(&mut length).await?;
            ensure!(length[0] > 0, "empty SOCKS domain");
            let mut domain = vec![0u8; length[0] as usize];
            reader.read_exact(&mut domain).await?;
            ensure!(!domain.contains(&0), "SOCKS domain contains NUL");
            String::from_utf8(domain)?
        }
        4 => {
            let mut octets = [0u8; 16];
            reader.read_exact(&mut octets).await?;
            Ipv6Addr::from(octets).to_string()
        }
        _ => {
            reply(writer, REPLY_ATYP_UNSUPPORTED).await?;
            return Ok(None);
        }
    };
    let mut port = [0u8; 2];
    reader.read_exact(&mut port).await?;
    Ok(Some(Dial::Tcp {
        host,
        port: u16::from_be_bytes(port),
    }))
}

pub(crate) async fn success<W: AsyncWrite + Unpin>(writer: &mut W) -> Result<()> {
    writer
        .write_all(&[VERSION, REPLY_SUCCEEDED, 0, 1, 0, 0, 0, 0, 0, 0])
        .await?;
    writer.flush().await?;
    Ok(())
}

async fn reply<W: AsyncWrite + Unpin>(writer: &mut W, code: u8) -> Result<()> {
    writer
        .write_all(&[VERSION, code, 0, 1, 0, 0, 0, 0, 0, 0])
        .await?;
    writer.flush().await?;
    Ok(())
}

/// Validate a parsed target without treating localhost or an arbitrary name as
/// special. The forwarding engine resolves names at dial time.
pub(crate) fn validate_dial(dial: &Dial) -> Result<()> {
    match dial {
        Dial::Tcp { host, port: _ } => {
            ensure!(
                !host.is_empty() && !host.contains('\0'),
                "invalid SOCKS target"
            );
        }
        Dial::Unix(_) | Dial::Socks5 => bail!("SOCKS5 only forwards TCP"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::ReadBuf;

    fn block_on<F: Future>(future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        let waker = std::task::Waker::noop();
        let mut context = std::task::Context::from_waker(waker);
        loop {
            if let std::task::Poll::Ready(value) = future.as_mut().poll(&mut context) {
                return value;
            }
        }
    }

    struct Input(Vec<u8>);

    impl AsyncRead for Input {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let count = buffer.remaining().min(self.0.len());
            let bytes = self.0.drain(..count).collect::<Vec<_>>();
            buffer.put_slice(&bytes);
            Poll::Ready(Ok(()))
        }
    }

    fn parse(bytes: Vec<u8>) -> (Result<Option<Dial>>, Vec<u8>) {
        let mut input = Input(bytes);
        let mut output = Vec::new();
        let result = block_on(negotiate(&mut input, &mut output));
        (result, output)
    }

    #[test]
    fn ipv4_connect_is_accepted() {
        let (result, output) = parse(vec![
            5, 1, 0, // greeting, no-auth
            5, 1, 0, 1, 127, 0, 0, 1, 0x1f, 0x90, // CONNECT 127.0.0.1:8080
        ]);
        assert_eq!(output, [5, 0]);
        assert_eq!(
            result.unwrap().unwrap(),
            Dial::Tcp {
                host: "127.0.0.1".to_owned(),
                port: 8080
            }
        );
    }

    #[test]
    fn domain_and_ipv6_targets_are_accepted() {
        let (result, _) = parse(vec![5, 1, 0, 5, 1, 0, 3, 2, b'd', b'b', 0, 80]);
        assert_eq!(
            result.unwrap().unwrap(),
            Dial::Tcp {
                host: "db".to_owned(),
                port: 80
            }
        );
        let mut bytes = vec![5, 1, 0, 5, 1, 0, 4];
        bytes.extend_from_slice(&Ipv6Addr::LOCALHOST.octets());
        bytes.extend_from_slice(&443u16.to_be_bytes());
        let (result, _) = parse(bytes);
        assert_eq!(
            result.unwrap().unwrap(),
            Dial::Tcp {
                host: "::1".to_owned(),
                port: 443
            }
        );
    }

    #[test]
    fn no_acceptable_method_is_rejected_without_a_request() {
        let (result, output) = parse(vec![5, 1, 2]);
        assert_eq!(output, [5, 0xff]);
        assert!(result.unwrap().is_none());
    }

    #[test]
    fn bind_command_is_rejected() {
        let (result, output) = parse(vec![5, 1, 0, 5, 2, 0, 1, 127, 0, 0, 1, 0, 80]);
        assert_eq!(output, [5, 0, 5, 7, 0, 1, 0, 0, 0, 0, 0, 0]);
        assert!(result.unwrap().is_none());
    }

    #[test]
    fn unknown_address_type_is_rejected() {
        let (result, output) = parse(vec![5, 1, 0, 5, 1, 0, 9]);
        assert_eq!(output, [5, 0, 5, 8, 0, 1, 0, 0, 0, 0, 0, 0]);
        assert!(result.unwrap().is_none());
    }

    #[test]
    fn wrong_version_is_a_protocol_error() {
        let (result, output) = parse(vec![4, 1, 0]);
        assert!(result.is_err());
        assert!(output.is_empty());
    }
}
